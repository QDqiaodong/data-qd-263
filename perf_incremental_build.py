"""Scale check for incremental_build.py: 12000 declared actions, 1800 targets.

The topology mirrors the acceptance story:

* 1800 package targets each depend on two private fragments and the shared
  schema.
* Every fragment switches from the shared old input to its own new generated
  input; all 3600 new inputs really compile, and 600 of them scan-read a
  first-time-needed generated control action whose output is unknown before
  the build.
* Fragments and the schema recompile but keep their original product
  fingerprints, so all 1800 packages stay reused.
* The old branch's control input is deleted before the second build, which
  starts from the first build's snapshot.  Declared actions that no target
  uses (the retired old input and the padding actions) are never executed.

Both builds run in this one process; the second build is timed from just
before its public entry call until it returns, and must stay within 8600
scans and 16 seconds.  Run under a 160 MiB address-space limit; standard
library only.
"""

import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from incremental_build import build_artifacts

N_PACKAGES = 1800
N_FRAGMENTS = 2 * N_PACKAGES
N_CONTROLS = 600
N_DECLARED = 12000


def build_manifest():
    actions = {"schema": "1", "config": "1", "old-input": "1"}
    for k in range(N_FRAGMENTS):
        actions["frag-%d" % k] = "1"
        actions["new-input-%d" % k] = "1"
    for k in range(N_CONTROLS):
        actions["new-control-%d" % k] = "1"
    for i in range(N_PACKAGES):
        actions["pkg-%d" % i] = "1"
    pad = 0
    while len(actions) < N_DECLARED:
        actions["pad-%d" % pad] = "1"
        pad += 1
    return actions


def build_sources(config, schema_src, with_old_control):
    sources = {"config-src": config, "schema-src": schema_src,
               "old-src": "o", "pad-src": "p"}
    if with_old_control:
        sources["old-control-src"] = "oc"
    for k in range(N_FRAGMENTS):
        sources["src-new-%d" % k] = "n%d" % k
    for k in range(N_CONTROLS):
        sources["src-ctl-%d" % k] = "c%d" % k
    return sources


class Executor:
    """Local stand-in for the shared executor: pure scan plus compiler."""

    def __init__(self):
        self.scans = 0
        self.compiled = []

    def discover(self, action, revision, read):
        self.scans += 1
        if action == "schema":
            return ["schema-src"]
        if action == "config":
            return ["config-src"]
        if action == "old-input":
            return ["old-src"]
        if action.startswith("frag-"):
            if read("config") == "cfg:new":
                return ["new-input-" + action[5:]]
            read("old-control-src")
            return ["old-input"]
        if action.startswith("new-input-"):
            key = action[10:]
            if int(key) < N_CONTROLS:
                read("new-control-" + key)
            return ["src-new-" + key]
        if action.startswith("new-control-"):
            return ["src-ctl-" + action[12:]]
        if action.startswith("pkg-"):
            index = int(action[4:])
            return ["frag-%d" % (2 * index),
                    "frag-%d" % (2 * index + 1), "schema"]
        if action.startswith("pad-"):
            return ["pad-src"]
        raise AssertionError(action)

    def compile(self, action, revision, inputs):
        self.compiled.append(action)
        if action == "config":
            return "cfg:" + dict(inputs)["config-src"]
        if action == "schema":
            return "fp-schema"      # stable across the source format change
        # Fragments recompile to their original fingerprint as well.
        return "fp-" + action


def main():
    actions = build_manifest()
    targets = ["pkg-%d" % i for i in range(N_PACKAGES)]

    first = Executor()
    receipts1, snapshot = build_artifacts(
        "tenant", "job", build_sources("old", "s1", True), actions, targets,
        first.discover, first.compile, parallelism=8)
    packages1 = {a: fp for a, fp, _c, _i in receipts1
                 if a.startswith("pkg-")}
    assert len(packages1) == N_PACKAGES

    second = Executor()
    start = time.monotonic()
    receipts2, _snapshot2 = build_artifacts(
        "tenant", "job", build_sources("new", "s2", False), actions, targets,
        second.discover, second.compile, previous=snapshot, parallelism=8)
    elapsed = time.monotonic() - start

    compiled = second.compiled
    fragments = sum(1 for a in compiled if a.startswith("frag-"))
    new_inputs = sum(1 for a in compiled if a.startswith("new-input-"))
    controls = sum(1 for a in compiled if a.startswith("new-control-"))
    packages = sum(1 for a in compiled if a.startswith("pkg-"))
    unused = sum(1 for a in compiled
                 if a == "old-input" or a.startswith("pad-"))
    packages2 = {a: fp for a, fp, _c, _i in receipts2
                 if a.startswith("pkg-")}

    assert second.scans == N_FRAGMENTS + N_FRAGMENTS + N_CONTROLS, second.scans
    assert fragments == N_FRAGMENTS, fragments
    assert new_inputs == N_FRAGMENTS, new_inputs
    assert controls == N_CONTROLS, controls
    assert packages == 0, packages
    assert unused == 0, unused
    assert packages2 == packages1
    assert len(receipts2) == N_PACKAGES + 2 * N_FRAGMENTS + N_CONTROLS + 2

    print({
        "declared": len(actions),
        "packages": N_PACKAGES,
        "scans": second.scans,
        "elapsed": round(elapsed, 3),
        "packages_reused": N_PACKAGES - packages,
        "fragments_compiled": fragments,
        "new_inputs_compiled": new_inputs,
        "controls_compiled": controls,
        "unused_executed": unused,
    })


if __name__ == "__main__":
    main()
