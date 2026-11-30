"""Tests for incremental_build.py: acceptance scenarios, reuse rules, limits.

The first two test classes mirror the acceptance stories: a configuration
switch that retires scan inputs, and a shared executor that must overlap two
independent targets.  The rest check the reuse rules, snapshot handling,
validation and the scale limits.
"""

import ast
import subprocess
import sys
import threading
import unittest
from pathlib import Path

try:
    import resource
except ImportError:  # pragma: no cover - non-POSIX platforms
    resource = None

from incremental_build import BuildCycle, BuildMissing, build_artifacts


# ---------------------------------------------------------------------------
# Acceptance scenario 1: configuration switch with retired inputs
# ---------------------------------------------------------------------------

def _config_world(config, schema_src="s1", drop_legacy_control=False):
    """The pick/package pipeline driven by a generated selector.

    Old config: pick reads legacy-control and selects legacy-input.
    New config: pick selects the generated action fresh instead.
    Loop config: pick selects package, closing a cycle.
    """
    sources = {"config-src": config, "schema-src": schema_src}
    if not drop_legacy_control:
        sources["legacy-control"] = "lc-fp"
    actions = {
        "selector": "1",
        "schema": "1",
        "legacy-input": "1",
        "fresh": "1",
        "pick": "1",
        "package": "1",
    }
    compiled = []

    def discover(action, revision, read):
        if action == "selector":
            return ["config-src"]
        if action == "schema":
            return ["schema-src"]
        if action in ("legacy-input", "fresh"):
            return ["schema"]
        if action == "pick":
            selected = read("selector")
            if selected == "sel:new":
                return ["fresh"]
            if selected == "sel:loop":
                return ["package"]
            read("legacy-control")
            return ["legacy-input"]
        if action == "package":
            return ["pick"]
        raise AssertionError(action)

    def compile_action(action, revision, inputs):
        compiled.append((action, inputs))
        if action == "selector":
            return "sel:" + dict(inputs)["config-src"]
        if action in ("legacy-input", "fresh"):
            return "shared-fp"      # both branches yield the same product
        if action == "schema":
            return "fp-schema"      # stable across source format changes
        return "fp-" + action

    return sources, actions, discover, compile_action, compiled


def _receipts_by_action(receipts):
    return {action: (fingerprint, controls, inputs)
            for action, fingerprint, controls, inputs in receipts}


class ConfigSwitchTests(unittest.TestCase):
    def setUp(self):
        world = _config_world("old")
        self.sources, self.actions = world[0], world[1]
        self.discover, self.compile_action = world[2], world[3]
        self.compiled = world[4]
        self.receipts, self.snapshot = build_artifacts(
            "t", "j", self.sources, self.actions, ["package"],
            self.discover, self.compile_action)
        self.assertEqual({a for a, _ in self.compiled},
                         {"selector", "schema", "legacy-input", "pick", "package"})
        old = _receipts_by_action(self.receipts)
        self.assertEqual(old["pick"][1],
                         (("selector", "sel:old"), ("legacy-control", "lc-fp")))
        self.assertEqual(old["pick"][2], (("legacy-input", "shared-fp"),))

    def test_config_switch_recompiles_pick_and_reuses_package(self):
        sources, actions, discover, compile_action, compiled = _config_world("new")
        receipts, _ = build_artifacts("t", "j", sources, actions, ["package"],
                                      discover, compile_action,
                                      previous=self.snapshot)
        done = {a for a, _ in compiled}
        # The input ID changed even though the fingerprint did not: pick must
        # really compile and must receive fresh.
        self.assertIn(("pick", (("fresh", "shared-fp"),)), compiled)
        self.assertIn("selector", done)         # config changed its product
        self.assertIn("fresh", done)            # first time in the closure
        self.assertNotIn("package", done)       # pick's product is unchanged
        self.assertNotIn("schema", done)
        by_action = _receipts_by_action(receipts)
        self.assertEqual(by_action["pick"][0], "fp-pick")
        self.assertEqual(by_action["pick"][1], (("selector", "sel:new"),))
        self.assertEqual(by_action["pick"][2], (("fresh", "shared-fp"),))
        self.assertEqual(by_action["package"][0], "fp-package")

    def test_switch_with_retired_control_and_reformatted_schema(self):
        sources, actions, discover, compile_action, compiled = _config_world(
            "new", schema_src="s2", drop_legacy_control=True)
        receipts, _ = build_artifacts("t", "j", sources, actions, ["package"],
                                      discover, compile_action,
                                      previous=self.snapshot)
        done = {a for a, _ in compiled}
        # The first control value changed, so the retired legacy-control is
        # never chased and the build succeeds without it.
        self.assertIn("schema", done)           # source format changed
        self.assertIn("pick", done)
        self.assertNotIn("package", done)       # schema's product is stable
        by_action = _receipts_by_action(receipts)
        # pick's record carries only the current control reads.
        self.assertEqual(by_action["pick"][1], (("selector", "sel:new"),))
        self.assertEqual(by_action["pick"][2], (("fresh", "shared-fp"),))

    def test_selecting_package_reports_cycle_and_snapshot_survives(self):
        sources, actions, discover, compile_action, compiled = _config_world("loop")
        with self.assertRaises(BuildCycle) as caught:
            build_artifacts("t", "j", sources, actions, ["package"],
                            discover, compile_action, previous=self.snapshot)
        cycle = caught.exception.cycle
        self.assertEqual(cycle, ("package", "pick", "package"))
        done = {a for a, _ in compiled}
        self.assertNotIn("pick", done)          # nothing on the cycle compiled
        self.assertNotIn("package", done)
        # The failed build delivered nothing and the old snapshot is intact:
        # the normal configuration still builds from it.
        receipts, _ = build_artifacts("t", "j", self.sources, self.actions,
                                      ["package"], self.discover,
                                      self.compile_action,
                                      previous=self.snapshot)
        self.assertEqual(_receipts_by_action(receipts)["package"][0],
                         "fp-package")

    def test_control_change_with_same_inputs_only_updates_records(self):
        sources = {"watch": "w1", "in": "i1"}
        actions = {"w": "1"}
        compiled = []

        def discover(action, revision, read):
            read("watch")
            return ["in"]

        def compile_action(action, revision, inputs):
            compiled.append(action)
            return "fp-w"

        _, snapshot = build_artifacts("t", "j", sources, actions, ["w"],
                                      discover, compile_action)
        self.assertEqual(compiled, ["w"])
        receipts, _ = build_artifacts(
            "t", "j", {"watch": "w2", "in": "i1"}, actions, ["w"],
            discover, compile_action, previous=snapshot)
        self.assertEqual(compiled, ["w"])       # same inputs: no recompile
        fingerprint, controls, inputs = _receipts_by_action(receipts)["w"]
        self.assertEqual(fingerprint, "fp-w")
        self.assertEqual(controls, (("watch", "w2"),))
        self.assertEqual(inputs, (("in", "i1"),))

    def test_deleted_control_without_switch_locates_missing_id(self):
        sources, actions, discover, compile_action, _ = _config_world(
            "old", drop_legacy_control=True)
        with self.assertRaises(BuildMissing) as caught:
            build_artifacts("t", "j", sources, actions, ["package"],
                            discover, compile_action, previous=self.snapshot)
        self.assertEqual(caught.exception.input_id, "legacy-control")


# ---------------------------------------------------------------------------
# Acceptance scenario 2: two independent targets on the shared executor
# ---------------------------------------------------------------------------

class ParallelTargetTests(unittest.TestCase):
    def _world(self, loop=False):
        sources = {"control-src": "c2" if loop else "c1", "common-src": "m1"}
        actions = {"control": "1", "common": "1", "left": "1", "right": "1"}
        scans = []

        def discover(action, revision, read):
            scans.append(action)
            if action == "control":
                return ["control-src"]
            if action == "common":
                return ["common-src"]
            read("control")
            if loop:
                return ["right"] if action == "left" else ["left"]
            return ["common"]

        return sources, actions, discover, scans

    def test_independent_targets_compile_concurrently(self):
        sources, actions, discover, scans = self._world()
        barrier = threading.Barrier(2)
        compiled = []
        finished = []

        def compile_action(action, revision, inputs):
            if action in ("left", "right"):
                # Simulated executor: both targets must be inside their
                # compile callbacks before either may return.
                barrier.wait(timeout=10)
            compiled.append(action)
            fingerprint = "fp-" + action
            finished.append(action)
            return fingerprint

        receipts, snapshot = build_artifacts(
            "t", "j", sources, actions, ["left", "right"],
            discover, compile_action, parallelism=2)
        self.assertLessEqual(len(scans), 6)
        self.assertEqual(compiled.count("common"), 1)
        # common finished before both targets; both targets delivered.
        self.assertLess(finished.index("common"), finished.index("left"))
        self.assertLess(finished.index("common"), finished.index("right"))
        by_action = _receipts_by_action(receipts)
        self.assertEqual(by_action["left"][0], "fp-left")
        self.assertEqual(by_action["right"][0], "fp-right")
        self.assertEqual(by_action["left"][1], (("control", "fp-control"),))
        self.assertEqual(by_action["left"][2], (("common", "fp-common"),))

        # Only the configuration changes: the targets now depend on each
        # other, closing a real cycle.  Neither may enter its compile
        # callback.
        loop_sources, _, loop_discover, _ = self._world(loop=True)
        loop_compiled = []

        def loop_compile(action, revision, inputs):
            loop_compiled.append(action)
            return "loop-" + action

        with self.assertRaises(BuildCycle) as caught:
            build_artifacts("t", "j", loop_sources, actions,
                            ["left", "right"], loop_discover, loop_compile,
                            previous=snapshot, parallelism=2)
        cycle = caught.exception.cycle
        self.assertEqual(cycle[0], cycle[-1])
        self.assertEqual(set(cycle), {"left", "right"})
        self.assertNotIn("left", loop_compiled)
        self.assertNotIn("right", loop_compiled)

        # Back to the normal configuration with the original snapshot.
        final_compiled = []

        def final_compile(action, revision, inputs):
            final_compiled.append(action)
            return "fp-" + action

        receipts, _ = build_artifacts("t", "j", sources, actions,
                                      ["left", "right"], discover,
                                      final_compile, previous=snapshot,
                                      parallelism=2)
        self.assertEqual(final_compiled, [])
        by_action = _receipts_by_action(receipts)
        self.assertEqual(by_action["left"][0], "fp-left")
        self.assertEqual(by_action["right"][0], "fp-right")


# ---------------------------------------------------------------------------
# Reuse rules
# ---------------------------------------------------------------------------

class ReuseTests(unittest.TestCase):
    def test_shared_dependency_compiles_once(self):
        actions = {"a": "1", "b": "1", "c": "1", "d": "1"}
        graph = {"a": ["b", "c"], "b": ["d"], "c": ["d"], "d": ["s"]}
        compiled = []

        def discover(action, revision, read):
            return graph[action]

        def compile_action(action, revision, inputs):
            compiled.append(action)
            return "fp-" + action

        receipts, _ = build_artifacts("t", "j", {"s": "1"}, actions, ["a"],
                                      discover, compile_action, parallelism=4)
        self.assertEqual(sorted(compiled), ["a", "b", "c", "d"])
        self.assertEqual([a for a, *_ in receipts], ["a", "b", "c", "d"])

    def test_unchanged_build_reuses_everything(self):
        actions = {"a": "1", "b": "1"}
        scans = []
        compiled = []

        def discover(action, revision, read):
            scans.append(action)
            return ["b"] if action == "a" else ["s"]

        def compile_action(action, revision, inputs):
            compiled.append(action)
            return "fp-" + action

        _, snapshot = build_artifacts("t", "j", {"s": "1"}, actions, ["a"],
                                      discover, compile_action)
        self.assertEqual(sorted(compiled), ["a", "b"])
        scans.clear()
        compiled.clear()
        receipts, _ = build_artifacts("t", "j", {"s": "1"}, actions, ["a"],
                                      discover, compile_action,
                                      previous=snapshot)
        self.assertEqual(scans, [])
        self.assertEqual(compiled, [])
        self.assertEqual([a for a, *_ in receipts], ["a", "b"])

    def test_version_change_forces_rescan_and_recompile(self):
        compiled = []

        def discover(action, revision, read):
            return ["s"]

        def compile_action(action, revision, inputs):
            compiled.append((action, revision))
            return "fp-a"

        _, snapshot = build_artifacts("t", "j", {"s": "1"}, {"a": "1"}, ["a"],
                                      discover, compile_action)
        build_artifacts("t", "j", {"s": "1"}, {"a": "2"}, ["a"],
                        discover, compile_action, previous=snapshot)
        self.assertEqual(compiled, [("a", "1"), ("a", "2")])

    def test_upstream_same_fingerprint_keeps_downstream_reused(self):
        actions = {"up": "1", "down": "1"}
        compiled = []

        def discover(action, revision, read):
            return ["s"] if action == "up" else ["up"]

        def compile_action(action, revision, inputs):
            compiled.append(action)
            return "fp-up" if action == "up" else "fp-down"

        _, snapshot = build_artifacts("t", "j", {"s": "1"}, actions, ["down"],
                                      discover, compile_action)
        compiled.clear()
        # up's source changed, but its product fingerprint does not.
        receipts, _ = build_artifacts("t", "j", {"s": "2"}, actions, ["down"],
                                      discover, compile_action,
                                      previous=snapshot)
        self.assertEqual(compiled, ["up"])
        self.assertEqual(_receipts_by_action(receipts)["down"][0], "fp-down")

    def test_same_fingerprint_under_new_input_id_still_compiles(self):
        actions = {"a": "1", "x": "1", "y": "1"}
        compiled = []

        def discover(action, revision, read):
            if action == "a":
                return [read("which")]
            return []

        def compile_action(action, revision, inputs):
            compiled.append(action)
            return "same-fp"

        _, snapshot = build_artifacts("t", "j", {"which": "x"}, actions, ["a"],
                                      discover, compile_action)
        compiled.clear()
        # The control read now names y: same product fingerprint, new input
        # ID, so a must compile again.
        build_artifacts("t", "j", {"which": "y"}, actions, ["a"],
                        discover, compile_action, previous=snapshot)
        self.assertEqual(compiled, ["y", "a"])

    def test_receipts_cover_only_the_actual_closure(self):
        actions = {"z-unused": "1", "a": "1", "m": "1"}

        def discover(action, revision, read):
            return ["m"] if action == "a" else []

        receipts, _ = build_artifacts("t", "j", {}, actions, ["a"],
                                      discover, lambda *args: "fp")
        self.assertEqual([a for a, *_ in receipts], ["a", "m"])


# ---------------------------------------------------------------------------
# Dependency graph failures
# ---------------------------------------------------------------------------

class GraphTests(unittest.TestCase):
    def test_self_dependency_is_a_cycle(self):
        with self.assertRaises(BuildCycle) as caught:
            build_artifacts("t", "j", {}, {"a": "1"}, ["a"],
                            lambda a, r, read: ["a"], lambda *args: "fp")
        self.assertEqual(caught.exception.cycle, ("a", "a"))

    def test_scan_read_cycle(self):
        def discover(action, revision, read):
            read("b" if action == "a" else "a")
            return []

        with self.assertRaises(BuildCycle) as caught:
            build_artifacts("t", "j", {}, {"a": "1", "b": "1"}, ["a"],
                            discover, lambda *args: "fp")
        self.assertEqual(caught.exception.cycle, ("a", "b", "a"))

    def test_compile_input_cycle(self):
        graph = {"a": ["b"], "b": ["c"], "c": ["a"]}
        with self.assertRaises(BuildCycle) as caught:
            build_artifacts("t", "j", {}, {a: "1" for a in graph}, ["a"],
                            lambda a, r, read: graph[a], lambda *args: "fp")
        self.assertEqual(caught.exception.cycle, ("a", "b", "c", "a"))

    def test_cycle_connecting_two_targets(self):
        graph = {"x": ["y"], "y": ["x"]}
        with self.assertRaises(BuildCycle) as caught:
            build_artifacts("t", "j", {}, {"x": "1", "y": "1"}, ["x", "y"],
                            lambda a, r, read: graph[a], lambda *args: "fp")
        cycle = caught.exception.cycle
        self.assertEqual(cycle[0], cycle[-1])
        self.assertEqual(set(cycle), {"x", "y"})

    def test_dependency_path_limited_to_64_actions(self):
        def chain_discover(action, revision, read):
            index = int(action[1:])
            return ["a%d" % (index + 1)] if index < 64 else []

        actions = {"a%d" % i: "1" for i in range(65)}
        with self.assertRaises(ValueError):
            build_artifacts("t", "j", {}, actions, ["a0"], chain_discover,
                            lambda *args: "fp")
        # A path through exactly 64 actions is legal.
        actions.pop("a64")

        def short_discover(action, revision, read):
            index = int(action[1:])
            return ["a%d" % (index + 1)] if index < 63 else []

        receipts, _ = build_artifacts("t", "j", {}, actions, ["a0"],
                                      short_discover, lambda *args: "fp")
        self.assertEqual(len(receipts), 64)

    def test_missing_compile_input(self):
        with self.assertRaises(BuildMissing) as caught:
            build_artifacts("t", "j", {}, {"a": "1"}, ["a"],
                            lambda a, r, read: ["ghost"], lambda *args: "fp")
        self.assertEqual(caught.exception.input_id, "ghost")

    def test_missing_scan_read(self):
        def discover(action, revision, read):
            read("ghost")
            return []

        with self.assertRaises(BuildMissing) as caught:
            build_artifacts("t", "j", {}, {"a": "1"}, ["a"], discover,
                            lambda *args: "fp")
        self.assertEqual(caught.exception.input_id, "ghost")

    def test_missing_target(self):
        with self.assertRaises(BuildMissing) as caught:
            build_artifacts("t", "j", {}, {"a": "1"}, ["ghost"],
                            lambda a, r, read: [], lambda *args: "fp")
        self.assertEqual(caught.exception.input_id, "ghost")

    def test_callback_errors_propagate_and_block_consumers(self):
        def scan_boom(action, revision, read):
            raise RuntimeError("scan boom")

        with self.assertRaisesRegex(RuntimeError, "scan boom"):
            build_artifacts("t", "j", {}, {"a": "1"}, ["a"], scan_boom,
                            lambda *args: "fp")

        compiled = []

        def discover(action, revision, read):
            return ["b"] if action == "a" else []

        def compile_action(action, revision, inputs):
            if action == "b":
                raise KeyError("compile boom")
            compiled.append(action)
            return "fp"

        with self.assertRaises(KeyError):
            build_artifacts("t", "j", {}, {"a": "1", "b": "1"}, ["a"],
                            discover, compile_action)
        # a's dependency never completed, so a was never compiled.
        self.assertEqual(compiled, [])

    def test_failed_build_delivers_no_snapshot_and_keeps_old_one(self):
        actions = {"a": "1"}
        _, snapshot = build_artifacts("t", "j", {"s": "1"}, actions, ["a"],
                                      lambda a, r, read: ["s"],
                                      lambda *args: "fp-a")
        before = dict(snapshot.records)
        with self.assertRaises(BuildMissing):
            build_artifacts("t", "j", {}, actions, ["a"],
                            lambda a, r, read: ["gone"], lambda *args: "fp",
                            previous=snapshot)
        self.assertEqual(set(snapshot.records), set(before))
        for action, record in snapshot.records.items():
            self.assertIs(record, before[action])


# ---------------------------------------------------------------------------
# Snapshot handling
# ---------------------------------------------------------------------------

class SnapshotTests(unittest.TestCase):
    def _build(self, tenant="t", job="j", **overrides):
        params = dict(
            sources={"s": "1"},
            actions={"a": "1"},
            targets=["a"],
            discover=lambda a, r, read: ["s"],
            compile_action=lambda *args: "fp-a",
        )
        params.update(overrides)
        return build_artifacts(tenant, job, **params)

    def test_cross_identity_snapshot_rejected(self):
        _, snapshot = self._build()
        with self.assertRaises(ValueError):
            self._build(job="other", previous=snapshot)
        with self.assertRaises(ValueError):
            self._build(tenant="other", previous=snapshot)

    def test_non_snapshot_previous_rejected(self):
        with self.assertRaises(ValueError):
            self._build(previous={})
        with self.assertRaises(ValueError):
            self._build(previous="snapshot")

    def test_snapshot_keeps_unrequested_records(self):
        actions = {"a": "1", "b": "1"}
        discover = lambda a, r, read: []
        compiled = []

        def compile_action(action, revision, inputs):
            compiled.append(action)
            return "fp-" + action

        _, snapshot = build_artifacts("t", "j", {}, actions, ["a", "b"],
                                      discover, compile_action)
        self.assertEqual(sorted(compiled), ["a", "b"])
        # Build only a; b's record stays in the snapshot for future checks.
        _, snapshot = build_artifacts("t", "j", {}, actions, ["a"],
                                      discover, compile_action,
                                      previous=snapshot)
        compiled.clear()
        receipts, _ = build_artifacts("t", "j", {}, actions, ["b"],
                                      discover, compile_action,
                                      previous=snapshot)
        self.assertEqual(compiled, [])
        self.assertEqual(_receipts_by_action(receipts)["b"][0], "fp-b")

    def test_snapshot_drops_actions_removed_from_the_manifest(self):
        discover = lambda a, r, read: []
        compile_action = lambda *args: "fp"
        _, snapshot = build_artifacts("t", "j", {}, {"a": "1", "b": "1"},
                                      ["a", "b"], discover, compile_action)
        _, snapshot = build_artifacts("t", "j", {}, {"a": "1"}, ["a"],
                                      discover, compile_action,
                                      previous=snapshot)
        # b's record is gone: declaring it again builds it from scratch.
        compiled = []

        def counting_compile(action, revision, inputs):
            compiled.append(action)
            return "fp"

        build_artifacts("t", "j", {}, {"a": "1", "b": "1"}, ["b"],
                        discover, counting_compile, previous=snapshot)
        self.assertEqual(compiled, ["b"])

    def test_successful_build_does_not_mutate_previous_snapshot(self):
        _, snapshot = self._build()
        before = dict(snapshot.records)
        self._build(sources={"s": "2"}, previous=snapshot)
        self.assertEqual(set(snapshot.records), set(before))
        for action, record in snapshot.records.items():
            self.assertIs(record, before[action])


# ---------------------------------------------------------------------------
# Validation
# ---------------------------------------------------------------------------

class ValidationTests(unittest.TestCase):
    def _args(self, **overrides):
        params = dict(
            tenant="t", job="j",
            sources={"s": "1"},
            actions={"a": "1"},
            targets=["a"],
            discover=lambda a, r, read: ["s"],
            compile_action=lambda *args: "fp-a",
        )
        params.update(overrides)
        return params

    def test_identity_validation(self):
        for bad in ("", 1, None, "x" * 129):
            with self.assertRaises(ValueError):
                build_artifacts(**self._args(tenant=bad))
            with self.assertRaises(ValueError):
                build_artifacts(**self._args(job=bad))

    def test_manifest_validation(self):
        with self.assertRaises(ValueError):
            build_artifacts(**self._args(sources=[("s", "1")]))
        with self.assertRaises(ValueError):
            build_artifacts(**self._args(sources={"s": ""}))
        with self.assertRaises(ValueError):
            build_artifacts(**self._args(sources={"": "1"}))
        with self.assertRaises(ValueError):
            build_artifacts(**self._args(sources={"s" * 129: "1"}))
        with self.assertRaises(ValueError):
            build_artifacts(**self._args(actions={}))
        with self.assertRaises(ValueError):
            build_artifacts(**self._args(actions={"a": ""}))
        with self.assertRaises(ValueError):
            build_artifacts(**self._args(actions={"a": 1}))
        with self.assertRaises(ValueError):
            build_artifacts(**self._args(sources={"a": "1"}))  # overlaps actions
        too_many = {"s%d" % i: "1" for i in range(12001)}
        with self.assertRaises(ValueError):
            build_artifacts(**self._args(sources=too_many))
        too_many = {"a%d" % i: "1" for i in range(12001)}
        with self.assertRaises(ValueError):
            build_artifacts(**self._args(actions=too_many))

    def test_target_validation(self):
        with self.assertRaises(ValueError):
            build_artifacts(**self._args(targets=[]))
        with self.assertRaises(ValueError):
            build_artifacts(**self._args(targets="a"))
        with self.assertRaises(ValueError):
            build_artifacts(**self._args(targets=["a", "a"]))
        with self.assertRaises(ValueError):
            build_artifacts(**self._args(targets=["a", 1]))
        with self.assertRaises(ValueError):
            build_artifacts(**self._args(targets=["a%d" % i for i in range(2049)]))

    def test_parallelism_validation(self):
        for bad in (0, 9, True, False, "2", 2.0, None):
            with self.assertRaises(ValueError):
                build_artifacts(**self._args(parallelism=bad))

    def test_callback_validation(self):
        with self.assertRaises(ValueError):
            build_artifacts(**self._args(discover=None))
        with self.assertRaises(ValueError):
            build_artifacts(**self._args(compile_action="x"))

    def test_discover_return_validation(self):
        def run(discover):
            build_artifacts(**self._args(discover=discover))

        with self.assertRaises(ValueError):
            run(lambda a, r, read: "s")                     # a bare string
        with self.assertRaises(ValueError):
            run(lambda a, r, read: ["s%d" % i for i in range(33)])
        with self.assertRaises(ValueError):
            run(lambda a, r, read: ["s", "s"])              # duplicates
        with self.assertRaises(ValueError):
            run(lambda a, r, read: [1])
        with self.assertRaises(ValueError):
            run(lambda a, r, read: None)

        def too_many_reads(action, revision, read):
            for _ in range(17):
                read("s")
            return []

        with self.assertRaises(ValueError):
            run(too_many_reads)

    def test_compile_return_validation(self):
        for bad in ("", "x" * 129, None, 5):
            with self.assertRaises(ValueError):
                build_artifacts(**self._args(compile_action=lambda *a: bad))

    def test_invalid_arguments_never_invoke_callbacks(self):
        calls = []

        def discover(action, revision, read):
            calls.append("discover")
            return []

        def compile_action(action, revision, inputs):
            calls.append("compile")
            return "fp"

        with self.assertRaises(ValueError):
            build_artifacts(**self._args(parallelism=0, discover=discover,
                                         compile_action=compile_action))
        with self.assertRaises(ValueError):
            build_artifacts(**self._args(targets=[], discover=discover,
                                         compile_action=compile_action))
        self.assertEqual(calls, [])


# ---------------------------------------------------------------------------
# Scale: acceptance scenario 3 under address-space and time limits
# ---------------------------------------------------------------------------

class ScaleTests(unittest.TestCase):
    @unittest.skipIf(resource is None, "resource module unavailable")
    def test_scale_build_under_address_and_time_limits(self):
        script = Path(__file__).with_name("perf_incremental_build.py")

        def limit_address_space():
            resource.setrlimit(resource.RLIMIT_AS,
                               (160 * 1024 * 1024, resource.RLIM_INFINITY))

        proc = subprocess.run([sys.executable, "-I", str(script)],
                              capture_output=True, text=True,
                              preexec_fn=limit_address_space, timeout=300)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        summary = ast.literal_eval(proc.stdout.strip().splitlines()[-1])
        self.assertLessEqual(summary["scans"], 8600)
        self.assertLess(summary["elapsed"], 16.0)
        self.assertEqual(summary["declared"], 12000)
        self.assertEqual(summary["packages"], 1800)
        self.assertEqual(summary["packages_reused"], 1800)
        self.assertEqual(summary["fragments_compiled"], 3600)
        self.assertEqual(summary["new_inputs_compiled"], 3600)
        self.assertEqual(summary["controls_compiled"], 600)
        self.assertEqual(summary["unused_executed"], 0)


if __name__ == "__main__":
    unittest.main()
