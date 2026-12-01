"""Tests for artifact_store.py: releases, leases, capacity, durability, scale.

The first class walks the numbered acceptance stories step for step.  Later
classes cover validation, version rules, the build/release integration,
durability across process exit and the 64 MiB scale run.
"""

import ast
import hashlib
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path

try:
    import resource
except ImportError:  # pragma: no cover - non-POSIX platforms
    resource = None

from artifact_store import (
    ArtifactBusy,
    ArtifactCapacity,
    ArtifactConflict,
    ArtifactMismatch,
    ArtifactStore,
)

HERE = Path(__file__).parent


def fp(data):
    return hashlib.sha256(data).hexdigest()


def one_byte(text):
    """(digest, 1) rows for each byte of ``text``."""
    return tuple((fp(bytes([byte])), 1) for byte in text)


def whole(text):
    return fp(text)


class _World:
    """Helpers shared by the acceptance stories."""

    def __init__(self, directory, capacity=4, alphabet=b"xabcdE"):
        self.directory = directory
        self.store = ArtifactStore(directory, capacity)
        self.blocks = {}
        for byte in alphabet:
            self.blocks[fp(bytes([byte]))] = bytes([byte])
        self.calls = []

    def read_block(self, digest, size):
        self.calls.append(digest)
        return self.blocks[digest]

    def publish(self, version, targets, capacity_store=None, read=None):
        store = capacity_store or self.store
        manifest = {target: one_byte(text) for target, text in targets.items()}
        fingerprints = {target: whole(text) for target, text in targets.items()}
        return store.publish("alpha", "build", version, fingerprints,
                             manifest, read or self.read_block)


def _temp_dir(test):
    folder = tempfile.TemporaryDirectory()
    test.addCleanup(folder.cleanup)
    return Path(folder.name) / "store"


# ---------------------------------------------------------------------------
# Acceptance story 1: capacity, leases and the staged-but-unpublished block
# ---------------------------------------------------------------------------

class CapacityAndLeaseTests(unittest.TestCase):
    def test_retired_block_is_reused_during_publish(self):
        world = _World(_temp_dir(self), capacity=4)
        world.publish(1, {"package": b"xb"})
        old, version, prints = world.store.open_current("alpha", "build")
        self.assertEqual(version, 1)
        self.assertEqual(prints, {"package": whole(b"xb")})

        world.publish(2, {"package": b"ab"})

        # Version 3 needs x (still only held by the version-1 lease), plus c
        # and d from source.  Pause inside the first missing-block callback.
        gate = threading.Event()
        entered = threading.Event()
        original = world.read_block
        requested = []

        def paused(digest, size):
            requested.append(digest)
            entered.set()
            gate.wait(10)
            return original(digest, size)

        result = {}

        def run():
            try:
                result["version"] = world.publish(
                    3, {"package": b"xbc", "symbols": b"d"}, read=paused)
            except BaseException as exc:  # pragma: no cover - surfaced below
                result["error"] = exc

        thread = threading.Thread(target=run)
        thread.start()
        self.assertTrue(entered.wait(10))

        # Another instance reads and closes the old lease while the publish
        # waits.  x is now referenced by no current version, yet the publish
        # already decided it can reuse the stored block.
        other = ArtifactStore(world.directory, 4)
        self.assertEqual(other.read(old, "package", 0, 10), b"xb")
        other.close(old)

        gate.set()
        thread.join(10)
        self.assertEqual(result.get("version"), 3, result)
        # Only the two genuinely missing blocks were requested; x came from
        # the stored copy even though its last holder closed during the call.
        self.assertEqual(sorted(world.blocks[d] for d in requested),
                         [b"c", b"d"])

        lease, version, prints = other.open_current("alpha", "build")
        self.assertEqual(version, 3)
        self.assertEqual(other.read(lease, "package", 0, 10), b"xbc")
        self.assertEqual(other.read(lease, "symbols", 0, 10), b"d")

    def test_extra_lease_rejects_switch_at_commit(self):
        world = _World(_temp_dir(self), capacity=4)
        world.publish(1, {"package": b"xb"})
        old, _, _ = world.store.open_current("alpha", "build")
        world.publish(2, {"package": b"ab"})

        gate = threading.Event()
        entered = threading.Event()
        original = world.read_block

        def paused(digest, size):
            entered.set()
            gate.wait(10)
            return original(digest, size)

        result = {}

        def run():
            try:
                result["version"] = world.publish(
                    3, {"package": b"xbc", "symbols": b"d"}, read=paused)
            except BaseException as exc:
                result["error"] = exc

        thread = threading.Thread(target=run)
        thread.start()
        self.assertTrue(entered.wait(10))

        other = ArtifactStore(world.directory, 4)
        self.assertEqual(other.read(old, "package", 0, 10), b"xb")
        other.close(old)
        # A version-2 lease opened meanwhile makes the switch cost 5 bytes.
        current, _, _ = other.open_current("alpha", "build")
        gate.set()
        thread.join(10)
        self.assertIsInstance(result.get("error"), ArtifactCapacity)
        self.assertEqual(result["error"].required, 5)
        self.assertEqual(other.read(current, "package", 0, 10), b"ab")

        # Retrying while that lease is open is refused before any callback.
        before = len(world.calls)
        with self.assertRaises(ArtifactCapacity) as caught:
            world.publish(3, {"package": b"xbc", "symbols": b"d"})
        self.assertEqual(caught.exception.required, 5)
        self.assertEqual(len(world.calls), before)

        other.close(current)
        self.assertEqual(
            world.publish(3, {"package": b"xbc", "symbols": b"d"}), 3)
        lease, version, _ = other.open_current("alpha", "build")
        self.assertEqual(version, 3)
        self.assertEqual(other.read(lease, "package", 0, 10), b"xbc")
        self.assertEqual(other.read(lease, "symbols", 0, 10), b"d")


# ---------------------------------------------------------------------------
# Acceptance story 2: whole-artifact mismatch, crash, and two targets
# ---------------------------------------------------------------------------

class MismatchAndRestartTests(unittest.TestCase):
    def setUp(self):
        self.world = _World(_temp_dir(self), capacity=16)
        self.world.publish(1, {"package": b"xb"})
        self.world.publish(2, {"package": b"ab"})

    def test_swapped_chunk_order_fails_and_keeps_version(self):
        # Correct blocks, correct bytes in each block, but the package chunk
        # order spells "bxc": the whole-artifact digest still says "xbc".
        store = self.world.store
        manifest = {"package": one_byte(b"bxc"), "symbols": one_byte(b"d")}
        fingerprints = {"package": whole(b"xbc"), "symbols": whole(b"d")}
        with self.assertRaises(ArtifactMismatch) as caught:
            store.publish("alpha", "build", 3, fingerprints, manifest,
                          self.world.read_block)
        self.assertEqual(caught.exception.target, "package")
        self.assertIsNone(caught.exception.digest)

        # Reopening still delivers only version 2's target set.
        reopened = ArtifactStore(self.world.directory, 16)
        lease, version, prints = reopened.open_current("alpha", "build")
        self.assertEqual(version, 2)
        self.assertEqual(prints, {"package": whole(b"ab")})
        self.assertEqual(reopened.read(lease, "package", 0, 10), b"ab")
        with self.assertRaises(KeyError):
            reopened.read(lease, "symbols", 0, 10)

    def test_crash_during_second_fetch_then_retry(self):
        # Correct version 3 needs P, Q (package) and R (symbols); P and Q are
        # both new.  The child exits inside the second read_block call.
        blocks = dict(self.world.blocks)
        for byte in b"PQR":
            blocks[fp(bytes([byte]))] = bytes([byte])
        by_hash = {digest: data for digest, data in blocks.items()}

        child = (
            "import os, sys\n"
            "sys.path.insert(0, %r)\n"
            "from artifact_store import ArtifactStore\n"
            "import hashlib\n"
            "def fp(b): return hashlib.sha256(b).hexdigest()\n"
            "blocks = {fp(bytes([c])): bytes([c]) for c in b'abPQR'}\n"
            "def one(s): return tuple((fp(bytes([c])), 1) for c in s)\n"
            "store = ArtifactStore(%r, 16)\n"
            "seen = [0]\n"
            "def read(digest, size):\n"
            "    seen[0] += 1\n"
            "    if seen[0] == 2: os._exit(9)\n"
            "    return blocks[digest]\n"
            "store.publish('alpha', 'build', 3,\n"
            "    {'package': fp(b'PQ'), 'symbols': fp(b'R')},\n"
            "    {'package': one(b'PQ'), 'symbols': one(b'R')}, read)\n"
            % (str(HERE), str(self.world.directory)))
        result = subprocess.run([sys.executable, "-c", child],
                                capture_output=True, text=True, timeout=60)
        self.assertEqual(result.returncode, 9, result.stderr)

        reopened = ArtifactStore(self.world.directory, 16)
        lease, version, _ = reopened.open_current("alpha", "build")
        self.assertEqual(version, 2)
        self.assertEqual(reopened.read(lease, "package", 0, 10), b"ab")

        # Re-reporting publishes the two correct targets.
        manifest = {"package": one_byte(b"PQ"), "symbols": one_byte(b"R")}
        fingerprints = {"package": whole(b"PQ"), "symbols": whole(b"R")}
        self.assertEqual(reopened.publish("alpha", "build", 3, fingerprints,
                                          manifest, lambda d, s: by_hash[d]),
                         3)
        lease, version, _ = reopened.open_current("alpha", "build")
        self.assertEqual(version, 3)
        self.assertEqual(reopened.read(lease, "package", 0, 10), b"PQ")
        self.assertEqual(reopened.read(lease, "symbols", 0, 10), b"R")

    def test_unknown_lease_after_close(self):
        lease, _, _ = self.world.store.open_current("alpha", "build")
        self.world.store.close(lease)
        with self.assertRaises(KeyError):
            self.world.store.read(lease, "package", 0, 10)
        with self.assertRaises(KeyError):
            self.world.store.close(lease)


# ---------------------------------------------------------------------------
# Version rules, validation and the retry of a failed version
# ---------------------------------------------------------------------------

class VersionTests(unittest.TestCase):
    def setUp(self):
        self.world = _World(_temp_dir(self), capacity=100)

    def test_repeat_is_idempotent_and_no_fetch(self):
        self.world.publish(5, {"p": b"ab"})

        def no_fetch(digest, size):
            raise AssertionError("reused publish must not read blocks")

        self.assertEqual(self.world.publish(5, {"p": b"ab"}, read=no_fetch), 5)

    def test_older_and_conflicting_versions_rejected(self):
        self.world.publish(5, {"p": b"ab"})
        with self.assertRaises(ArtifactConflict):
            self.world.publish(4, {"p": b"ab"})
        with self.assertRaises(ArtifactConflict):
            self.world.publish(5, {"p": b"ac"})

    def test_failed_version_retried_with_fixed_content(self):
        # v7's block is corrupt on the first attempt; the corrected retry at
        # the same version succeeds and switches.
        with self.assertRaises(ArtifactMismatch) as caught:
            self.world.store.publish(
                "alpha", "build", 7, {"p": whole(b"ab")},
                {"p": one_byte(b"ab")}, lambda digest, size: b"\x00")
        self.assertIsNotNone(caught.exception.digest)
        self.assertIsNone(caught.exception.target)
        self.assertEqual(self.world.publish(7, {"p": b"ab"}), 7)
        lease, version, _ = self.world.store.open_current("alpha", "build")
        self.assertEqual(version, 7)
        self.assertEqual(self.world.store.read(lease, "p", 0, 10), b"ab")

    def test_callback_error_propagates(self):
        self.world.publish(1, {"p": b"ab"})

        class Boom(Exception):
            pass

        def explode(digest, size):
            raise Boom("source down")

        with self.assertRaises(Boom):
            self.world.publish(2, {"p": b"ac"}, read=explode)
        lease, version, _ = self.world.store.open_current("alpha", "build")
        self.assertEqual(version, 1)
        self.assertEqual(self.world.store.read(lease, "p", 0, 10), b"ab")

    def test_pure_capacity_rejection_calls_no_source(self):
        directory = _temp_dir(self)
        store = ArtifactStore(directory, 2)
        blocks = {fp(bytes([byte])): bytes([byte]) for byte in b"ab"}
        store.publish("alpha", "build", 1, {"p": whole(b"ab")},
                      {"p": one_byte(b"ab")}, lambda digest, size: blocks[digest])
        calls = []
        with self.assertRaises(ArtifactCapacity) as caught:
            store.publish(
                "alpha", "other", 1, {"p": whole(b"z")},
                {"p": one_byte(b"z")},
                lambda digest, size: calls.append(digest) or b"z")
        self.assertEqual(caught.exception.required, 3)
        self.assertEqual(calls, [])

    def test_busy_when_another_publish_runs(self):
        self.world.publish(1, {"p": b"ab"})
        gate = threading.Event()
        entered = threading.Event()
        original = self.world.read_block

        def paused(digest, size):
            entered.set()
            gate.wait(10)
            return original(digest, size)

        thread = threading.Thread(
            target=lambda: self.world.publish(2, {"p": b"ac"}, read=paused))
        thread.start()
        self.assertTrue(entered.wait(10))
        other = ArtifactStore(self.world.directory, 100)
        with self.assertRaises(ArtifactBusy):
            other.publish("alpha", "build", 3, {"p": whole(b"a")},
                          {"p": one_byte(b"a")}, self.world.read_block)
        gate.set()
        thread.join(10)


class ValidationTests(unittest.TestCase):
    def setUp(self):
        self.world = _World(_temp_dir(self), capacity=100)

    def test_capacity(self):
        directory = _temp_dir(self)
        for bad in (0, -1, 128 * 1024 * 1024 + 1, True, 1.5, "1", None):
            with self.assertRaises(ValueError):
                ArtifactStore(directory, bad)
        ArtifactStore(directory, 8)
        with self.assertRaises(ArtifactConflict):
            ArtifactStore(directory, 9)

    def test_version_and_names(self):
        for bad in (0, 2 ** 31, -1, True, 1.0, "1", None):
            with self.assertRaises(ValueError):
                self.world.publish(bad, {"p": b"a"})
        for bad in ("", "x" * 129, 1, None):
            with self.assertRaises(ValueError):
                self.world.store.open_current(bad, "build")
            with self.assertRaises(ValueError):
                self.world.store.open_current("alpha", bad)

    def test_manifest_validation(self):
        store = self.world.store
        digest = fp(b"x")

        def publish(manifest, fingerprints=None):
            return store.publish(
                "alpha", "build", 1,
                fingerprints if fingerprints is not None else {"p": digest},
                manifest, self.world.read_block)

        with self.assertRaises(ValueError):
            publish({})                               # no targets
        with self.assertRaises(ValueError):
            publish({"p": ((digest, 0),)})            # zero-length chunk
        with self.assertRaises(ValueError):
            publish({"p": ((digest, 65537),)})        # too large
        with self.assertRaises(ValueError):
            publish({"p": (("Z" * 64, 1),)})          # uppercase digest
        with self.assertRaises(ValueError):
            publish({"p": ((digest, 1), (digest, 2))})  # contradictory size
        with self.assertRaises(ValueError):
            publish({"p": ()}, {"p": digest, "q": digest})  # key mismatch
        with self.assertRaises(ValueError):
            publish({"p": ((digest, 1),) * 8193})     # too many references

    def test_integer_arguments_reject_bools(self):
        self.world.publish(1, {"p": b"ab"})
        lease, _, _ = self.world.store.open_current("alpha", "build")
        with self.assertRaises(ValueError):
            self.world.store.read(lease, "p", True, 1)
        with self.assertRaises(ValueError):
            self.world.store.read(lease, "p", 0, True)

    def test_read_bounds(self):
        self.world.publish(1, {"p": b"ab"})
        lease, _, _ = self.world.store.open_current("alpha", "build")
        store = self.world.store
        self.assertEqual(store.read(lease, "p", 2, 5), b"")   # end position
        with self.assertRaises(ValueError):
            store.read(lease, "p", 3, 1)
        with self.assertRaises(ValueError):
            store.read(lease, "p", 0, 0)
        with self.assertRaises(ValueError):
            store.read(lease, "p", 0, 65537)
        with self.assertRaises(KeyError):
            store.read(lease, "missing", 0, 1)
        with self.assertRaises(KeyError):
            store.read("no-such-lease", "p", 0, 1)

    def test_empty_artifact(self):
        empty = hashlib.sha256(b"").hexdigest()
        self.world.store.publish(
            "alpha", "build", 1, {"empty": empty}, {"empty": ()},
            lambda digest, size: (_ for _ in ()).throw(AssertionError("fetch")))
        lease, version, prints = self.world.store.open_current("alpha", "build")
        self.assertEqual(version, 1)
        self.assertEqual(prints, {"empty": empty})
        self.assertEqual(self.world.store.read(lease, "empty", 0, 10), b"")


class LimitTests(unittest.TestCase):
    def test_job_and_lease_limits(self):
        world = _World(_temp_dir(self), capacity=1000)
        for index in range(64):
            world.store.publish(
                "alpha", "job%d" % index, 1, {"p": whole(b"ab")},
                {"p": one_byte(b"ab")}, world.read_block)
        with self.assertRaises(ArtifactConflict):
            world.store.publish(
                "alpha", "extra", 1, {"p": whole(b"ab")},
                {"p": one_byte(b"ab")}, world.read_block)
        # Replacing an existing job is still allowed at the limit.
        world.store.publish(
            "alpha", "job0", 2, {"p": whole(b"ab")},
            {"p": one_byte(b"ab")}, world.read_block)

        leases = [world.store.open_current("alpha", "job0")[0]
                  for _ in range(128)]
        with self.assertRaises(ArtifactConflict):
            world.store.open_current("alpha", "job0")
        world.store.close(leases[0])
        world.store.open_current("alpha", "job0")


# ---------------------------------------------------------------------------
# Integration with build_artifacts fingerprints and durability
# ---------------------------------------------------------------------------

class BuildIntegrationTests(unittest.TestCase):
    def test_publish_from_build_receipts(self):
        from incremental_build import build_artifacts

        produced = {}

        def compile_action(action, revision, inputs):
            data = ("%s:%s" % (
                action, ",".join("%s=%s" % pair for pair in inputs))).encode()
            produced[fp(data)] = data
            return fp(data)

        def discover(action, revision, read):
            return ["config"] if action == "select" else ["select"]

        receipts, _ = build_artifacts(
            "alpha", "build", {"config": "v1"},
            {"select": "1", "package": "1", "symbols": "1"},
            ["package", "symbols"], discover, compile_action)
        fingerprints = {action: fingerprint
                        for action, fingerprint, _c, _i in receipts}

        def chunks(data):
            rows = []
            for start in range(0, len(data), 3):
                piece = data[start:start + 3]
                produced[fp(piece)] = piece
                rows.append((fp(piece), len(piece)))
            return tuple(rows)

        def read_block(digest, size):
            return produced[digest]

        directory = _temp_dir(self)
        store = ArtifactStore(directory, 1000)
        manifest = {target: chunks(produced[digest])
                    for target, digest in fingerprints.items()}
        store.publish("alpha", "build", 1, fingerprints, manifest, read_block)

        lease, version, prints = store.open_current("alpha", "build")
        self.assertEqual(version, 1)
        self.assertEqual(prints, fingerprints)
        for target, digest in fingerprints.items():
            data = b""
            offset = 0
            while True:
                piece = store.read(lease, target, offset, 2)
                if not piece:
                    break
                data += piece
                offset += len(piece)
            self.assertEqual(fp(data), digest)


class DurabilityTests(unittest.TestCase):
    def test_publish_and_lease_survive_exit(self):
        directory = _temp_dir(self)
        child = (
            "import sys, hashlib\n"
            "sys.path.insert(0, %r)\n"
            "from artifact_store import ArtifactStore\n"
            "def fp(b): return hashlib.sha256(b).hexdigest()\n"
            "blocks = {fp(bytes([c])): bytes([c]) for c in b'ab'}\n"
            "def one(s): return tuple((fp(bytes([c])), 1) for c in s)\n"
            "store = ArtifactStore(%r, 10)\n"
            "store.publish('alpha', 'build', 1, {'p': fp(b'ab')},\n"
            "    {'p': one(b'ab')}, lambda d, s: blocks[d])\n"
            "lease, version, prints = store.open_current('alpha', 'build')\n"
            "print(lease)\n"
            % (str(HERE), str(directory)))
        result = subprocess.run([sys.executable, "-c", child],
                                capture_output=True, text=True, timeout=60)
        self.assertEqual(result.returncode, 0, result.stderr)
        child_lease = result.stdout.strip()

        store = ArtifactStore(directory, 10)
        lease, version, _ = store.open_current("alpha", "build")
        self.assertEqual(version, 1)
        self.assertEqual(store.read(lease, "p", 0, 10), b"ab")
        # The lease opened in the exited process is still usable here.
        self.assertEqual(store.read(child_lease, "p", 0, 10), b"ab")
        store.close(child_lease)


# ---------------------------------------------------------------------------
# Scale run
# ---------------------------------------------------------------------------

class ScaleTests(unittest.TestCase):
    @unittest.skipIf(resource is None, "resource module unavailable")
    def test_scale_three_versions_under_limits(self):
        if not sys.platform.startswith("linux"):
            self.skipTest("Linux-specific address-space limit")
        script = Path(__file__).with_name("perf_artifact_store.py")

        def limit_address_space():
            resource.setrlimit(resource.RLIMIT_AS,
                               (64 * 1024 * 1024, resource.RLIM_INFINITY))

        proc = subprocess.run([sys.executable, "-I", str(script)],
                              capture_output=True, text=True,
                              preexec_fn=limit_address_space, timeout=120)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        summary = ast.literal_eval(proc.stdout.strip().splitlines()[-1])
        self.assertLessEqual(summary["max_files"], 104 * 1024 * 1024)
        self.assertLessEqual(summary["elapsed"], 30)


if __name__ == "__main__":
    unittest.main()
