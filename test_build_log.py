"""Tests for build_log.py: masked relay, capacity, durability, retries, scale.

The first class walks the numbered acceptance story step for step.  Later
classes cover validation, masking across chunk boundaries and overlaps,
concurrent capacity contention, and the 96 MiB / 128 MiB scale run.
"""

import ast
import os
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from threading import Barrier

try:
    import resource
except ImportError:  # pragma: no cover - non-POSIX platforms
    resource = None

from build_log import LogSpool, SpoolConflict, SpoolFull


class _TempDirTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.dir = Path(folder.name) / "relay"


class AcceptanceTests(_TempDirTest):
    def test_capacity_masking_retry_and_reopen_story(self):
        spool = LogSpool(self.dir, 12)
        alpha = spool.open_stream(
            "alpha", "build", "stdout", [b"abcde", b"bcdef", b"efg"])
        beta = spool.open_stream("beta", "build", "stderr", [])
        gamma = spool.open_stream("gamma", "build", "stdout", [])

        self.assertEqual(spool.append(alpha, 0, b"xab"), 3)
        self.assertEqual(spool.append(alpha, 3, b"cdef"), 7)
        self.assertEqual(spool.append(beta, 0, b"hello", final=True), 5)

        # Alpha has written 7 bytes; the longest rule is 5, so only the first
        # 3 are safe.  The match "abcde" spans both appends and is masked.
        self.assertEqual(spool.pull(alpha, 100), (0, b"x**"))
        with self.assertRaises(SpoolConflict):
            spool.ack(alpha, 4)  # cannot confirm past what was delivered

        # Reopening the relay reproduces the same delivered segment.
        reopened = LogSpool(self.dir, 12)
        self.assertEqual(reopened.pull(alpha, 100), (0, b"x**"))

        # alpha delivered 3 bytes (unconfirmed) and beta's 5 are readable but
        # unconfirmed: 3 + 5 = 8 of 12 used, so 3 gamma bytes no longer fit.
        with self.assertRaises(SpoolFull):
            reopened.append(gamma, 0, b"abc")

        # Confirming alpha's 3 bytes releases exactly that much.
        self.assertEqual(reopened.ack(alpha, 3), 3)
        self.assertEqual(reopened.append(gamma, 0, b"abc"), 3)

        # Drain beta, then finish alpha; masking stays correct for the whole
        # final content.
        self.assertEqual(reopened.pull(beta, 100), (0, b"hello"))
        self.assertEqual(reopened.ack(beta, 5), 5)
        self.assertEqual(reopened.append(alpha, 7, b"g!", final=True), 9)
        self.assertEqual(reopened.pull(alpha, 100), (3, b"*****!"))

        # Deliver in two segments; after the first the producer "exits" and a
        # fresh instance must still confirm it and read the rest.
        first = reopened.pull(alpha, 3)
        self.assertEqual(first, (3, b"***"))
        reopened2 = LogSpool(self.dir, 12)
        self.assertEqual(reopened2.ack(alpha, 6), 6)
        second = reopened2.pull(alpha, 100)
        self.assertEqual(second, (6, b"**!"))
        self.assertEqual(reopened2.ack(alpha, 9), 9)
        self.assertIsNone(reopened2.pull(alpha, 100))

        # Retrying the last append does not consume more space and still
        # returns the same end offset, even after it was acknowledged.
        self.assertEqual(reopened2.append(alpha, 7, b"g!", final=True), 9)
        # A different payload at the same start is a conflict.
        with self.assertRaises(SpoolConflict):
            reopened2.append(alpha, 7, b"h!")

    def test_concurrent_writers_cannot_overshoot(self):
        spool = LogSpool(self.dir, 6)
        left = spool.open_stream("t", "j", "left", [])
        right = spool.open_stream("t", "j", "right", [])
        start = Barrier(2, timeout=5)
        results = {}

        def worker(name, stream, offset):
            client = LogSpool(self.dir, 6)
            start.wait()
            try:
                results[name] = ("ok", client.append(stream, offset, b"abcd"))
            except SpoolFull:
                results[name] = ("full", None)

        threads = [
            threading.Thread(target=worker, args=("left", left, 0)),
            threading.Thread(target=worker, args=("right", right, 0)),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10)

        outcomes = sorted(kind for kind, _ in results.values())
        self.assertEqual(outcomes, ["full", "ok"])
        winner = "left" if results["left"][0] == "ok" else "right"
        loser = "right" if winner == "left" else "left"
        stream_win = left if winner == "left" else right
        stream_lose = right if winner == "right" else left
        reopened = LogSpool(self.dir, 6)
        # The rejected channel kept its zero offset and accepts the same write
        # once space is freed.
        self.assertEqual(reopened.pull(stream_win, 100), (0, b"abcd"))
        reopened.ack(stream_win, 4)
        self.assertEqual(reopened.append(stream_lose, 0, b"abcd"), 4)


class ProcessContentionTests(_TempDirTest):
    def test_two_processes_race_for_last_space(self):
        spool = LogSpool(self.dir, 6)
        spool.open_stream("t", "j", "left", [])
        spool.open_stream("t", "j", "right", [])
        del spool

        worker = (
            "import os, sys\n"
            "sys.path.insert(0, %r)\n"
            "from build_log import LogSpool, SpoolFull\n"
            "name = sys.argv[1]\n"
            "s = LogSpool(sys.argv[2], 6)\n"
            "try:\n"
            "    end = s.append(('t', 'j', name), 0, b'abcd')\n"
            "    print('ok', end)\n"
            "except SpoolFull:\n"
            "    print('full')\n"
            % str(Path(__file__).parent))
        procs = [
            subprocess.Popen([sys.executable, "-c", worker, name, str(self.dir)],
                             stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                             text=True)
            for name in ("left", "right")
        ]
        outputs = []
        for proc in procs:
            out, err = proc.communicate(timeout=60)
            self.assertEqual(proc.returncode, 0, err)
            outputs.append(out.split())
        kinds = sorted(item[0] for item in outputs)
        self.assertEqual(kinds, ["full", "ok"])

        reopened = LogSpool(self.dir, 6)
        winner = "left" if outputs[0][0] == "ok" else "right"
        loser = "right" if winner == "left" else "left"
        self.assertEqual(reopened.pull(("t", "j", winner), 100), (0, b"abcd"))
        reopened.ack(("t", "j", winner), 4)
        self.assertEqual(reopened.append(("t", "j", loser), 0, b"abcd"), 4)


class ValidationTests(_TempDirTest):
    def setUp(self):
        super().setUp()
        self.spool = LogSpool(self.dir, 64)
        self.stream = self.spool.open_stream("t", "j", "c", [])

    def test_capacity_conflict_on_reopen(self):
        with self.assertRaises(SpoolConflict):
            LogSpool(self.dir, 65)
        self.assertIsInstance(LogSpool(self.dir, 64), LogSpool)

    def test_bad_capacity(self):
        for bad in (0, -1, 256 * 1024 * 1024 + 1, True, 1.5, "1"):
            with self.assertRaises(ValueError):
                LogSpool(Path(tempfile.mkdtemp()) / "x", bad)

    def test_stream_identifiers(self):
        for bad in ("", "x" * 129, 1, None):
            with self.assertRaises(ValueError):
                self.spool.open_stream(bad, "j", "c", [])
            with self.assertRaises(ValueError):
                self.spool.open_stream("t", bad, "c", [])
            with self.assertRaises(ValueError):
                self.spool.open_stream("t", "j", bad, [])

    def test_patterns_validation(self):
        for patterns in (
                [b"a"] * 17,
                [b""],
                [b"x" * 65],
                [b"a", b"a"],
                ["a"],
                b"abc",
        ):
            with self.assertRaises(ValueError):
                self.spool.open_stream("t2", "j", "c", patterns)
        # Rule order is irrelevant: re-registration in any order is a retry.
        first = self.spool.open_stream("r", "j", "c", [b"ab", b"cd"])
        self.assertEqual(self.spool.open_stream("r", "j", "c", [b"cd", b"ab"]),
                         first)
        with self.assertRaises(SpoolConflict):
            self.spool.open_stream("r", "j", "c", [b"ab"])

    def test_rule_sets_are_per_channel(self):
        a = self.spool.open_stream("t", "j", "a", [b"xx"])
        b = self.spool.open_stream("t", "j", "b", [])
        self.spool.append(a, 0, b"xxaa")
        self.spool.append(b, 0, b"xxaa")
        self.assertEqual(self.spool.pull(a, 100), (0, b"**a"))
        self.assertEqual(self.spool.pull(b, 100), (0, b"xxaa"))

    def test_append_validation(self):
        with self.assertRaises(ValueError):
            self.spool.append(self.stream, 0, b"")
        with self.assertRaises(ValueError):
            self.spool.append(self.stream, 0, b"x" * 65537)
        with self.assertRaises(ValueError):
            self.spool.append(self.stream, 0, b"x", final=1)
        with self.assertRaises(ValueError):
            self.spool.append(self.stream, True, b"x")
        with self.assertRaises(ValueError):
            self.spool.append(self.stream, -1, b"x")
        with self.assertRaises(ValueError):
            self.spool.append(self.stream, 2**48, b"x")
        with self.assertRaises(KeyError):
            self.spool.append(("t", "j", "missing"), 0, b"x")

    def test_append_must_be_contiguous(self):
        self.spool.append(self.stream, 0, b"abcd")
        with self.assertRaises(SpoolConflict):
            self.spool.append(self.stream, 1, b"x")
        with self.assertRaises(SpoolConflict):
            self.spool.append(self.stream, 5, b"x")

    def test_pull_and_ack_validation(self):
        for bad in (0, 65537, True, 1.5):
            with self.assertRaises(ValueError):
                self.spool.pull(self.stream, bad)
        with self.assertRaises(ValueError):
            self.spool.ack(self.stream, -1)
        with self.assertRaises(ValueError):
            self.spool.ack(self.stream, True)
        with self.assertRaises(KeyError):
            self.spool.pull(("t", "j", "missing"), 1)
        with self.assertRaises(KeyError):
            self.spool.ack(("t", "j", "missing"), 0)

    def test_ack_idempotent_and_monotonic(self):
        self.spool.append(self.stream, 0, b"abcdef", final=True)
        self.assertEqual(self.spool.pull(self.stream, 100), (0, b"abcdef"))
        self.assertEqual(self.spool.ack(self.stream, 2), 2)
        self.assertEqual(self.spool.ack(self.stream, 2), 2)
        self.assertEqual(self.spool.ack(self.stream, 1), 2)  # old ack is a no-op
        with self.assertRaises(SpoolConflict):
            self.spool.ack(self.stream, 7)

    def test_final_write_blocks_more(self):
        self.spool.append(self.stream, 0, b"abc", final=True)
        with self.assertRaises(SpoolConflict):
            self.spool.append(self.stream, 3, b"x")
        # Exact retry of the closing append still succeeds.
        self.assertEqual(self.spool.append(self.stream, 0, b"abc", final=True), 3)

    def test_empty_final_only(self):
        self.assertEqual(self.spool.append(self.stream, 0, b"", final=True), 0)
        self.assertIsNone(self.spool.pull(self.stream, 10))


class MaskingTests(_TempDirTest):
    def test_overlapping_matches_are_all_masked(self):
        spool = LogSpool(self.dir, 1024)
        stream = spool.open_stream("t", "j", "c", [b"aaa", b"aa"])
        # "aaaaa" has overlapping matches of both rules.
        spool.append(stream, 0, b"aaaaa", final=True)
        self.assertEqual(spool.pull(stream, 100), (0, b"*****"))

    def test_match_across_three_appends(self):
        spool = LogSpool(self.dir, 1024)
        stream = spool.open_stream("t", "j", "c", [b"abcde"])
        spool.append(stream, 0, b"xxab")
        spool.append(stream, 4, b"cd")
        spool.append(stream, 6, b"eyy", final=True)
        self.assertEqual(spool.pull(stream, 100), (0, b"xx*****yy"))

    def test_partial_match_not_leaked_before_safe_end(self):
        spool = LogSpool(self.dir, 1024)
        stream = spool.open_stream("t", "j", "c", [b"secret"])
        spool.append(stream, 0, b"aa secre")
        # 8 bytes written, longest rule 6 -> safe end = 3.
        self.assertEqual(spool.pull(stream, 100), (0, b"aa "))
        spool.append(stream, 8, b"t!")
        # Now the match is complete ("secret" at [3, 9)); safe end = 10-6+1=5.
        self.assertEqual(spool.pull(stream, 100), (0, b"aa **"))
        spool.append(stream, 10, b"", final=True)
        self.assertEqual(spool.pull(stream, 100), (0, b"aa ******!"))

    def test_safe_end_zero_before_enough_bytes(self):
        spool = LogSpool(self.dir, 1024)
        stream = spool.open_stream("t", "j", "c", [b"longpattern"])
        spool.append(stream, 0, b"short")
        self.assertIsNone(spool.pull(stream, 100))
        with self.assertRaises(SpoolConflict):
            spool.ack(stream, 1)

    def test_pull_fills_up_to_safe_end(self):
        spool = LogSpool(self.dir, 1024)
        stream = spool.open_stream("t", "j", "c", [b"xyz"])
        spool.append(stream, 0, b"abcdefgh")
        # safe end = 8 - 3 + 1 = 6.
        self.assertEqual(spool.pull(stream, 2), (0, b"ab"))
        self.assertEqual(spool.pull(stream, 100), (0, b"abcdef"))
        self.assertEqual(spool.ack(stream, 6), 6)
        self.assertIsNone(spool.pull(stream, 100))


class DurabilityTests(_TempDirTest):
    def test_successful_append_survives_immediate_exit(self):
        # Write a chunk in a child process, then have the child exit at once.
        result = subprocess.run(
            [sys.executable, "-c",
             "import sys; sys.path.insert(0, %r)\n"
             "from build_log import LogSpool\n"
             "s = LogSpool(%r, 64)\n"
             "st = s.open_stream('t', 'j', 'c', [b'ab'])\n"
             "assert s.append(st, 0, b'xaby') == 4\n"
             % (str(Path(__file__).parent), str(self.dir))],
            capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        spool = LogSpool(self.dir, 64)
        stream = ("t", "j", "c")
        # 4 bytes written, longest rule 2, not final: safe end is 3.
        self.assertEqual(spool.pull(stream, 100), (0, b"x**"))

    def test_failed_call_leaves_state_unchanged(self):
        spool = LogSpool(self.dir, 4)
        stream = spool.open_stream("t", "j", "c", [])
        with self.assertRaises(SpoolFull):
            spool.append(stream, 0, b"toolong")
        reopened = LogSpool(self.dir, 4)
        self.assertIsNone(reopened.pull(stream, 10))
        self.assertEqual(reopened.append(stream, 0, b"abcd"), 4)


class ScaleTests(unittest.TestCase):
    @unittest.skipIf(resource is None, "resource module unavailable")
    def test_scale_two_full_rounds_under_limits(self):
        script = Path(__file__).with_name("perf_build_log.py")
        if sys.platform.startswith("linux") is False:
            self.skipTest("Linux-specific address-space limit")

        def limit_address_space():
            resource.setrlimit(resource.RLIMIT_AS,
                               (96 * 1024 * 1024, resource.RLIM_INFINITY))

        proc = subprocess.run([sys.executable, "-I", str(script)],
                              capture_output=True, text=True,
                              preexec_fn=limit_address_space, timeout=600)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        summary = ast.literal_eval(proc.stdout.strip().splitlines()[-1])
        self.assertEqual(summary["delivered"], 2 * 128 * 1024 * 1024)
        self.assertLessEqual(summary["max_files"], 176 * 1024 * 1024)


if __name__ == "__main__":
    unittest.main()
