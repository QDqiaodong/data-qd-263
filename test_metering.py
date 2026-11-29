"""Tests for metering.py: brute-force cross-checks, contract checks, scaling.

The randomised tests build tiny instances and compare the library's
conclusions against exhaustive enumeration of integer per-tick assignments
and against an independent brute-force probe planner.
"""

import ast
import itertools
import random
import resource
import subprocess
import sys
import unittest
from pathlib import Path

import metering
from metering import (MeterConflict, ProbeBudgetExceeded, ProbeUnavailable,
                      collect_metered, meter_usage)


def _feasible_vectors(duration, cap, readings):
    """All integer per-tick vectors (as tuples) satisfying bounds+readings."""
    out = []
    for usage in itertools.product(range(cap + 1), repeat=duration):
        prefix = [0]
        for value in usage:
            prefix.append(prefix[-1] + value)
        ok = True
        for start, end, units in readings:
            if prefix[end] - prefix[start] != units:
                ok = False
                break
        if ok:
            out.append(usage)
    return out


def _object_total(usage, intervals):
    return sum(sum(usage[start:end]) for start, end in intervals)


def _brute_meter(duration, cap, ownership, readings):
    """Reference (job_totals, tenant_totals) by exhaustive enumeration."""
    vectors = _feasible_vectors(duration, cap, readings)
    if not vectors:
        return None
    job_intervals = {}
    tenant_intervals = {}
    for start, end, tenant, job in ownership:
        job_intervals.setdefault((tenant, job), []).append((start, end))
        tenant_intervals.setdefault(tenant, []).append((start, end))

    def totals(intervals):
        result = {}
        for key, spans in intervals.items():
            values = {_object_total(usage, spans) for usage in vectors}
            result[key] = next(iter(values)) if len(values) == 1 else None
        return result

    return totals(job_intervals), totals(tenant_intervals)


def _brute_plan(duration, cap, ownership, readings, probes):
    """Reference cheapest completing probe group, or None."""
    vectors = _feasible_vectors(duration, cap, readings)
    if not vectors:
        raise MeterConflict
    job_intervals = {}
    tenant_intervals = {}
    for start, end, tenant, job in ownership:
        job_intervals.setdefault((tenant, job), []).append((start, end))
        tenant_intervals.setdefault(tenant, []).append((start, end))
    all_objects = list(job_intervals.items()) + list(tenant_intervals.items())

    def guarantees(mask):
        intervals = [readings]
        for k, (probe_id, start, end, cost) in enumerate(probes):
            if mask & (1 << k):
                intervals.append([(start, end, 0)])
        # Signature of each vector over the probed interval sums.
        signatures = {}
        for usage in vectors:
            prefix = [0]
            for value in usage:
                prefix.append(prefix[-1] + value)
            sig = []
            for k, (_pid, start, end, _cost) in enumerate(probes):
                if mask & (1 << k):
                    sig.append(prefix[end] - prefix[start])
            sig = tuple(sig)
            signatures.setdefault(sig, []).append(usage)
        for group in signatures.values():
            for key, spans in all_objects:
                if len({_object_total(usage, spans) for usage in group}) > 1:
                    return False
        return True

    best = None
    for mask in range(1 << len(probes)):
        if not guarantees(mask):
            continue
        chosen = tuple(sorted(probes[k][0] for k in range(len(probes))
                              if mask & (1 << k)))
        cost = sum(probes[k][3] for k in range(len(probes)) if mask & (1 << k))
        key = (cost, len(chosen), chosen)
        if best is None or key < best:
            best = key
    return None if best is None else best[2]


class MeterUsageRandomTests(unittest.TestCase):
    def test_against_brute_force(self):
        rng = random.Random(20261129)
        for trial in range(120):
            duration = rng.randint(1, 6)
            cap = rng.randint(1, 4)
            # Build a non-overlapping ownership cover with random gaps,
            # occasionally reusing a job across two segments.
            cursor = 0
            ownership = []
            job_counter = 0
            multi_job = ("alpha", "m")
            while cursor < duration:
                if rng.random() < 0.2:
                    cursor += 1  # idle gap
                    continue
                end = min(duration, cursor + rng.randint(1, 2))
                tenant = rng.choice(["alpha", "beta"])
                if rng.random() < 0.15:
                    job = "m"
                    tenant = "alpha"
                else:
                    job = f"j{job_counter}"
                    job_counter += 1
                ownership.append((cursor, end, tenant, job))
                cursor = end
            if not ownership:
                ownership = [(0, duration, "alpha", "only")]
            readings = []
            for _ in range(rng.randint(0, 6)):
                start = rng.randint(0, duration - 1)
                end = rng.randint(start + 1, duration)
                units = rng.randint(0, cap * (end - start))
                readings.append((start, end, units))
            brute = _brute_meter(duration, cap, ownership, readings)
            if brute is None:
                with self.assertRaises(MeterConflict, msg=f"trial {trial}"):
                    meter_usage(duration, cap, ownership, readings)
                continue
            brute_jobs, brute_tenants = brute
            jobs, tenants = meter_usage(duration, cap, ownership, readings)
            self.assertEqual(
                {(t, j): u for t, j, u in jobs}, brute_jobs,
                f"trial {trial}: {ownership} {readings}")
            self.assertEqual(dict(tenants), brute_tenants,
                             f"trial {trial}: {ownership} {readings}")
            # Every feasible integer vector must match every forced total.
            vectors = _feasible_vectors(duration, cap, readings)
            for tenant, job, total in jobs:
                if total is None:
                    continue
                spans = [(s, e) for s, e, t, j in ownership
                         if (t, j) == (tenant, job)]
                for usage in vectors:
                    self.assertEqual(_object_total(usage, spans), total)

    def test_acceptance_case_one(self):
        ownership = [(0, 1, "alpha", "a"), (2, 3, "alpha", "a"),
                     (1, 2, "alpha", "b"), (3, 4, "alpha", "c"),
                     (4, 5, "beta", "d"), (5, 6, "beta", "e")]
        readings = [(0, 4, 8), (1, 2, 1), (4, 6, 5)]
        jobs, tenants = meter_usage(6, 4, ownership, readings)
        self.assertEqual({(t, j): u for t, j, u in jobs},
                         {("alpha", "a"): None, ("alpha", "b"): 1,
                          ("alpha", "c"): None, ("beta", "d"): None,
                          ("beta", "e"): None})
        self.assertEqual(dict(tenants), {"alpha": 8, "beta": 5})
        jobs, tenants = meter_usage(6, 4, ownership,
                                    readings + [(3, 4, 2)])
        forced = {(t, j): u for t, j, u in jobs}
        self.assertEqual(forced[("alpha", "a")], 5)
        self.assertEqual(forced[("alpha", "c")], 2)
        # Individual runs of a are still undetermined even though total is 5.
        self.assertIsNone(forced[("beta", "d")])

    def test_idle_ticks_are_metered_but_unassigned(self):
        # Gap [2,4) belongs to no tenant; a reading over the gap still counts.
        ownership = [(0, 2, "x", "j1"), (4, 6, "y", "j2")]
        # Pin every tick: readings over [0,2), [2,4), [4,6).
        readings = [(0, 2, 3), (2, 4, 7), (4, 6, 2)]
        jobs, tenants = meter_usage(6, 4, ownership, readings)
        self.assertEqual(dict(((t, j), u) for t, j, u in jobs),
                         {("x", "j1"): 3, ("y", "j2"): 2})
        self.assertEqual(dict(tenants), {"x": 3, "y": 2})
        # A reading covering idle plus a job pins their sum, not the job alone.
        jobs2, tenants2 = meter_usage(6, 4, ownership, [(2, 6, 7)])
        self.assertIsNone(dict(tenants2)["y"])

    def test_each_reading_in_bounds_but_jointly_impossible(self):
        ownership = [(0, 2, "x", "j")]
        # [0,2) total 0 forces both ticks to 0; [0,1) total 1 then impossible.
        # Each reading is within the per-interval physical maximum.
        with self.assertRaises(MeterConflict):
            meter_usage(2, 4, ownership, [(0, 2, 0), (0, 1, 1)])
        # Reading over the per-interval maximum is itself a conflict.
        with self.assertRaises(MeterConflict):
            meter_usage(2, 4, ownership, [(0, 2, 9)])
        with self.assertRaises(MeterConflict):
            meter_usage(2, 4, ownership, [(0, 1, 5)])

    def test_duplicate_readings(self):
        ownership = [(0, 3, "x", "j")]
        jobs, _ = meter_usage(3, 4, ownership,
                              [(0, 3, 5), (0, 3, 5), (0, 3, 5)])
        self.assertEqual(jobs, (("x", "j", 5),))
        with self.assertRaises(MeterConflict):
            meter_usage(3, 4, ownership, [(0, 3, 5), (0, 3, 6)])

    def test_empty_readings_leave_everything_open(self):
        ownership = [(0, 1, "alpha", "a"), (1, 2, "beta", "b")]
        jobs, tenants = meter_usage(2, 5, ownership, [])
        self.assertTrue(all(u is None for _t, _j, u in jobs))
        self.assertTrue(all(u is None for _t, u in tenants))
        # Even with cap 1 and no readings, nothing is forced.
        jobs, tenants = meter_usage(2, 1, ownership, [])
        self.assertTrue(all(u is None for _t, _j, u in jobs))

    def test_multi_segment_job_total_forced_while_segments_are_not(self):
        # Two one-tick segments of the same job with no idle ticks between
        # them: one reading over the full span pins the job total while each
        # segment's own usage stays open.
        ownership = [(0, 1, "alpha", "a"), (1, 2, "alpha", "a")]
        jobs, tenants = meter_usage(2, 4, ownership, [(0, 2, 5)])
        self.assertEqual(jobs, (("alpha", "a", 5),))
        self.assertEqual(tenants, (("alpha", 5),))
        # The same reading with an idle tick inside only fixes job + idle,
        # so the job total itself remains undetermined.
        gapped = [(0, 1, "alpha", "a"), (2, 3, "alpha", "a")]
        jobs, tenants = meter_usage(3, 4, gapped, [(0, 3, 4)])
        self.assertEqual(jobs, (("alpha", "a", None),))
        self.assertEqual(tenants, (("alpha", None),))


class ProbePlanningRandomTests(unittest.TestCase):
    def test_planner_against_brute_force(self):
        rng = random.Random(99173)
        for trial in range(80):
            duration = rng.randint(2, 6)
            cap = rng.randint(1, 4)
            cursor = 0
            ownership = []
            n_jobs = 0
            while cursor < duration:
                if rng.random() < 0.25:
                    cursor += 1
                    continue
                end = min(duration, cursor + rng.randint(1, 2))
                ownership.append((cursor, end,
                                  rng.choice(["alpha", "beta"]),
                                  f"j{n_jobs}"))
                n_jobs += 1
                cursor = end
            if not ownership:
                ownership = [(0, duration, "alpha", "j0")]
            readings = []
            for _ in range(rng.randint(0, 3)):
                start = rng.randint(0, duration - 1)
                end = rng.randint(start + 1, duration)
                readings.append((start, end, rng.randint(0, cap * (end - start))))
            if _feasible_vectors(duration, cap, readings) == []:
                with self.assertRaises(MeterConflict):
                    meter_usage(duration, cap, ownership, readings)
                continue
            probes = []
            used_intervals = set()
            for k in range(rng.randint(0, 5)):
                start = rng.randint(0, duration - 1)
                end = rng.randint(start + 1, duration)
                probes.append((f"p{k}", start, end, rng.randint(1, 5)))
            expected = _brute_plan(duration, cap, ownership, readings, probes)
            coords = metering._build_atoms(duration, ownership, readings, probes)
            job_entries, tenant_entries = metering._object_entries(ownership, coords)
            _dist, node_comp, _pin = metering._solve(coords, cap, readings)
            planned = metering._plan_probes(coords, node_comp, probes,
                                            job_entries, tenant_entries)
            self.assertEqual(planned, expected,
                             f"trial {trial}: {ownership} {readings} {probes}")
            if expected is None:
                def cb(pid, s, e):
                    raise AssertionError("device must not be touched")
                with self.assertRaises(ProbeUnavailable):
                    collect_metered(duration, cap, ownership, readings,
                                    probes, 2 * 10**7, cb)
                continue
            # End-to-end with a simulated device returning consistent values.
            vectors = _feasible_vectors(duration, cap, readings)
            truth = vectors[0]
            prefix = [0]
            for value in truth:
                prefix.append(prefix[-1] + value)

            def cb(pid, start, end):
                return prefix[end] - prefix[start]

            minimum = sum(cost for pid, _s, _e, cost in probes
                          if pid in expected)
            if minimum > 0:
                with self.assertRaises(ProbeBudgetExceeded) as ctx:
                    collect_metered(duration, cap, ownership, readings,
                                    probes, minimum - 1, cb)
                self.assertEqual(ctx.exception.minimum_cost, minimum)
            ids, jobs, tenants = collect_metered(duration, cap, ownership,
                                                 readings, probes,
                                                 minimum, cb)
            self.assertEqual(ids, tuple(sorted(ids)))
            self.assertEqual(set(ids), set(expected))
            # The collected totals must match the truth exactly.
            job_intervals = {}
            tenant_intervals = {}
            for start, end, tenant, job in ownership:
                job_intervals.setdefault((tenant, job), []).append((start, end))
                tenant_intervals.setdefault(tenant, []).append((start, end))
            for tenant, job, total in jobs:
                self.assertEqual(total, _object_total(
                    truth, job_intervals[(tenant, job)]))
            for tenant, total in tenants:
                self.assertEqual(total, _object_total(
                    truth, tenant_intervals[tenant]))

    def test_acceptance_case_two(self):
        ownership = [(0, 1, "alpha", "a"), (2, 3, "alpha", "a"),
                     (1, 2, "alpha", "b"), (3, 4, "alpha", "c"),
                     (4, 5, "beta", "d"), (5, 6, "beta", "e")]
        readings = [(0, 4, 8), (1, 2, 1), (4, 6, 5)]
        probes = [("c-only", 3, 4, 2), ("bridge", 3, 5, 2),
                  ("d-only", 4, 5, 5)]
        device = {"c-only": 2, "bridge": 5, "d-only": 3}
        calls = []

        def cb(pid, start, end):
            calls.append(pid)
            return device[pid]

        ids, jobs, tenants = collect_metered(6, 4, ownership, readings,
                                             probes, 4, cb)
        self.assertEqual(calls, ["bridge", "c-only"])
        self.assertEqual(ids, ("bridge", "c-only"))
        self.assertEqual({(t, j): u for t, j, u in jobs},
                         {("alpha", "a"): 5, ("alpha", "b"): 1,
                          ("alpha", "c"): 2, ("beta", "d"): 3,
                          ("beta", "e"): 2})
        # Budget short: fail before touching the device.
        calls.clear()
        with self.assertRaises(ProbeBudgetExceeded) as ctx:
            collect_metered(6, 4, ownership, readings, probes, 3, cb)
        self.assertEqual(ctx.exception.minimum_cost, 4)
        self.assertEqual(calls, [])
        # The extra reading makes bridge alone sufficient.
        calls.clear()
        ids, jobs, _ = collect_metered(6, 4, ownership,
                                       readings + [(3, 4, 2)],
                                       probes, 3, cb)
        self.assertEqual(ids, ("bridge",))
        self.assertEqual(calls, ["bridge"])
        self.assertEqual({(t, j): u for t, j, u in jobs}[("beta", "d")], 3)

    def test_insufficient_options_make_zero_calls(self):
        ownership = [(0, 2, "alpha", "a"), (2, 4, "beta", "b")]
        readings = [(0, 4, 6)]
        probes = [("left", 0, 1, 1)]

        def cb(pid, s, e):
            raise AssertionError

        with self.assertRaises(ProbeUnavailable):
            collect_metered(4, 4, ownership, readings, probes, 100, cb)
        # No probes at all while objects remain undetermined.
        with self.assertRaises(ProbeUnavailable):
            collect_metered(4, 4, ownership, readings, [], 100, cb)

    def test_contradictory_probe_stops_the_sequence(self):
        ownership = [(0, 1, "alpha", "a"), (2, 3, "alpha", "a"),
                     (1, 2, "alpha", "b"), (3, 4, "alpha", "c"),
                     (4, 5, "beta", "d"), (5, 6, "beta", "e")]
        readings = [(0, 4, 8), (1, 2, 1), (4, 6, 5)]
        probes = [("c-only", 3, 4, 2), ("bridge", 3, 5, 2)]
        calls = []

        def over_cap(pid, start, end):
            calls.append(pid)
            return 9  # interval [3,5) physical max is 8

        with self.assertRaises(MeterConflict):
            collect_metered(6, 4, ownership, readings, probes, 4, over_cap)
        self.assertEqual(calls, ["bridge"])

        class Boom(Exception):
            pass

        def boom(pid, start, end):
            calls.append(pid)
            raise Boom("offline")

        calls.clear()
        with self.assertRaises(Boom):
            collect_metered(6, 4, ownership, readings, probes, 4, boom)
        self.assertEqual(calls, ["bridge"])

        # Bad callback return type is a ValueError, also stopping the sequence.
        calls.clear()
        def bad_type(pid, start, end):
            calls.append(pid)
            return 2.0
        with self.assertRaises(ValueError):
            collect_metered(6, 4, ownership, readings, probes, 4, bad_type)
        self.assertEqual(calls, ["bridge"])

    def test_empty_probe_group_completes_when_already_forced(self):
        ownership = [(0, 2, "alpha", "a")]
        readings = [(0, 2, 3)]
        touched = []
        ids, jobs, tenants = collect_metered(
            2, 4, ownership, readings, [("p", 0, 1, 1)], 0,
            lambda *a: touched.append(1) or 0)
        self.assertEqual(ids, ())
        self.assertEqual(touched, [])
        self.assertEqual(jobs, (("alpha", "a", 3),))

    def test_probe_tie_break_prefers_fewer_and_lexicographic(self):
        ownership = [(0, 3, "alpha", "a")]
        readings = []
        # Two equal-cost single probes over the same interval both complete.
        probes = [("zeta", 0, 3, 2), ("alpha-p", 0, 3, 2)]
        ids, _jobs, _tenants = collect_metered(
            3, 4, ownership, readings, probes, 10, lambda *a: 5)
        self.assertEqual(ids, ("alpha-p",))
        # A cheaper two-probe group wins over a costly single probe.
        probes2 = [("cheap1", 0, 2, 1), ("cheap2", 2, 3, 1),
                   ("pricey", 0, 3, 5)]
        ids, _jobs, _tenants = collect_metered(
            3, 4, ownership, readings, probes2, 10, lambda *a: 2)
        self.assertEqual(ids, ("cheap1", "cheap2"))

    def test_callback_boolean_rejected_and_calls_are_independent(self):
        ownership = [(0, 2, "alpha", "a")]
        readings = [(0, 2, 3)]
        probes = [("p", 0, 1, 1)]
        # Already forced: a bool-returning callback must never be invoked.
        touched = []
        ids, _jobs, _tenants = collect_metered(
            2, 4, ownership, readings, probes, 0,
            lambda *a: touched.append(1) or True)
        self.assertEqual(ids, ())
        self.assertEqual(touched, [])

        # When the callback is reached, a bool result is a ValueError even
        # though bool is an int subclass.
        ownership2 = [(0, 2, "alpha", "a")]
        with self.assertRaises(ValueError):
            collect_metered(2, 4, ownership2, [],
                            [("p", 0, 2, 1)], 10, lambda *a: True)

    def test_each_call_uses_only_its_own_read_data(self):
        ownership = [(0, 2, "alpha", "a")]
        probes = [("p", 0, 2, 1)]
        state = {"value": 5}

        def cb(pid, start, end):
            return state["value"]

        ids1, jobs1, _ = collect_metered(2, 4, ownership, [], probes, 10, cb)
        self.assertEqual(jobs1, (("alpha", "a", 5),))
        # A later call with different device data is unaffected by the first.
        state["value"] = 2
        ids2, jobs2, _ = collect_metered(2, 4, ownership, [], probes, 10, cb)
        self.assertEqual(jobs2, (("alpha", "a", 2),))
        self.assertEqual(ids1, ("p",))
        self.assertEqual(ids2, ("p",))

    def test_probe_consistent_with_existing_reading_is_accepted(self):
        # Two jobs; the total reading fixes their sum, the probe splits them.
        ownership = [(0, 2, "alpha", "a"), (2, 4, "beta", "b")]
        readings = [(0, 4, 6)]
        probes = [("p", 0, 2, 1)]
        ids, jobs, tenants = collect_metered(
            4, 4, ownership, readings, probes, 10, lambda *a: 4)
        self.assertEqual(ids, ("p",))
        totals = {(t, j): u for t, j, u in jobs}
        self.assertEqual(totals, {("alpha", "a"): 4, ("beta", "b"): 2})


class ValidationTests(unittest.TestCase):
    def setUp(self):
        self.ownership = [(0, 1, "alpha", "a")]

    def test_base_validation(self):
        good_readings = []
        for bad_duration in (0, 10**9 + 1, True, "6", 1.5):
            with self.assertRaises(ValueError, msg=repr(bad_duration)):
                meter_usage(bad_duration, 4, self.ownership, good_readings)
        for bad_cap in (0, 10**6 + 1, True, 4.0):
            with self.assertRaises(ValueError, msg=repr(bad_cap)):
                meter_usage(6, bad_cap, self.ownership, good_readings)
        for bad_ownership in (
            [], "nope", [(0, 1, "alpha")],
            [((0, 1), 2, "alpha", "a")],
            [(0, 1, "", "a")], [(0, 1, "alpha", "")],
            [(0, 0, "alpha", "a")], [(1, 0, "alpha", "a")],
            [(-1, 1, "alpha", "a")], [(0, 7, "alpha", "a")],
            [(0, 2, "alpha", "a"), (1, 3, "beta", "b")],  # overlap
        ):
            with self.assertRaises(ValueError, msg=repr(bad_ownership)):
                meter_usage(6, 4, bad_ownership, good_readings)

    def test_reading_validation(self):
        for bad_readings in (
            "nope", [(0, 1)], [(0, 1, 1, 2)],
            [((0, 1), 2, 3)],
            [(0, 0, 1)], [(-1, 1, 1)], [(0, 7, 1)],
            [(0, 1, -1)], [(0, 1, True)], [(0, 1, 1.0)],
        ):
            with self.assertRaises(ValueError, msg=repr(bad_readings)):
                meter_usage(6, 4, self.ownership, bad_readings)

    def test_probe_and_budget_validation(self):
        cb = lambda *a: 0
        for bad_probes in (
            "nope", [("p", 0, 1)], [("", 0, 1, 1)],
            [("p", 0, 1, 0)], [("p", 0, 1, True)],
            [("p", 0, 0, 1)], [("p", -1, 1, 1)],
            [("p", 0, 1, 1), ("p", 1, 2, 1)],  # duplicate id
        ):
            with self.assertRaises(ValueError, msg=repr(bad_probes)):
                collect_metered(6, 4, self.ownership, [], bad_probes, 10, cb)
        for bad_budget in (-1, 2 * 10**7 + 1, True, 1.0):
            with self.assertRaises(ValueError):
                collect_metered(6, 4, self.ownership, [],
                                [("p", 0, 1, 1)], bad_budget, cb)
        with self.assertRaises(ValueError):
            collect_metered(6, 4, self.ownership, [],
                            [("p", 0, 1, 1)], 10, "not callable")

    def test_identity_limits(self):
        # 2001 distinct jobs rejected.
        ownership = [(i, i + 1, "alpha", f"j{i}") for i in range(2001)]
        with self.assertRaises(ValueError):
            meter_usage(2001, 4, ownership, [])
        # 257 tenants rejected.
        ownership = [(i, i + 1, f"t{i}", "j") for i in range(257)]
        with self.assertRaises(ValueError):
            meter_usage(257, 4, ownership, [])
        # 12001 segments rejected.
        ownership = [(i, i + 1, "alpha", "j") for i in range(12001)]
        with self.assertRaises(ValueError):
            meter_usage(12001, 4, ownership, [])


class ScaleTests(unittest.TestCase):
    @unittest.skipIf(resource is None, "resource module unavailable")
    def test_billion_tick_instance_under_address_limit(self):
        script = Path(__file__).with_name("perf_metering.py")

        def limit_address_space():
            resource.setrlimit(resource.RLIMIT_AS,
                               (128 * 1024 * 1024, resource.RLIM_INFINITY))

        proc = subprocess.run([sys.executable, "-I", str(script)],
                              capture_output=True, text=True,
                              preexec_fn=limit_address_space, timeout=600)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        result = ast.literal_eval(proc.stdout.strip().splitlines()[-1])
        self.assertEqual(result[0], {"alpha": 8, "beta": 5})
        self.assertEqual(result[1], {("alpha", "a"): 5, ("alpha", "b"): 1,
                                     ("alpha", "c"): 2, ("beta", "d"): 3,
                                     ("beta", "e"): 2})
        self.assertEqual(result[2], ("bridge", "c-only"))


if __name__ == "__main__":
    unittest.main()
