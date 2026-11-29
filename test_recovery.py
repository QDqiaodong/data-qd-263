"""Tests for recovery.py: acceptance scenarios, tie breaks, validation, scale."""

import ast
import random
import resource
import subprocess
import sys
import unittest
from pathlib import Path

from recovery import approve_drain, recovery_recipe


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

DOMAINS = ("blue", "green", "warm")

BLOBS = [
    ("a0", 2, ("green", "warm")),
    ("i1", 1, ("green", "warm")),
    ("f1", 6, ("green", "warm")),
    ("f2", 1, ("blue",)),
    ("tail", 1, ("green",)),
]

CHECKPOINTS = [
    ("c0", "alpha", "compile", 0, [
        ("v0", None, ("a0",))]),
    ("c1", "alpha", "compile", 1, [
        ("inc1", "c0", ("i1",)),
        ("full1", None, ("f1",))]),
    ("c2", "alpha", "compile", 2, [
        ("full2", None, ("f2",)),
        ("tail2", "c1", ("tail",))]),
]

REQ = ("alpha", "compile", 2, 2, 7)


def _tail_warm_catalog():
    blobs = [list(row) for row in BLOBS]
    for row in blobs:
        if row[0] == "tail":
            row[2] = ("green", "warm")
    blobs = [(bid, size, tuple(locs)) for bid, size, locs in blobs]
    return DOMAINS, blobs, CHECKPOINTS


def _beta_catalog(blob_locations):
    blobs = list(BLOBS) + [("b0", 1, blob_locations)]
    checkpoints = list(CHECKPOINTS) + [
        ("cb", "beta", "test", 0, [("bv", None, ("b0",))])]
    return DOMAINS, blobs, checkpoints


class RecoveryRecipeTests(unittest.TestCase):
    def test_two_stage_full_plus_tail_when_blue_offline(self):
        result = recovery_recipe(DOMAINS, BLOBS, CHECKPOINTS, REQ, ("blue",))
        generation, total_bytes, steps = result
        self.assertEqual(generation, 2)
        self.assertEqual(total_bytes, 7)
        self.assertEqual(steps, (
            ("c1", "full1", (("f1", "green"),)),
            ("c2", "tail2", (("tail", "green"),)),
        ))

    def test_byte_ceiling_blocks_generation_two(self):
        req = ("alpha", "compile", 2, 2, 6)
        # gen1 itself cannot satisfy a min generation of 2.
        self.assertIsNone(
            recovery_recipe(DOMAINS, BLOBS, CHECKPOINTS, req, ("blue",)))

    def test_step_ceiling_three_prefers_cheaper_incremental_chain(self):
        req = ("alpha", "compile", 2, 3, 7)
        generation, total_bytes, steps = recovery_recipe(
            DOMAINS, BLOBS, CHECKPOINTS, req, ("blue",))
        self.assertEqual((generation, total_bytes), (2, 4))
        self.assertEqual(steps, (
            ("c0", "v0", (("a0", "green"),)),
            ("c1", "inc1", (("i1", "green"),)),
            ("c2", "tail2", (("tail", "green"),)),
        ))

    def test_blue_full_recipe_when_everything_online(self):
        generation, total_bytes, steps = recovery_recipe(
            DOMAINS, BLOBS, CHECKPOINTS, REQ, ())
        self.assertEqual((generation, total_bytes), (2, 1))
        self.assertEqual(steps, (("c2", "full2", (("f2", "blue"),)),))

    def test_sources_choose_smallest_online_domain_and_sort_blobs(self):
        blobs = [
            ("multi", 3, ("blue", "green", "warm")),
            ("zobj", 1, ("warm",)),
            ("aobj", 1, ("green", "warm")),
        ]
        checkpoints = [
            ("k0", "t", "j", 0, [
                ("v", None, ("zobj", "aobj", "multi"))])]
        _generation, _bytes, steps = recovery_recipe(
            DOMAINS, blobs, checkpoints, ("t", "j", 0, 1, 10), ("blue",))
        self.assertEqual(steps[0][2], (
            ("aobj", "green"),
            ("multi", "green"),
            ("zobj", "warm"),
        ))

    def test_same_blob_in_two_stages_counts_each_time(self):
        blobs = [
            ("shared", 3, ("green",)),
            ("only", 2, ("green",)),
        ]
        checkpoints = [
            ("k0", "t", "j", 0, [("v0", None, ("shared",))]),
            ("k1", "t", "j", 1, [("v1", "k0", ("shared", "only"))]),
        ]
        generation, total_bytes, steps = recovery_recipe(
            DOMAINS, blobs, checkpoints, ("t", "j", 1, 2, 20), ())
        self.assertEqual(generation, 1)
        self.assertEqual(total_bytes, 8)       # 3 + (3 + 2)
        self.assertEqual(len(steps), 2)

    def test_bytes_beat_steps_then_sequence(self):
        blobs = [
            ("a", 1, ("green",)), ("b", 1, ("green",)),
            ("c", 1, ("green",)), ("big", 6, ("green",)),
            ("tailb", 1, ("green",)),
        ]
        checkpoints = [
            ("k0", "t", "j", 0, [
                ("fa", None, ("a",)),
                ("fb", None, ("b",))]),
            ("k1", "t", "j", 1, [
                ("long", "k0", ("c",)),
                ("short", None, ("big",))]),
            ("k2", "t", "j", 2, [
                ("tail", "k1", ("tailb",))]),
        ]
        # Two chains to gen2: short full (6) + tail (1) = 7 bytes, 2 stages;
        # longer full (1) + inc (1) + tail (1) = 3 bytes, 3 stages.
        generation, total_bytes, steps = recovery_recipe(
            DOMAINS, blobs, checkpoints, ("t", "j", 2, 3, 8), ())
        self.assertEqual((generation, total_bytes), (2, 3))
        self.assertEqual([s[1] for s in steps], ["fa", "long", "tail"])
        # Tightening bytes differently: with max_bytes=7 both fit and the
        # 3-byte chain still wins; with max_steps=2 the 7-byte chain wins.
        generation, total_bytes, steps = recovery_recipe(
            DOMAINS, blobs, checkpoints, ("t", "j", 2, 2, 8), ())
        self.assertEqual((generation, total_bytes), (2, 7))
        self.assertEqual([s[1] for s in steps], ["short", "tail"])

    def test_sequence_tie_breaks_on_variant_id(self):
        blobs = [("x", 1, ("green",)), ("y", 1, ("green",)),
                 ("z", 1, ("green",))]
        checkpoints = [
            ("k0", "t", "j", 0, [
                ("v2", None, ("y",)),
                ("v1", None, ("x",))]),
            ("k1", "t", "j", 1, [("inc", "k0", ("z",))]),
        ]
        _generation, _bytes, steps = recovery_recipe(
            DOMAINS, blobs, checkpoints, ("t", "j", 1, 2, 4), ())
        self.assertEqual(steps[0][1], "v1")

    def test_generation_dominates_cost(self):
        blobs = [("cheap", 1, ("green",)), ("dear", 9, ("green",))]
        checkpoints = [
            ("k0", "t", "j", 0, [("v0", None, ("cheap",))]),
            ("k1", "t", "j", 1, [("v1", None, ("dear",))]),
        ]
        generation, total_bytes, _steps = recovery_recipe(
            DOMAINS, blobs, checkpoints, ("t", "j", 1, 1, 10), ())
        self.assertEqual((generation, total_bytes), (1, 9))

    def test_unknown_job_and_unreadable_chain_return_none(self):
        self.assertIsNone(recovery_recipe(
            DOMAINS, BLOBS, CHECKPOINTS, ("nope", "x", 0, 1, 9), ()))
        # green holds the only tail replica after blue goes offline.
        self.assertIsNone(recovery_recipe(
            DOMAINS, BLOBS, CHECKPOINTS, REQ, ("blue", "green")))

    def test_input_order_does_not_change_result(self):
        rng = random.Random(20261129)
        domains = list(DOMAINS)
        blobs = list(BLOBS)
        checkpoints = list(CHECKPOINTS)
        expected = recovery_recipe(DOMAINS, BLOBS, CHECKPOINTS, REQ, ("blue",))
        for _ in range(5):
            rng.shuffle(domains)
            rng.shuffle(blobs)
            rng.shuffle(checkpoints)
            result = recovery_recipe(tuple(domains), tuple(blobs),
                                     tuple(checkpoints), REQ, ("blue",))
            self.assertEqual(result, expected)

    def test_set_inputs_accepted(self):
        result = recovery_recipe(DOMAINS, BLOBS, CHECKPOINTS, REQ, {"blue"})
        self.assertEqual(result[0], 2)


class DrainApprovalTests(unittest.TestCase):
    def _requirements(self):
        return [("alpha", "compile", 2, 2, 7),
                ("beta", "test", 0, 1, 8)]

    def test_refusal_names_state_and_job_without_driver_call(self):
        domains, blobs, checkpoints = _beta_catalog(("green", "warm"))
        calls = []
        ok, detail = approve_drain(
            domains, blobs, checkpoints, self._requirements(),
            ("blue",), lambda planned: calls.append(planned))
        self.assertFalse(ok)
        self.assertEqual(detail, ("green", "alpha", "compile"))
        self.assertEqual(calls, [])

    def test_extra_tail_replica_allows_drain_and_calls_driver_once(self):
        domains, blobs, checkpoints = _tail_warm_catalog()
        _, blobs, checkpoints = _beta_catalog(("green", "warm"))
        # Rebuild with both the warm tail replica and beta's checkpoint.
        blobs = [row if row[0] != "tail" else ("tail", 1, ("green", "warm"))
                 for row in blobs]
        calls = []
        ok, detail = approve_drain(
            domains, blobs, checkpoints, self._requirements(),
            ("blue",), lambda planned: calls.append(planned))
        self.assertEqual((ok, detail), (True, None))
        self.assertEqual(calls, [("blue",)])

    def test_two_full_recipes_cover_either_failure(self):
        domains = ("blue", "green", "warm")
        blobs = [("fg", 1, ("green",)), ("fw", 1, ("warm",))]
        checkpoints = [
            ("k0", "t", "j", 0, [
                ("vg", None, ("fg",)),
                ("vw", None, ("fw",))])]
        calls = []
        ok, detail = approve_drain(
            domains, blobs, checkpoints, [("t", "j", 0, 1, 4)],
            ("blue",), lambda planned: calls.append(planned))
        self.assertEqual((ok, detail), (True, None))
        self.assertEqual(calls, [("blue",)])
        # Losing both full domains leaves no chain: drain green instead and
        # fail warm -> refusal naming warm.
        ok, detail = approve_drain(
            domains, blobs, checkpoints, [("t", "j", 0, 1, 4)],
            ("green",), lambda planned: calls.append(planned))
        self.assertEqual((ok, detail), (False, ("warm", "t", "j")))

    def test_crossed_incremental_chains_fail_on_either_domain(self):
        domains = ("blue", "green", "warm")
        blobs = [
            ("fa", 1, ("green",)), ("ia", 1, ("warm",)),
            ("fb", 1, ("warm",)), ("ib", 1, ("green",)),
        ]
        checkpoints = [
            ("a0", "cross", "a", 0, [("f", None, ("fa",))]),
            ("a1", "cross", "a", 1, [("i", "a0", ("ia",))]),
            ("b0", "cross", "b", 0, [("f", None, ("fb",))]),
            ("b1", "cross", "b", 1, [("i", "b0", ("ib",))]),
        ]
        requirements = [("cross", "a", 1, 2, 4),
                        ("cross", "b", 1, 2, 4)]
        calls = []
        ok, detail = approve_drain(
            domains, blobs, checkpoints, requirements, ("blue",),
            lambda planned: calls.append(planned))
        self.assertFalse(ok)
        # green fails first in id order; job a loses its full and job b only
        # keeps its lower generation, and ("cross", "a") is reported first.
        self.assertEqual(detail, ("green", "cross", "a"))
        self.assertEqual(calls, [])

    def test_lower_generation_recovery_still_refuses_drain(self):
        domains = ("blue", "green", "warm")
        blobs = [("fb", 1, ("warm",)), ("ib", 1, ("green",))]
        checkpoints = [
            ("b0", "cross", "b", 0, [("f", None, ("fb",))]),
            ("b1", "cross", "b", 1, [("i", "b0", ("ib",))]),
        ]
        ok, detail = approve_drain(
            domains, blobs, checkpoints, [("cross", "b", 1, 2, 4)],
            ("blue",), lambda planned: None)
        self.assertEqual(ok, False)
        self.assertEqual(detail, ("green", "cross", "b"))

    def test_base_state_failure_uses_none_domain(self):
        domains = ("blue", "green")
        blobs = [("only", 1, ("blue",))]
        checkpoints = [("k0", "t", "j", 0, [("v", None, ("only",))])]
        ok, detail = approve_drain(
            domains, blobs, checkpoints, [("t", "j", 0, 1, 4)],
            ("blue",), lambda planned: None)
        self.assertEqual((ok, detail), (False, (None, "t", "j")))

    def test_same_state_reports_lexicographically_first_job(self):
        domains = ("blue", "green")
        blobs = [("only", 1, ("blue",))]
        checkpoints = [
            ("z0", "z", "z", 0, [("v", None, ("only",))]),
            ("a0", "a", "m", 0, [("v", None, ("only",))]),
        ]
        requirements = [("z", "z", 0, 1, 4), ("a", "m", 0, 1, 4)]
        ok, detail = approve_drain(
            domains, blobs, checkpoints, requirements, ("blue",),
            lambda planned: None)
        self.assertEqual(detail, (None, "a", "m"))

    def test_callback_exception_propagates_and_is_single_call(self):
        calls = []

        def driver(planned):
            calls.append(planned)
            raise RuntimeError("driver down")

        with self.assertRaises(RuntimeError):
            approve_drain(DOMAINS, BLOBS, CHECKPOINTS,
                          [("alpha", "compile", 0, 1, 9)], ("blue",), driver)
        self.assertEqual(calls, [("blue",)])

    def test_randomized_drain_cross_check_against_recovery_recipe(self):
        rng = random.Random(424242)
        for _trial in range(40):
            domain_names = tuple("d%02d" % k for k in range(rng.randint(2, 5)))
            blobs = []
            for b in range(rng.randint(2, 8)):
                locations = tuple(sorted(rng.sample(
                    list(domain_names), rng.randint(1, len(domain_names)))))
                blobs.append(("b%d" % b, rng.randint(1, 4), locations))
            jobs = [("t", "j%d" % k) for k in range(rng.randint(1, 3))]
            checkpoints = []
            requirements = []
            for tenant, job in jobs:
                gens = rng.randint(1, 4)
                for gen in range(gens):
                    variants = []
                    if rng.random() < 0.8:
                        refs = tuple(sorted(rng.sample(
                            [row[0] for row in blobs],
                            rng.randint(1, min(3, len(blobs))))))
                        variants.append(("f%d" % gen, None, refs))
                    if gen > 0 and rng.random() < 0.8:
                        refs = tuple(sorted(rng.sample(
                            [row[0] for row in blobs],
                            rng.randint(1, min(3, len(blobs))))))
                        variants.append(
                            ("i%d" % gen, "%s-c%d" % (job, gen - 1), refs))
                    if not variants:
                        variants.append(("f%d" % gen, None, (blobs[0][0],)))
                    checkpoints.append(
                        ("%s-c%d" % (job, gen), tenant, job, gen, variants))
                requirements.append(
                    (tenant, job, rng.randint(0, gens - 1),
                     rng.randint(1, 4), rng.randint(1, 10)))
            drain = tuple(sorted(rng.sample(
                list(domain_names), rng.randint(1, len(domain_names) - 1))))
            calls = []
            ok, detail = approve_drain(
                domain_names, blobs, checkpoints, requirements, drain,
                lambda planned: calls.append(planned))

            # Independent oracle: replay every required state with the
            # public recovery_recipe entry.
            states = [tuple(sorted(drain))]
            states += [tuple(sorted(set(drain) | {d}))
                       for d in domain_names if d not in drain]
            expected_ok = True
            expected_detail = None
            ordered = sorted(requirements, key=lambda item: item[:2])
            for state_index, offline in enumerate(states):
                for tenant, job, min_gen, max_steps, max_bytes in ordered:
                    chain = recovery_recipe(
                        domain_names, blobs, checkpoints,
                        (tenant, job, min_gen, max_steps, max_bytes), offline)
                    if chain is None:
                        expected_ok = False
                        extra = None if state_index == 0 else (
                            sorted(set(offline) - set(drain))[0])
                        expected_detail = (extra, tenant, job)
                        break
                if not expected_ok:
                    break
            self.assertEqual((ok, detail), (expected_ok, expected_detail))
            self.assertEqual(calls, [drain] if expected_ok else [])

    def test_invalid_arguments_never_invoke_driver(self):
        calls = []
        driver = lambda planned: calls.append(planned)
        with self.assertRaises(ValueError):
            approve_drain(DOMAINS, BLOBS, CHECKPOINTS,
                          [("alpha", "compile", 0, 1, 9)], ("blue",),
                          "not callable")
        with self.assertRaises(ValueError):
            approve_drain(DOMAINS, BLOBS, CHECKPOINTS, [], ("blue",), driver)
        with self.assertRaises(ValueError):
            approve_drain(DOMAINS, BLOBS, CHECKPOINTS,
                          [("alpha", "compile", 0, 1, 9)], ("cyan",), driver)
        with self.assertRaises(ValueError):
            approve_drain(DOMAINS, BLOBS, CHECKPOINTS,
                          [("alpha", "compile", 0, 1, 9),
                           ("alpha", "compile", 1, 1, 9)],
                          ("blue",), driver)
        self.assertEqual(calls, [])


class ValidationTests(unittest.TestCase):
    def _good(self):
        return list(DOMAINS), list(BLOBS), list(CHECKPOINTS)

    def test_reject_bad_domain_lists(self):
        domains, blobs, checkpoints = self._good()
        with self.assertRaises(ValueError):
            recovery_recipe([], blobs, checkpoints, REQ, ())
        with self.assertRaises(ValueError):
            recovery_recipe(("blue", ""), blobs, checkpoints, REQ, ())
        with self.assertRaises(ValueError):
            recovery_recipe(("blue", 4), blobs, checkpoints, REQ, ())
        with self.assertRaises(ValueError):
            recovery_recipe(("blue", "blue"), blobs, checkpoints, REQ, ())
        with self.assertRaises(ValueError):
            recovery_recipe("blue", blobs, checkpoints, REQ, ())

    def test_reject_bad_blobs(self):
        domains, blobs, checkpoints = self._good()
        bad_blob = list(blobs)
        bad_blob.append(("a0", 2, ("green",)))  # duplicate id
        with self.assertRaises(ValueError):
            recovery_recipe(domains, bad_blob, checkpoints, REQ, ())
        bad_blob = list(blobs) + [("new", True, ("green",))]
        with self.assertRaises(ValueError):
            recovery_recipe(domains, bad_blob, checkpoints, REQ, ())
        bad_blob = list(blobs) + [("new", 0, ("green",))]
        with self.assertRaises(ValueError):
            recovery_recipe(domains, bad_blob, checkpoints, REQ, ())
        bad_blob = list(blobs) + [("new", 1, ("green", "green"))]
        with self.assertRaises(ValueError):
            recovery_recipe(domains, bad_blob, checkpoints, REQ, ())
        bad_blob = list(blobs) + [("new", 1, ("cyan",))]
        with self.assertRaises(ValueError):
            recovery_recipe(domains, bad_blob, checkpoints, REQ, ())
        bad_blob = list(blobs) + [("new", 1, ())]
        with self.assertRaises(ValueError):
            recovery_recipe(domains, bad_blob, checkpoints, REQ, ())

    def test_reject_bad_checkpoints(self):
        domains, blobs, _ = self._good()
        with self.assertRaises(ValueError):
            recovery_recipe(domains, blobs, [
                ("c0", "alpha", "compile", 0, [])], REQ, ())
        with self.assertRaises(ValueError):
            recovery_recipe(domains, blobs, [
                ("c0", "alpha", "compile", -1, [("v", None, ("a0",))])],
                REQ, ())
        with self.assertRaises(ValueError):
            recovery_recipe(domains, blobs, [
                ("c0", "", "compile", 0, [("v", None, ("a0",))])], REQ, ())
        with self.assertRaises(ValueError):
            recovery_recipe(domains, blobs, [
                ("c0", "alpha", "compile", 0, [("v", None, ("a0", "a0"))])],
                REQ, ())
        with self.assertRaises(ValueError):
            recovery_recipe(domains, blobs, [
                ("c0", "alpha", "compile", 0, [("v", None, ("ghost",))])],
                REQ, ())
        # Four variants exceed the three-recipe limit.
        many = [("v%d" % k, None, ("a0",)) for k in range(4)]
        with self.assertRaises(ValueError):
            recovery_recipe(domains, blobs, [
                ("c0", "alpha", "compile", 0, many)], REQ, ())
        # Duplicate variant id.
        with self.assertRaises(ValueError):
            recovery_recipe(domains, blobs, [
                ("c0", "alpha", "compile", 0, [
                    ("v", None, ("a0",)), ("v", None, ("i1",))])], REQ, ())

    def test_reject_bad_base_references(self):
        domains, blobs, _ = self._good()
        with self.assertRaises(ValueError):
            recovery_recipe(domains, blobs, [
                ("c1", "alpha", "compile", 1, [("v", "ghost", ("a0",))])],
                REQ, ())
        other_job = [
            ("c0", "other", "job", 0, [("v", None, ("a0",))]),
            ("c1", "alpha", "compile", 1, [("v", "c0", ("i1",))]),
        ]
        with self.assertRaises(ValueError):
            recovery_recipe(domains, blobs, other_job, REQ, ())
        future_base = [
            ("c1", "alpha", "compile", 1, [("v", "c2", ("i1",))]),
            ("c2", "alpha", "compile", 2, [("v", None, ("f1",))]),
        ]
        with self.assertRaises(ValueError):
            recovery_recipe(domains, blobs, future_base, REQ, ())

    def test_reject_duplicate_generations_and_ids(self):
        domains, blobs, _ = self._good()
        rows = [
            ("c0", "t", "j", 0, [("v", None, ("a0",))]),
            ("c0", "t", "j", 1, [("w", None, ("i1",))]),
        ]
        with self.assertRaises(ValueError):
            recovery_recipe(domains, blobs, rows, REQ, ())
        rows = [
            ("c0", "t", "j", 0, [("v", None, ("a0",))]),
            ("c1", "t", "j", 0, [("w", None, ("i1",))]),
        ]
        with self.assertRaises(ValueError):
            recovery_recipe(domains, blobs, rows, REQ, ())

    def test_reject_bad_requirements_and_offline(self):
        domains, blobs, checkpoints = self._good()
        for bad in (
            ("alpha", "compile", True, 2, 7),
            ("alpha", "compile", 2, 0, 7),
            ("alpha", "compile", 2, 9, 7),
            ("alpha", "compile", 2, 2, 0),
            ("alpha", "compile", 2, 2, 2**55 + 1),
            ("alpha", "", 2, 2, 7),
            ("alpha", "compile", 2, 2),
        ):
            with self.assertRaises(ValueError):
                recovery_recipe(domains, blobs, checkpoints, bad, ())
        with self.assertRaises(ValueError):
            recovery_recipe(domains, blobs, checkpoints, REQ, ("cyan",))
        with self.assertRaises(ValueError):
            recovery_recipe(domains, blobs, checkpoints, REQ, ("blue", "blue"))

    def test_approve_rejects_duplicate_drain_domains(self):
        with self.assertRaises(ValueError):
            approve_drain(DOMAINS, BLOBS, CHECKPOINTS,
                          [("alpha", "compile", 0, 1, 9)],
                          ("blue", "blue"), lambda planned: None)

    def test_boundary_values_accepted(self):
        domains = ("d0", "d1")
        blobs = [("big", 2**40, ("d0",))]
        checkpoints = [("c0", "t", "j", 2**31 - 1,
                        [("v", None, ("big",))])]
        generation, total_bytes, steps = recovery_recipe(
            domains, blobs, checkpoints,
            ("t", "j", 2**31 - 1, 8, 2**55), ())
        self.assertEqual((generation, total_bytes), (2**31 - 1, 2**40))
        self.assertEqual(steps[0][2], (("big", "d0"),))

    def test_boundary_values_rejected(self):
        domains = ("d0",)
        blobs = [("b", 1, ("d0",))]
        checkpoints = [("c0", "t", "j", 0, [("v", None, ("b",))])]
        with self.assertRaises(ValueError):
            recovery_recipe(domains, [("b", 2**40 + 1, ("d0",))],
                            checkpoints, ("t", "j", 0, 1, 9), ())
        with self.assertRaises(ValueError):
            recovery_recipe(domains, blobs,
                            [("c0", "t", "j", 2**31, [("v", None, ("b",))])],
                            ("t", "j", 0, 1, 9), ())
        with self.assertRaises(ValueError):
            recovery_recipe(domains, blobs, checkpoints,
                            ("t", "j", 0, 1, 2**55 + 1), ())

    def test_brute_force_cross_check_on_small_catalogs(self):
        rng = random.Random(777)
        for trial in range(60):
            domains = tuple("d%02d" % k for k in range(rng.randint(1, 4)))
            n_blobs = rng.randint(1, 6)
            blobs = []
            for b in range(n_blobs):
                locations = tuple(sorted(
                    rng.sample(list(domains), rng.randint(1, len(domains)))))
                blobs.append(("b%d" % b, rng.randint(1, 5), locations))
            n_gens = rng.randint(1, 4)
            checkpoints = []
            for gen in range(n_gens):
                variants = []
                if rng.random() < 0.7:
                    refs = tuple(rng.sample(
                        [row[0] for row in blobs], rng.randint(1, min(3, n_blobs))))
                    variants.append(("full%d" % gen, None, refs))
                if gen > 0 and rng.random() < 0.8:
                    refs = tuple(rng.sample(
                        [row[0] for row in blobs], rng.randint(1, min(3, n_blobs))))
                    variants.append(("inc%d" % gen, "c%d" % (gen - 1), refs))
                if not variants:
                    refs = (blobs[0][0],)
                    variants.append(("full%d" % gen, None, refs))
                checkpoints.append(("c%d" % gen, "t", "j", gen, variants))
            offline = tuple(sorted(rng.sample(
                list(domains), rng.randint(0, len(domains)))))
            max_steps = rng.randint(1, 4)
            max_bytes = rng.randint(1, 12)
            requirement = ("t", "j", 0, max_steps, max_bytes)
            result = recovery_recipe(domains, blobs, checkpoints,
                                     requirement, offline)
            expected = _brute_recovery(domains, blobs, checkpoints,
                                       max_steps, max_bytes, offline)
            self.assertEqual(_signature(result), expected,
                             f"trial {trial}: {result} vs {expected}")


def _brute_recovery(domains, blobs, checkpoints, max_steps, max_bytes, offline):
    """Exhaustive enumeration of every recipe chain under one offline set."""
    size_of = {bid: size for bid, size, _locs in blobs}
    locs_of = {bid: set(locs) for bid, _size, locs in blobs}
    offline = set(offline)
    by_gen = {row[3]: row for row in checkpoints}
    best = None

    def readable(blob_ids):
        return all(locs_of[b] - offline for b in blob_ids)

    def visit(gen, chain, total_bytes, steps):
        nonlocal best
        if steps <= max_steps and total_bytes <= max_bytes:
            key = (-gen, total_bytes, steps,
                   tuple((c, v) for c, v, _s in chain))
            if best is None or key < best[0]:
                best = (key, (gen, total_bytes, tuple(chain)))
        ckpt = by_gen.get(gen)
        if ckpt is None or steps == max_steps:
            return
        # Extend from every later checkpoint whose recipe bases on this one.
        for later in sorted(g for g in by_gen if g > gen):
            row = by_gen[later]
            for variant_id, base_id, blob_ids in row[4]:
                if base_id != ckpt[0]:
                    continue
                cost = sum(size_of[b] for b in blob_ids)
                if total_bytes + cost > max_bytes or not readable(blob_ids):
                    continue
                step = (row[0], variant_id, None)
                visit(later, chain + [step], total_bytes + cost, steps + 1)

    for gen in sorted(by_gen):
        row = by_gen[gen]
        for variant_id, base_id, blob_ids in row[4]:
            if base_id is not None or not readable(blob_ids):
                continue
            cost = sum(size_of[b] for b in blob_ids)
            if cost > max_bytes:
                continue
            visit(gen, [(row[0], variant_id, None)], cost, 1)
    if best is None:
        return None
    gen, total_bytes, chain = best[1]
    return (gen, total_bytes, tuple((c, v) for c, v, _s in chain))


def _signature(result):
    if result is None:
        return None
    gen, total_bytes, steps = result
    return gen, total_bytes, tuple((c, v) for c, v, _s in steps)


class ScaleTests(unittest.TestCase):
    @unittest.skipIf(resource is None, "resource module unavailable")
    def test_two_drain_judgements_under_address_and_time_limits(self):
        script = Path(__file__).with_name("perf_recovery.py")

        def limit_address_space():
            resource.setrlimit(resource.RLIMIT_AS,
                               (192 * 1024 * 1024, resource.RLIM_INFINITY))

        proc = subprocess.run([sys.executable, "-I", str(script)],
                              capture_output=True, text=True,
                              preexec_fn=limit_address_space, timeout=300)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        summary = ast.literal_eval(proc.stdout.strip().splitlines()[-1])
        # First judgement refuses on the critical job's private domain;
        # the second approves after the extra replica is added.
        self.assertEqual(summary["first"],
                         (False, ("g1999", "crit", "job")))
        self.assertEqual(summary["second"], (True, None))
        self.assertEqual(summary["driver_calls"], 1)
        self.assertEqual(summary["elapsed"], summary["elapsed"])
        self.assertLess(summary["elapsed"], 24.0)
        # Spot-checked delivered read lists restart at a later full recipe
        # and still reach the required generation.
        self.assertEqual(summary["ordinary_spot"][0], 11)
        self.assertEqual(summary["ordinary_spot"][3], "full10")
        self.assertEqual(summary["shared_spot"][0], 11)
        self.assertEqual(summary["shared_spot"][3], "full10")
        self.assertEqual(summary["critical_spot"][0], 11)
        self.assertTrue(summary["critical_spot"][3].startswith("crit-c"))


if __name__ == "__main__":
    unittest.main()
