import ast
import json
import random
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier

from budget import (Balance, Budget, BudgetExceeded, Reservation,
                    ReservationConflict, WindowUnavailable)

try:
    import resource
except ImportError:  # pragma: no cover - non-POSIX platforms
    resource = None


class BudgetTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / "compute.sqlite"
        self.budget = Budget(self.path)
        self.budget.register("team-a", 10)

    def test_settlement_changes_admission_and_survives_reopen(self):
        self.budget.reserve("team-a", "build", 8)
        with self.assertRaises(BudgetExceeded):
            self.budget.reserve("team-a", "scan", 5)
        self.budget.settle("team-a", "build", 4)
        reopened = Budget(self.path)
        reopened.reserve("team-a", "scan", 5)
        self.assertEqual(reopened.balance("team-a"), Balance(10, 5, 4))
        self.assertEqual(reopened.reserve("team-a", "build", 8), Reservation(8, 4))
        self.assertEqual(reopened.settle("team-a", "build", 4), Reservation(8, 4))
        with self.assertRaises(ReservationConflict):
            reopened.settle("team-a", "build", 3)
        with self.assertRaises(ReservationConflict):
            reopened.reserve("team-a", "build", 9)
        self.assertEqual(reopened.balance("team-a"), Balance(10, 5, 4))

    def test_excess_settlement_preserves_reservation(self):
        self.budget.reserve("team-a", "build", 4)
        self.budget.reserve("team-a", "scan", 4)
        with self.assertRaises(BudgetExceeded):
            self.budget.settle("team-a", "build", 7)
        self.assertEqual(self.budget.balance("team-a"), Balance(10, 8, 0))
        self.assertEqual(self.budget.reserve("team-a", "build", 4), Reservation(4))
        self.budget.settle("team-a", "scan", 0)
        self.budget.settle("team-a", "build", 7)
        self.assertEqual(self.budget.balance("team-a"), Balance(10, 0, 7))

    def test_parallel_clients_cannot_overbook(self):
        start = Barrier(2, timeout=5)

        def reserve(job):
            client = Budget(self.path)
            start.wait()
            try:
                client.reserve("team-a", job, 6)
            except BudgetExceeded:
                return False
            return True

        with ThreadPoolExecutor(max_workers=2) as pool:
            self.assertEqual(sorted(pool.map(reserve, ["build", "scan"])), [False, True])
        self.assertEqual(self.budget.balance("team-a"), Balance(10, 6, 0))

    def test_baseline_ledger_opens_and_keeps_working(self):
        path = self.path.parent / "baseline.sqlite"
        raw = sqlite3.connect(path)
        raw.execute("CREATE TABLE accounts (tenant TEXT PRIMARY KEY, allowance INTEGER NOT NULL)")
        raw.execute("""CREATE TABLE reservations (
            tenant TEXT NOT NULL REFERENCES accounts(tenant), job TEXT NOT NULL,
            estimate INTEGER NOT NULL, actual INTEGER, PRIMARY KEY (tenant, job))""")
        raw.execute("INSERT INTO accounts VALUES ('old', 10)")
        raw.execute("INSERT INTO reservations VALUES ('old', 'build', 5, NULL)")
        raw.commit()
        raw.close()

        budget = Budget(path)
        self.assertEqual(budget.balance("old"), Balance(10, 5, 0))
        budget.settle("old", "build", 3)
        budget.reserve("old", "scan", 4)
        self.assertEqual(budget.balance("old"), Balance(10, 4, 3))
        with self.assertRaises(ReservationConflict):
            budget.configure_calendar({"cpu": [1]})
            budget.configure_calendar({"cpu": [2]})


class WindowedTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / "compute.sqlite"
        self.budget = Budget(self.path)

    def configure(self, calendar, tenants):
        self.budget.configure_calendar(calendar)
        for tenant, allowance in tenants.items():
            self.budget.register(tenant, allowance)

    def reserve_scenario_one(self, d_latest=1):
        self.configure({"cpu": [1, 1, 1], "gpu": [1, 0, 0]}, {"alpha": 10, "beta": 10})
        self.budget.reserve_windowed("alpha", [("a", 2, 0, 2, ["cpu", "gpu"]),
                                               ("b", 2, 0, 2, ["cpu", "gpu"])])
        self.budget.reserve_windowed("beta", [("c", 2, 0, 1, ["cpu"]),
                                              ("d", 2, 0, d_latest, ["cpu"])])

    def test_claim_picks_lexicographically_smallest_plan(self):
        self.reserve_scenario_one(d_latest=1)
        self.assertEqual(self.budget.claim_slot(0, {"cpu": 1, "gpu": 1}),
                         (("alpha", "a", "gpu"), ("beta", "c", "cpu")))
        self.assertEqual(self.budget.claim_slot(1, {"cpu": 1, "gpu": 0}),
                         (("beta", "d", "cpu"),))
        self.assertEqual(self.budget.claim_slot(2, {"cpu": 1, "gpu": 0}),
                         (("alpha", "b", "cpu"),))

    def test_claim_tie_break_changes_with_windows(self):
        self.reserve_scenario_one(d_latest=2)
        self.assertEqual(self.budget.claim_slot(0, {"cpu": 1, "gpu": 1}),
                         (("alpha", "a", "cpu"), ("alpha", "b", "gpu")))
        self.assertEqual(self.budget.claim_slot(1, {"cpu": 1, "gpu": 0}),
                         (("beta", "c", "cpu"),))
        self.assertEqual(self.budget.claim_slot(2, {"cpu": 1, "gpu": 0}),
                         (("beta", "d", "cpu"),))

    def test_failed_claims_preserve_state_and_settle_frees_units(self):
        self.reserve_scenario_one(d_latest=1)
        with self.assertRaises(WindowUnavailable):
            self.budget.claim_slot(0, {"cpu": 0, "gpu": 1})
        with self.assertRaises(WindowUnavailable):
            self.budget.claim_slot(1, {"cpu": 1, "gpu": 0})
        self.assertEqual(self.budget.balance("alpha"), Balance(10, 4, 0))
        self.assertEqual(self.budget.balance("beta"), Balance(10, 4, 0))
        with self.assertRaises(ReservationConflict):
            self.budget.settle("alpha", "a", 0)

        claimed = (("alpha", "a", "gpu"), ("beta", "c", "cpu"))
        self.assertEqual(self.budget.claim_slot(0, {"cpu": 1, "gpu": 1}), claimed)
        reopened = Budget(self.path)
        self.assertEqual(reopened.claim_slot(0, {"cpu": 1, "gpu": 1}), claimed)
        with self.assertRaises(ReservationConflict):
            reopened.claim_slot(0, {"cpu": 0, "gpu": 1})
        reopened.claim_slot(1, {"cpu": 1, "gpu": 0})
        with self.assertRaises(ReservationConflict):
            reopened.claim_slot(0, {"cpu": 1, "gpu": 1})

        self.assertEqual(reopened.balance("alpha"), Balance(10, 4, 0))
        with self.assertRaises(BudgetExceeded):
            reopened.reserve("alpha", "scan", 7)
        reopened.settle("alpha", "a", 0)
        reopened.reserve("alpha", "scan", 7)
        self.assertEqual(reopened.balance("alpha"), Balance(10, 9, 0))

    def test_failed_batches_leave_no_partial_reservations(self):
        self.configure({"cpu": [1, 1, 1]}, {"alpha": 5, "beta": 5})
        with self.assertRaises(BudgetExceeded):
            self.budget.reserve_windowed("alpha", [("x", 3, 1, 2, ["cpu"]),
                                                   ("y", 3, 1, 2, ["cpu"])])
        self.assertEqual(self.budget.balance("alpha"), Balance(5, 0, 0))
        self.assertEqual(self.budget.reserve_windowed("alpha", [("x", 3, 1, 2, ["cpu"])]),
                         (("x", Reservation(3)),))

        self.budget.reserve_windowed("beta", [("w", 2, 0, 0, ["cpu"])])
        with self.assertRaises(WindowUnavailable):
            self.budget.reserve_windowed("alpha", [("z", 2, 0, 0, ["cpu"])])
        self.assertEqual(self.budget.balance("alpha"), Balance(5, 3, 0))
        self.assertEqual(self.budget.reserve_windowed("alpha", [("z", 2, 0, 1, ["cpu"])]),
                         (("z", Reservation(2)),))
        self.assertEqual(self.budget.balance("alpha"), Balance(5, 5, 0))

    def test_concurrent_reservations_contend_for_one_seat(self):
        self.configure({"cpu": [1]}, {"alpha": 5, "beta": 5})
        start = Barrier(2, timeout=5)

        def submit(tenant):
            client = Budget(self.path)
            start.wait()
            try:
                client.reserve_windowed(tenant, [("job", 1, 0, 0, ["cpu"])])
            except WindowUnavailable:
                return False
            return True

        with ThreadPoolExecutor(max_workers=2) as pool:
            self.assertEqual(sorted(pool.map(submit, ["alpha", "beta"])), [False, True])

    def test_concurrent_claims_share_one_result(self):
        self.configure({"cpu": [1]}, {"alpha": 5})
        self.budget.reserve_windowed("alpha", [("a", 1, 0, 0, ["cpu"])])
        start = Barrier(2, timeout=5)

        def claim():
            client = Budget(self.path)
            start.wait()
            return client.claim_slot(0, {"cpu": 1})

        with ThreadPoolExecutor(max_workers=2) as pool:
            first, second = pool.map(lambda _: claim(), range(2))
        self.assertEqual(first, second)
        self.assertEqual(first, (("alpha", "a", "cpu"),))

    def test_calendar_rules(self):
        for bad in ({}, {"p": []}, {"": [1]}, {"p": [1] * 2049},
                    {"p": [-1]}, {"p": [33]}, {"p": [True]},
                    {"a": [1], "b": [1, 2]}, "not-a-mapping",
                    {f"p{i}": [1] for i in range(9)}):
            with self.assertRaises(ValueError, msg=repr(bad)):
                self.budget.configure_calendar(bad)
        with self.assertRaises(ReservationConflict):
            self.budget.reserve_windowed("alpha", [("a", 1, 0, 0, ["cpu"])])

        self.budget.configure_calendar({"cpu": [1, 1], "gpu": [0, 1]})
        self.budget.configure_calendar({"gpu": [0, 1], "cpu": [1, 1]})
        with self.assertRaises(ReservationConflict):
            self.budget.configure_calendar({"cpu": [1, 1], "gpu": [0, 0]})
        with self.assertRaises(KeyError):
            self.budget.reserve_windowed("ghost", [("a", 1, 0, 0, ["cpu"])])

    def test_reserve_windowed_parameter_validation(self):
        self.configure({"cpu": [1, 1], "gpu": [0, 1]}, {"alpha": 50})
        good = ("a", 1, 0, 1, ["cpu"])
        for bad in ([], [good[:-1]], [good + ("extra",)],
                    [("a", True, 0, 1, ["cpu"])], [("a", 0, 0, 1, ["cpu"])],
                    [("a", 1, True, 1, ["cpu"])], [("a", 1, 0, True, ["cpu"])],
                    [("a", 1, 1, 0, ["cpu"])], [("a", 1, -1, 0, ["cpu"])],
                    [("a", 1, 0, 2, ["cpu"])], [("a", 1, 0, 1, [])],
                    [("a", 1, 0, 1, ["cpu", "cpu"])], [("a", 1, 0, 1, ["nope"])],
                    [("a", 1, 0, 1, "cpu")], [("", 1, 0, 1, ["cpu"])],
                    [good, good], [("a", 1, 0, 1, ["cpu"]), ("a", 1, 0, 1, ["gpu"])]):
            with self.assertRaises(ValueError, msg=repr(bad)):
                self.budget.reserve_windowed("alpha", bad)
        with self.assertRaises(ValueError):
            self.budget.reserve_windowed("alpha", [("j%d" % i, 1, 0, 1, ["cpu"])
                                                   for i in range(5001)])
        result = self.budget.reserve_windowed("alpha", [good])
        self.assertEqual(result, (("a", Reservation(1)),))

    def test_claim_slot_validation(self):
        self.configure({"cpu": [1, 1], "gpu": [0, 1]}, {"alpha": 5})
        self.budget.reserve_windowed("alpha", [("a", 1, 0, 1, ["cpu"])])
        for bad_slot in (True, -1, 2, "0"):
            with self.assertRaises(ValueError, msg=repr(bad_slot)):
                self.budget.claim_slot(bad_slot, {"cpu": 1, "gpu": 0})
        for bad_live in ({"cpu": 1}, {"cpu": 1, "gpu": 0, "x": 0},
                         {"cpu": True, "gpu": 0}, {"cpu": -1, "gpu": 0},
                         {"cpu": 2, "gpu": 0}, {"cpu": 1, "gpu": 1},
                         "not-a-mapping"):
            with self.assertRaises(ValueError, msg=repr(bad_live)):
                self.budget.claim_slot(0, bad_live)
        plain = Budget(self.path.parent / "plain.sqlite")
        with self.assertRaises(ReservationConflict):
            plain.claim_slot(0, {})

    def test_windowed_identity_conflicts_and_replay(self):
        self.configure({"cpu": [1, 1], "gpu": [1, 1]}, {"alpha": 20})
        self.budget.reserve("alpha", "plain", 2)
        with self.assertRaises(ReservationConflict):
            self.budget.reserve_windowed("alpha", [("plain", 2, 0, 1, ["cpu"])])
        with self.assertRaises(ReservationConflict):
            self.budget.reserve_windowed("alpha", [("plain", 3, 0, 1, ["cpu"])])

        first = self.budget.reserve_windowed(
            "alpha", [("b", 2, 0, 1, ["gpu", "cpu"]), ("a", 3, 0, 1, ["cpu"])])
        self.assertEqual([job for job, _ in first], ["a", "b"])
        with self.assertRaises(ReservationConflict):
            self.budget.reserve("alpha", "a", 3)
        with self.assertRaises(ReservationConflict):
            self.budget.reserve_windowed("alpha", [("a", 4, 0, 1, ["cpu"])])
        with self.assertRaises(ReservationConflict):
            self.budget.reserve_windowed("alpha", [("a", 3, 0, 0, ["cpu"])])
        with self.assertRaises(ReservationConflict):
            self.budget.reserve_windowed("alpha", [("a", 3, 0, 1, ["cpu", "gpu"])])

        replay = self.budget.reserve_windowed(
            "alpha", [("c", 1, 0, 1, ["gpu"]), ("a", 3, 0, 1, ["cpu"]),
                      ("b", 2, 0, 1, ["cpu", "gpu"])])
        self.assertEqual([job for job, _ in replay], ["a", "b", "c"])
        self.assertEqual(dict(replay)["b"], Reservation(2))

        self.assertEqual(self.budget.claim_slot(0, {"cpu": 1, "gpu": 1}),
                         (("alpha", "a", "cpu"), ("alpha", "b", "gpu")))
        self.assertEqual(dict(self.budget.reserve_windowed("alpha", [("a", 3, 0, 1, ["cpu"])]))["a"],
                         Reservation(3))
        self.budget.settle("alpha", "a", 1)
        self.assertEqual(dict(self.budget.reserve_windowed("alpha", [("a", 3, 0, 1, ["cpu"])]))["a"],
                         Reservation(3, 1))
        self.budget.claim_slot(1, {"cpu": 1, "gpu": 1})
        self.assertEqual(dict(self.budget.reserve_windowed("alpha", [("a", 3, 0, 1, ["cpu"])]))["a"],
                         Reservation(3, 1))

    def test_windowed_settle_rules(self):
        self.configure({"cpu": [2, 1]}, {"alpha": 10})
        self.budget.reserve_windowed("alpha", [("a", 4, 0, 0, ["cpu"]),
                                               ("b", 4, 0, 0, ["cpu"])])
        with self.assertRaises(ReservationConflict):
            self.budget.settle("alpha", "a", 0)
        with self.assertRaises(ReservationConflict):
            self.budget.settle("alpha", "a", 4)
        self.assertEqual(self.budget.claim_slot(0, {"cpu": 2}),
                         (("alpha", "a", "cpu"), ("alpha", "b", "cpu")))
        with self.assertRaises(BudgetExceeded):
            self.budget.settle("alpha", "a", 7)
        self.assertEqual(self.budget.balance("alpha"), Balance(10, 8, 0))
        self.budget.settle("alpha", "b", 0)
        self.assertEqual(self.budget.settle("alpha", "a", 7), Reservation(4, 7))
        self.assertEqual(self.budget.settle("alpha", "a", 7), Reservation(4, 7))
        with self.assertRaises(ReservationConflict):
            self.budget.settle("alpha", "a", 6)
        self.assertEqual(self.budget.balance("alpha"), Balance(10, 0, 7))
        self.assertEqual(self.budget.reserve_windowed("alpha", [("c", 3, 0, 1, ["cpu"])]),
                         (("c", Reservation(3)),))
        self.assertEqual(self.budget.claim_slot(1, {"cpu": 1}), (("alpha", "c", "cpu"),))

    def test_instances_share_calendar_and_claims(self):
        self.configure({"cpu": [1, 1]}, {"alpha": 5})
        other = Budget(self.path)
        with self.assertRaises(ReservationConflict):
            other.configure_calendar({"cpu": [2, 2]})
        other.configure_calendar({"cpu": [1, 1]})
        self.budget.reserve_windowed("alpha", [("a", 1, 0, 1, ["cpu"])])
        self.assertEqual(other.claim_slot(0, {"cpu": 1}), (("alpha", "a", "cpu"),))
        self.assertEqual(self.budget.claim_slot(0, {"cpu": 1}), (("alpha", "a", "cpu"),))
        with self.assertRaises(ReservationConflict):
            other.claim_slot(0, {"cpu": 0})

    def test_claim_may_skip_slots_and_returns_empty_plan(self):
        self.configure({"cpu": [1, 1, 1]}, {"alpha": 5})
        self.budget.reserve_windowed("alpha", [("a", 1, 2, 2, ["cpu"])])
        self.assertEqual(self.budget.claim_slot(1, {"cpu": 1}), ())
        with self.assertRaises(ReservationConflict):
            self.budget.claim_slot(0, {"cpu": 1})
        self.assertEqual(self.budget.claim_slot(2, {"cpu": 1}), (("alpha", "a", "cpu"),))

    def test_unclaimed_windowed_jobs_are_capped(self):
        self.configure({"cpu": [32] * 200}, {"alpha": 10**6})
        self.budget.reserve_windowed(
            "alpha", [("j%d" % i, 1, 0, 199, ["cpu"]) for i in range(5000)])
        with self.assertRaises(WindowUnavailable):
            self.budget.reserve_windowed("alpha", [("one-more", 1, 0, 199, ["cpu"])])
        self.assertEqual(self.budget.balance("alpha"), Balance(10**6, 5000, 0))

    def test_random_instances_against_brute_force(self):
        rng = random.Random(20261129)
        for trial in range(120):
            pool_names = ["cpu", "gpu", "tpu"][:rng.randint(1, 3)]
            num_slots = rng.randint(2, 5)
            calendar = {p: [rng.randint(0, 2) for _ in range(num_slots)] for p in pool_names}
            budget = Budget(self.path.parent / f"trial{trial}.sqlite")
            budget.configure_calendar(calendar)
            tenants = ["alpha", "beta"][:rng.randint(1, 2)]
            for tenant in tenants:
                budget.register(tenant, 10**6)
            unclaimed = []
            for tenant in tenants:
                batch = []
                for k in range(rng.randint(1, 4)):
                    earliest = rng.randint(0, num_slots - 1)
                    latest = rng.randint(earliest, num_slots - 1)
                    pools = sorted(rng.sample(pool_names, rng.randint(1, len(pool_names))))
                    batch.append((f"{tenant}-j{k}", 1, earliest, latest, pools))
                entries = [(tenant, job, e, l, ps) for job, _est, e, l, ps in batch]
                if _brute_match(unclaimed + entries, _brute_cells(calendar, 0)):
                    budget.reserve_windowed(tenant, batch)
                    unclaimed += entries
                else:
                    with self.assertRaises(WindowUnavailable, msg=f"{trial}: {batch}"):
                        budget.reserve_windowed(tenant, batch)
            for slot in range(num_slots):
                live = {p: rng.randint(0, calendar[p][slot]) for p in pool_names}
                expected = _brute_best_claim(unclaimed, calendar, slot, live)
                if expected is None:
                    with self.assertRaises(WindowUnavailable, msg=f"{trial}: slot {slot}"):
                        budget.claim_slot(slot, live)
                    continue
                self.assertEqual(budget.claim_slot(slot, live), expected,
                                 f"{trial}: slot {slot}")
                claimed = {(tenant, job) for tenant, job, _pool in expected}
                unclaimed = [entry for entry in unclaimed
                             if (entry[0], entry[1]) not in claimed]

    @unittest.skipIf(resource is None, "resource module unavailable")
    def test_large_calendar_within_address_space_limit(self):
        script = Path(__file__).with_name("perf_windowed.py")

        def limit_address_space():
            resource.setrlimit(resource.RLIMIT_AS, (192 * 1024 * 1024, resource.RLIM_INFINITY))

        proc = subprocess.run([sys.executable, "-I", str(script)],
                              capture_output=True, text=True,
                              preexec_fn=limit_address_space, timeout=600)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        result = ast.literal_eval(proc.stdout.strip().splitlines()[-1])
        self.assertEqual(result, (
            ("tenant", "a", "gpu"), ("tenant", "c", "cpu"),
            ("tenant", "j0000", "p3"), ("tenant", "j0001", "p4"),
            ("tenant", "j0002", "p5"), ("tenant", "j0003", "p6"),
            ("tenant", "j0004", "p7"), ("tenant", "j0005", "p8"),
        ))


def _brute_cells(calendar, first_slot):
    cells = []
    for pool, caps in calendar.items():
        for slot in range(first_slot, len(caps)):
            cells.extend((pool, slot) for _ in range(caps[slot]))
    return cells


def _brute_match(jobs, cells):
    """True when every job can take a distinct compatible unit cell."""
    options = []
    for _tenant, _job, earliest, latest, pools in jobs:
        options.append([c for c, (pool, slot) in enumerate(cells)
                        if pool in pools and earliest <= slot <= latest])
    matched = {}

    def assign(i, seen):
        for c in options[i]:
            if c in seen:
                continue
            seen.add(c)
            if c not in matched or assign(matched[c], seen):
                matched[c] = i
                return True
        return False

    return all(assign(i, set()) for i in range(len(jobs)))


def _brute_best_claim(jobs, calendar, slot, live):
    """Exhaustively find the best claim plan, or None when every plan strands a job."""
    best = None

    def visit(i, claimed, rest, seats):
        nonlocal best
        if best is not None and len(claimed) + (len(jobs) - i) < len(best):
            return
        if i == len(jobs):
            if not _brute_match(rest, _brute_cells(calendar, slot + 1)):
                return
            plan = tuple(sorted(claimed))
            if best is None or len(plan) > len(best) or (len(plan) == len(best) and plan < best):
                best = plan
            return
        tenant, job, earliest, latest, pools = jobs[i]
        visit(i + 1, claimed, rest + [jobs[i]], seats)
        if earliest <= slot <= latest:
            for pool in pools:
                if seats.get(pool, 0) > 0:
                    seats[pool] -= 1
                    visit(i + 1, claimed + [(tenant, job, pool)], rest, seats)
                    seats[pool] += 1

    visit(0, [], [], dict(live))
    return best


if __name__ == "__main__":
    unittest.main()
