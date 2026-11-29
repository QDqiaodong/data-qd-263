import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier

from budget import Balance, Budget, BudgetExceeded, Reservation, ReservationConflict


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
