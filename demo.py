"""Demo: windowed reservations, slot claims, and settlement on one ledger."""

from pathlib import Path
from tempfile import TemporaryDirectory

from budget import Budget, BudgetExceeded, ReservationConflict, WindowUnavailable


def main():
    with TemporaryDirectory() as directory:
        path = Path(directory) / "usage.sqlite"
        budget = Budget(path)
        budget.configure_calendar({"cpu": [1, 1, 1], "gpu": [1, 0, 0]})
        budget.register("alpha", 8)
        budget.register("beta", 8)
        budget.reserve_windowed("alpha", [("a", 4, 0, 2, ["cpu", "gpu"]),
                                          ("b", 4, 0, 2, ["cpu", "gpu"])])
        budget.reserve_windowed("beta", [("c", 3, 0, 1, ["cpu"]),
                                         ("d", 3, 0, 1, ["cpu"])])

        try:
            budget.settle("alpha", "a", 0)
        except ReservationConflict as exc:
            print(f"settling unclaimed a refused: {exc}")

        try:
            budget.claim_slot(0, {"cpu": 0, "gpu": 1})
        except WindowUnavailable as exc:
            print(f"slot 0 without cpu seats: {exc}")

        # a takes the gpu seat even though it could use cpu: c and d can only
        # run on cpu, and both must start by slot 1.
        print("slot 0:", budget.claim_slot(0, {"cpu": 1, "gpu": 1}))
        print("slot 1:", budget.claim_slot(1, {"cpu": 1, "gpu": 0}))
        print("slot 2:", budget.claim_slot(2, {"cpu": 1, "gpu": 0}))

        try:
            budget.reserve("alpha", "scan", 3)
        except BudgetExceeded:
            print(f"scan refused: available={budget.balance('alpha').available}")
        budget.settle("alpha", "a", 1)
        budget.reserve("alpha", "scan", 3)
        result = budget.balance("alpha")
        print(f"scan admitted: used={result.used} held={result.reserved} available={result.available}")


if __name__ == "__main__":
    main()
