from pathlib import Path
from tempfile import TemporaryDirectory

from budget import Budget, BudgetExceeded


def main():
    with TemporaryDirectory() as directory:
        path = Path(directory) / "usage.sqlite"
        budget = Budget(path)
        budget.register("build-pool", 10)
        budget.reserve("build-pool", "compile", 8)
        try:
            budget.reserve("build-pool", "scan", 5)
        except BudgetExceeded:
            print(f"scan refused: available={budget.balance('build-pool').available}")
        budget.settle("build-pool", "compile", 4)
        budget = Budget(path)
        budget.reserve("build-pool", "scan", 5)
        result = budget.balance("build-pool")
        print(f"scan admitted: used={result.used} held={result.reserved} available={result.available}")


if __name__ == "__main__":
    main()
