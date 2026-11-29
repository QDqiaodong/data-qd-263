"""Scale check: 8 pools x 2048 slots, one 5000-job batch, one 8-seat claim.

Builds the ledger in a temporary directory, admits 5000 windowed jobs in a
single reserve_windowed call, then claims the 8 seats of slot 0.  Prints the
resulting claim plan as the last stdout line.  Used by the test suite under
a 192 MiB address-space limit; runnable directly as well.
"""

import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pathlib import Path
from tempfile import TemporaryDirectory

from budget import Budget

POOLS = ["cpu", "gpu", "p3", "p4", "p5", "p6", "p7", "p8"]


def build(budget):
    calendar = {"cpu": [1, 1, 1] + [1] * 2045, "gpu": [1, 0, 0] + [1] * 2045}
    for pool in POOLS[2:]:
        calendar[pool] = [1] * 2048
    budget.configure_calendar(calendar)
    budget.register("tenant", 10**9)
    jobs = [("a", 1, 0, 2, ["cpu", "gpu"]),
            ("b", 1, 0, 2, ["cpu", "gpu"]),
            ("c", 1, 0, 1, ["cpu"]),
            ("d", 1, 0, 1, ["cpu"])]
    jobs += [("j%04d" % i, 1, 0, 2047, list(POOLS)) for i in range(4996)]
    budget.reserve_windowed("tenant", jobs)


def main():
    with TemporaryDirectory() as directory:
        budget = Budget(Path(directory) / "perf.sqlite")
        start = time.monotonic()
        build(budget)
        result = budget.claim_slot(0, {pool: 1 for pool in POOLS})
        elapsed = time.monotonic() - start
        print(f"admitted 5000 jobs and claimed {len(result)} seats in {elapsed:.2f}s",
              file=sys.stderr)
        print(repr(result))


if __name__ == "__main__":
    main()
