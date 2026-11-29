"""Scale check for metering.py on a billion-tick executor.

The six ownership segments of the acceptance scenario are moved to the middle
of a 10**9-tick line.  Twelve thousand mutually overlapping readings, each
about 9*10**8 ticks long, are combined with a few boundary readings that pin
the two tenant totals without ever stating the total of alpha's four ticks
directly.  The same probe options as the small scenario then complete every
job.  Run under a 128 MiB address-space limit; standard library only.
"""

import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from metering import collect_metered, meter_usage
DURATION = 10**9
OFFSET = (DURATION - 6) // 2
CAP = 4
N_LONG = 12000


def build():
    ownership = [
        (OFFSET + 0, OFFSET + 1, "alpha", "a"),
        (OFFSET + 2, OFFSET + 3, "alpha", "a"),
        (OFFSET + 1, OFFSET + 2, "alpha", "b"),
        (OFFSET + 3, OFFSET + 4, "alpha", "c"),
        (OFFSET + 4, OFFSET + 5, "beta", "d"),
        (OFFSET + 5, OFFSET + 6, "beta", "e"),
    ]
    readings = [(OFFSET + 1, OFFSET + 2, 1),          # b = 1
                (OFFSET + 4, OFFSET + 6, 5)]          # beta = 5
    # Twelve thousand nested, heavily overlapping long readings.  Every one
    # spans the whole owned block and the idle ticks outside it; the long
    # gaps carry zero usage and the block totals 13 units.
    span = 9 * 10**8
    half = span // 2
    block_left = OFFSET
    block_right = OFFSET + 6
    for k in range(N_LONG):
        start = block_left - half + k
        end = start + span
        assert start >= 0 and end <= DURATION
        assert start < block_left and end > block_right
        readings.append((start, end, 13))
    # Two short readings pin the idle ticks on each side to zero, so the long
    # readings force the block total while never naming alpha's four ticks.
    readings.append((0, OFFSET, 0))
    readings.append((OFFSET + 6, DURATION, 0))
    probes = [
        ("c-only", OFFSET + 3, OFFSET + 4, 2),
        ("bridge", OFFSET + 3, OFFSET + 5, 2),
        ("d-only", OFFSET + 4, OFFSET + 5, 5),
    ]
    device = {"c-only": 2, "bridge": 5, "d-only": 3}
    return ownership, readings, probes, device


def main():
    ownership, readings, probes, device = build()
    start = time.monotonic()
    jobs, tenants = meter_usage(DURATION, CAP, ownership, readings)
    elapsed = time.monotonic() - start
    tenant_totals = dict(tenants)
    job_totals = {(t, j): u for t, j, u in jobs}
    print(f"meter_usage on {DURATION} ticks, {len(readings)} readings "
          f"in {elapsed:.2f}s", file=sys.stderr)
    assert tenant_totals == {"alpha": 8, "beta": 5}, tenant_totals
    assert job_totals[("alpha", "b")] == 1
    # Alpha's own four-tick total is never given directly; individual jobs
    # other than b stay open until the probes run.
    assert job_totals[("alpha", "a")] is None

    calls = []

    def read_probe(probe_id, start, end):
        calls.append(probe_id)
        return device[probe_id]

    start = time.monotonic()
    ids, jobs, tenants = collect_metered(DURATION, CAP, ownership, readings,
                                         probes, 4, read_probe)
    elapsed = time.monotonic() - start
    print(f"collect_metered planned and ran {len(ids)} probes "
          f"in {elapsed:.2f}s", file=sys.stderr)
    assert calls == ["bridge", "c-only"], calls
    final_jobs = {(t, j): u for t, j, u in jobs}
    assert final_jobs == {("alpha", "a"): 5, ("alpha", "b"): 1,
                          ("alpha", "c"): 2, ("beta", "d"): 3,
                          ("beta", "e"): 2}, final_jobs
    assert dict(tenants) == {"alpha": 8, "beta": 5}
    print(repr((dict(tenants), final_jobs, ids)))


if __name__ == "__main__":
    main()
