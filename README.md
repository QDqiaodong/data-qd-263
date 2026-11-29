# Compute-unit budget ledger

A job dispatcher reserves estimated compute units before admitting a job. When the metering client reports actual units, settlement replaces the estimate and immediately changes the capacity available to later jobs. Both clients can reopen the same SQLite ledger. The admission read and reservation write run in one write transaction.

`Budget.register(tenant, allowance)` sets a fixed allowance. `reserve(tenant, job, estimate)` holds units and `settle(tenant, job, actual)` posts measured usage. `balance(tenant)` exposes the reserved, used and available units. Repeating the same operation returns the existing reservation, while changing an accepted estimate or settlement raises `ReservationConflict`. An over-budget settlement raises `BudgetExceeded` and keeps the hold active. Settling zero releases the hold. All quantities are integer units. Each tenant has one lifetime budget and job IDs are scoped to a tenant.

Python 3.9+ with SQLite through the standard library. The demo uses synthetic jobs and a temporary database.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -m unittest -v
.venv/bin/python demo.py
```

```text
settling unclaimed a refused: windowed job has not been claimed yet
slot 0 without cpu seats: no claim plan keeps every unclaimed job seatable
slot 0: (('alpha', 'a', 'gpu'), ('beta', 'c', 'cpu'))
slot 1: (('beta', 'd', 'cpu'),)
slot 2: (('alpha', 'b', 'cpu'),)
scan refused: available=0
scan admitted: used=1 held=7 available=0
```

## Windowed reservations and launch slots

Jobs that must start within a guaranteed time window reserve units *and* a launch opportunity. The executor pools are shared by all tenants of the ledger, while units are still accounted per tenant. A job occupies exactly one seat in the slot where it starts; plain jobs keep using the immediate `reserve` flow.

`configure_calendar({pool: [slot_capacity, ...]})` sets the shared calendar once per ledger: 1–8 pools with non-empty names, 1–2048 slots, 0–32 seats per cell, all pools of equal length. Re-reporting the same calendar is a no-op; reporting a different one raises `ReservationConflict`. Ledgers without a calendar keep using the plain flow.

`reserve_windowed(tenant, jobs)` admits a batch of 1–5000 `(job, estimate, earliest, latest, pools)` tuples. It first checks the tenant can afford all new estimates (`BudgetExceeded`), then checks that every unclaimed windowed job in the ledger — old and new — can still be placed into a legal open `(pool, slot)` cell, otherwise the whole batch raises `WindowUnavailable` and leaves balances, reservations and calendar progress untouched. Repeating a batch with identical conditions returns the current `Reservation` of each job (even after claiming, settlement, or a passed window); changing any condition, or reusing the identity with plain `reserve`, raises `ReservationConflict`.

`claim_slot(slot, live_capacity)` closes all slots up to `slot` and hands out its real seats (`live_capacity` reports each pool's available seats for that slot). It claims as many jobs as possible while keeping every other unclaimed job placeable later, breaking ties towards the lexicographically smallest sorted `(tenant, job, pool)` sequence. If every candidate plan would strand a reservation, it raises `WindowUnavailable` and closes, claims and charges nothing — report the true capacity or a later slot and call again. Retrying a succeeded call with the same slot and capacity returns the stored result; a different capacity or an earlier slot raises `ReservationConflict`. Claiming never settles units, and settling an unclaimed windowed job raises `ReservationConflict`, even with zero usage.

```python
from budget import Budget, ReservationConflict, WindowUnavailable

budget = Budget("compute.sqlite")
budget.configure_calendar({"cpu": [1, 1]})
budget.register("alpha", 10)
budget.reserve_windowed("alpha", [("build", 4, 0, 1, ["cpu"]),
                                  ("scan", 2, 0, 0, ["cpu"])])

try:
    claimed = budget.claim_slot(0, {"cpu": 0})  # launcher reports no seats
except WindowUnavailable:
    # Nothing was closed, claimed or charged: report the real capacity
    # (or move to a later slot) and call again.
    claimed = budget.claim_slot(0, {"cpu": 1})
assert claimed == (("alpha", "scan", "cpu"),)

# Repeating the same call returns the stored result. Going back to an
# earlier slot, or re-reporting this slot with a different capacity,
# raises ReservationConflict.
assert budget.claim_slot(0, {"cpu": 1}) == claimed

budget.settle("alpha", "scan", 2)               # claimed jobs settle as usual
claimed = budget.claim_slot(1, {"cpu": 1})      # (("alpha", "build", "cpu"),)
```

`perf_windowed.py` stress-checks the scale limits: 8 pools × 2048 slots, one 5000-job batch and an 8-seat claim, runnable under a 192 MiB address-space limit (`ulimit -v`) with only the standard library.

## Hardware-counter metering

`metering.py` reconciles overlapping hardware-counter readings into per-job and per-tenant usage on a shared executor. Counter intervals are half-open tick ranges and may cross job handovers; ticks without an owner still consume units that no tenant is billed for. Every tick uses an integer amount in `[0, max_per_tick]`.

`meter_usage(duration, max_per_tick, ownership, readings)` returns `(jobs, tenants)`. Each entry carries the forced integer total, or `None` when the readings at hand leave more than one feasible value. A reading that no physical usage can satisfy (including two contradictory readings of the same range) raises `MeterConflict`.

`collect_metered(...)` plans the cheapest set of on-demand device probes that guarantees every total, then calls the supplied `read_probe(probe_id, start, end)` callback once per chosen id in sorted id order. Planning and budget checks happen before any device access: `ProbeUnavailable` means no probe group can complete the job, and `ProbeBudgetExceeded` (with its `minimum_cost`) means the cheapest completing group costs more than `read_budget`. A probe result that contradicts the accumulated readings raises `MeterConflict` and stops further callbacks.

```python
from metering import (MeterConflict, ProbeBudgetExceeded,
                      ProbeUnavailable, collect_metered, meter_usage)

# Six ticks, at most 4 units each; one job spans two non-adjacent segments.
ownership = [
    (0, 1, "alpha", "a"), (2, 3, "alpha", "a"),
    (1, 2, "alpha", "b"), (3, 4, "alpha", "c"),
    (4, 5, "beta", "d"), (5, 6, "beta", "e"),
]
readings = [(0, 4, 8), (1, 2, 1), (4, 6, 5)]

jobs, tenants = meter_usage(6, 4, ownership, readings)
# tenants == (("alpha", 8), ("beta", 5)); b is forced to 1 while a, c, d, e
# stay None until more readings arrive.

# On-demand intervals the device can return, each with a request cost.
probes = [
    ("c-only", 3, 4, 2),
    ("bridge", 3, 5, 2),
    ("d-only", 4, 5, 5),
]

def read_probe(probe_id, start, end):
    """Local stand-in for the device call: return the interval's true units."""
    device = {"c-only": 2, "bridge": 5, "d-only": 3}
    return device[probe_id]

try:
    probe_ids, jobs, tenants = collect_metered(
        6, 4, ownership, readings, probes, read_budget=4,
        read_probe=read_probe)
except ProbeUnavailable:
    # No combination of the offered probes can pin every job and tenant.
    raise
except ProbeBudgetExceeded as exc:
    # No device call happened yet; fund at least exc.minimum_cost and retry.
    print(f"need {exc.minimum_cost} more units of read budget")
except MeterConflict:
    # A returned reading contradicted an earlier one; no partial totals are
    # returned and no further callback runs after the conflicting probe.
    raise
else:
    # probe_ids == ("bridge", "c-only"); every job and tenant is now settled.
    assert {(t, j): u for t, j, u in jobs} == {
        ("alpha", "a"): 5, ("alpha", "b"): 1, ("alpha", "c"): 2,
        ("beta", "d"): 3, ("beta", "e"): 2,
    }
```

`perf_metering.py` moves the same scenario to the middle of a 10**9-tick line, combines 12000 long overlapping readings with a few boundary readings, and runs both public entries in one process under a 128 MiB address-space limit using only the standard library.

## Checkpoint recovery and storage-drain approval

`recovery.py` plans executor recovery chains over a cache catalog of failure domains, immutable blobs and checkpoints. A checkpoint recipe is either a full recipe (`base_id is None`) or an incremental recipe applied on top of an earlier checkpoint of the same job. A recovery chain starts at one full recipe and follows increments, one stage per recipe; every stage reads all of its blobs and bytes accumulate across stages (the same blob read twice counts twice).

`recovery_recipe(domains, blobs, checkpoints, requirement, offline)` treats the `offline` domain ids as unavailable and returns the best readable chain for `requirement = (tenant, job, min_generation, max_steps, max_bytes)`. It chooses the highest reachable generation, then the fewest bytes, then the fewest stages, then the lexicographically smallest `(checkpoint_id, variant_id)` sequence. The result is `(generation, bytes_to_read, steps)`; every step is `(checkpoint_id, variant_id, sources)` with `sources` sorted by blob id and each object served from its smallest online domain. It returns `None` when no chain fits.

`approve_drain(...)` proves the planned drain is survivable before the maintenance driver runs. With every drain domain treated as unavailable, it first checks the drain alone, then each remaining domain failing one at a time in id order. Every running job must keep a chain reaching its `min_generation` inside its own step and byte limits in every state. On the first failure it returns `(False, (extra_failed_domain, tenant, job))` — `None` for the drain-only state, otherwise the extra domain — naming the lexicographically first job that loses every acceptable chain, and never calls the driver. Only when every state passes does it call `take_offline` once with the sorted drain tuple and return `(True, None)`. A refusal tells maintenance exactly which job needs another replica (and on which failing domain) before retrying.

```python
from recovery import approve_drain, recovery_recipe

domains = ("blue", "green", "warm")
blobs = [
    ("a0", 2, ("green", "warm")),     # generation 0 full
    ("f1", 6, ("green", "warm")),     # generation 1 standalone full
    ("f2", 1, ("blue",)),             # generation 2 full, blue only
    ("tail", 1, ("green",)),          # generation 2 increment over gen 1
]
checkpoints = [
    ("c0", "alpha", "compile", 0, [("v0", None, ("a0",))]),
    ("c1", "alpha", "compile", 1, [("full1", None, ("f1",))]),
    ("c2", "alpha", "compile", 2, [
        ("full2", None, ("f2",)),
        ("tail2", "c1", ("tail",))]),
]
requirement = ("alpha", "compile", 2, 2, 7)

# blue is already offline: the blue-only full is unreadable, so the executor
# restarts at the gen-1 full and applies the tail increment: 6 + 1 = 7 bytes.
generation, bytes_to_read, steps = recovery_recipe(
    domains, blobs, checkpoints, requirement, offline=("blue",))
assert generation == 2 and bytes_to_read == 7
assert steps == (
    ("c1", "full1", (("f1", "green"),)),
    ("c2", "tail2", (("tail", "green"),)),
)

requirements = [requirement]
driver_calls = []

def take_offline(planned_domains):
    driver_calls.append(planned_domains)

# The tail's only surviving replica sits on green: draining blue and then
# losing green would strand the job, so the drain is refused and the driver
# is never invoked.
ok, detail = approve_drain(domains, blobs, checkpoints, requirements,
                          ("blue",), take_offline)
assert ok is False
assert detail == ("green", "alpha", "compile")
assert driver_calls == []

# Add one more tail replica on warm; now either extra failure is survivable.
blobs = [row if row[0] != "tail" else ("tail", 1, ("green", "warm"))
         for row in blobs]
ok, detail = approve_drain(domains, blobs, checkpoints, requirements,
                          ("blue",), take_offline)
assert (ok, detail) == (True, None)
assert driver_calls == [("blue",)]
```

`perf_recovery.py` builds a 2048-domain, 24000-checkpoint, 2000-job synthetic catalog (with a second catalog that adds the missing replica), runs both drain judgements back to back, and spot-checks the delivered read lists after representative extra failures. It runs under a 192 MiB address-space limit with the two timed judgements completing inside 24 seconds, standard library only.

