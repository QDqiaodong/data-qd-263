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
