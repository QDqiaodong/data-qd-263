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
scan refused: available=2
scan admitted: used=4 held=5 available=1
```
