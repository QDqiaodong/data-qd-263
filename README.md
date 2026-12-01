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

## Incremental builds over dynamic dependencies

`incremental_build.py` runs one target-initiated incremental build on the shared executor: it scans the dynamic inputs the current configuration selects and only then compiles the actions that really need it. `build_artifacts(tenant, job, sources, actions, targets, discover, compile_action, previous=None, *, parallelism=1)` resolves exactly the targets' actual dependency closure and returns `(receipts, snapshot)`.

`discover(action, revision, read)` is a pure scan: up to 16 `read(input_id)` calls return source content fingerprints or the current output fingerprint of another action (resolving that action first), and the scan returns 0–32 distinct compile input IDs. `compile_action(action, revision, inputs)` executes one action over the sorted resolved `(input_id, fingerprint)` pairs and returns the product fingerprint; at most `parallelism` (1–8) compile callbacks run at once. While an action's version is unchanged, its previous control reads are rechecked in their original order — all equal reuses the scan, and the first changed value triggers a fresh scan without chasing later recorded reads. A compile is reused when the version and the complete sorted input sequence match the record, so an upstream rebuild with an unchanged product fingerprint keeps every downstream action reused, while a renamed input forces a recompile even at the same fingerprint.

Receipts carry one `(action, fingerprint, controls, inputs)` row per resolved action, sorted by action ID. The opaque snapshot is handed back as `previous` on the next build of the same `(tenant, job)`; a failed build delivers none and never mutates the old one. A reference to an undeclared ID raises `BuildMissing` (`exc.input_id`); active scan reads and compile inputs forming a cycle raise `BuildCycle` (`exc.cycle`, first == last); dependency paths may pass through at most 64 actions.

```python
from incremental_build import BuildCycle, BuildMissing, build_artifacts

# "pick" scans the generated "select" action to choose its real input;
# "package" bundles whatever "pick" produced.
sources = {"config": "v1", "data": "d1"}
actions = {"select": "1", "pick": "1", "package": "1"}

def discover(action, revision, read):
    if action == "select":
        return ["config"]
    if action == "pick":
        # The selector's current output picks the real compile input.
        return ["data"] if read("select") == "sel:v1" else ["extra"]
    return ["pick"]

def compile_action(action, revision, inputs):
    if action == "select":
        return "sel:" + dict(inputs)["config"]
    return "out:" + action

snapshot = None
try:
    receipts, snapshot = build_artifacts(
        "tenant", "job", sources, actions, ["package"],
        discover, compile_action, previous=snapshot, parallelism=2)
except BuildMissing as exc:
    # An active branch referenced an undeclared ID: declare exc.input_id
    # in sources or actions and retry with the same previous snapshot.
    raise
except BuildCycle as exc:
    # exc.cycle lists the actions on the loop (first == last); change the
    # configuration so the scan stops selecting them and retry.
    raise

# Pass the delivered snapshot back as `previous` on the next build of the
# same (tenant, job): with nothing changed, every action is reused and no
# compile callback runs.
receipts, snapshot = build_artifacts(
    "tenant", "job", sources, actions, ["package"],
    discover, compile_action, previous=snapshot)
assert [row[0] for row in receipts] == ["package", "pick", "select"]
```

`perf_incremental_build.py` declares 12000 actions and builds 1800 package targets, then switches 3600 fragments from a retired shared input to freshly generated ones (600 of them scanning first-time-needed generated control actions) and rebuilds from the old snapshot with the retired control input deleted: every new input and fragment really compiles, all 1800 packages stay reused, and unused declared actions never run. Both builds share one process under a 160 MiB address-space limit, with the second build completing within 8600 scans and 16 seconds, standard library only.

## Content-addressed artifacts and atomic releases

`artifact_store.py` carries a build's products from the executor to the deployer. `build_artifacts` returns each target's product fingerprint (the SHA-256 of its full bytes); `ArtifactStore` stores those bytes once per distinct chunk and publishes a whole target set — its checksums and all of its content — as one commit per `(tenant, job)`. Same-machine builds and deploys open the same dedicated directory independently.

`ArtifactStore(directory, capacity)` fixes a byte capacity (1 B–128 MiB) on first creation; reopening with a different capacity raises `ArtifactConflict`. A directory holds at most 64 published jobs and 128 simultaneous open leases. `tenant`, `job` and target IDs are 1–128 character strings and publishing is isolated by `(tenant, job)`.

`publish(tenant, job, version, fingerprints, manifest, read_block)` makes a target set current. `version` is `1..2**31-1`; a higher version replaces the current one. Re-reporting the current version with identical fingerprints and manifest returns it without touching the source, while an older version or different content at the current version raises `ArtifactConflict`; a version that failed can be retried with fixed content. `fingerprints` is `{target: SHA-256}` from the build receipts and `manifest` is `{target: ((chunk_sha256, size), ...)}` (1–512 targets, ≤ 8192 chunk references and ≤ 96 MiB of distinct chunks). Chunk order gives byte order, chunks may repeat, and an empty artifact uses an empty sequence. Every chunk digest names one byte string and length in a directory; a stored length disagreement raises `ArtifactConflict`, disagreement inside one manifest raises `ValueError`, and malformed arguments raise `ValueError`.

At publish time any chunk a current version or open lease holds is reused; every other needed chunk is requested once via `read_block(digest, size)` in any order — even one whose only holder lease closed during the call. Each chunk's type, length and digest are checked, then each target's full SHA-256 is checked in listed order: a bad chunk raises `ArtifactMismatch` with `exc.digest` set and `exc.target is None`; a bad artifact raises the same type with `exc.target` set and `exc.digest is None`. Callback errors propagate unchanged, and no failure switches any target or invalidates a lease.

`open_current(tenant, job)` pins the whole current version and returns `(lease, version, fingerprints)`; `read(lease, target, offset, max_bytes)` reads up to 65536 bytes (`offset` in `[0, size]`, returning `b''` at the end) and `close(lease)` releases the lease. A lease keeps reading its original targets and bytes across a version switch and a reopen. Unknown targets, leases or positions raise `KeyError`; bad offsets or lengths raise `ValueError`.

Capacity is the distinct chunks needed by every current version plus every open lease, shared chunks counted once. A publish checks the set it would create — the proposed version in place of this job's version, other jobs and all leases counted — before reading any block, and again against the leases that really exist at commit time. An oversized switch raises `ArtifactCapacity` (`exc.required` is the would-be total) and reads nothing; a switch rejected during a pause, or any mismatch, leaves the old version and every open lease intact. Only one publish runs per directory; another gets `ArtifactBusy`.

Chunk bytes live in `chunks/` and bookkeeping in a SQLite database inside the directory. Every successful call has committed and survives an immediate exit, and a publish interrupted mid-callback leaves the old version readable and the leases valid; staged, unpublished bytes may use workspace but the directory reuses that space on completion, failure or reopen.

```python
import hashlib, tempfile
from incremental_build import build_artifacts
from artifact_store import (ArtifactCapacity, ArtifactMismatch, ArtifactStore)

def digest(data):
    return hashlib.sha256(data).hexdigest()

blocks = {}                         # chunk digest -> bytes

def chunks_of(data):
    """Split a product into (chunk digest, size) rows in byte order."""
    rows = []
    for start in range(0, len(data), 4):
        piece = data[start:start + 4]
        blocks[digest(piece)] = piece
        rows.append((digest(piece), len(piece)))
    return tuple(rows)

produced = {}                       # product digest -> full bytes

def compile_action(action, revision, inputs):
    data = ("%s:%s" % (action, ",".join("%s=%s" % pair for pair in inputs))).encode()
    produced[digest(data)] = data
    return digest(data)             # build fingerprint == full-artifact SHA-256

def discover(action, revision, read):
    return ["config"] if action == "select" else ["select"]

receipts, _ = build_artifacts(
    "alpha", "build", {"config": "v1"},
    {"select": "1", "package": "1", "symbols": "1"},
    ["package", "symbols"], discover, compile_action)
fingerprints = {action: fp for action, fp, _c, _i in receipts}

store = ArtifactStore(tempfile.mkdtemp(), 1024)
manifest = {action: chunks_of(produced[fp])
            for action, fp in fingerprints.items()}

def read_block(block_digest, size):
    return blocks[block_digest]

try:
    store.publish("alpha", "build", 1, fingerprints, manifest, read_block)
except ArtifactCapacity as exc:
    # Not enough room for this target set: free a lease or raise the
    # capacity and retry the same publish.
    raise SystemExit("need %d bytes" % exc.required)
except ArtifactMismatch as exc:
    # exc.target names a bad artifact; exc.digest names a bad chunk.
    raise SystemExit("corrupt product for %r" % (exc.target or exc.digest))

lease, version, live = store.open_current("alpha", "build")
offset, data = 0, b""
while True:
    piece = store.read(lease, "package", offset, 6)  # read in segments
    if not piece:
        break
    data += piece
    offset += len(piece)
assert digest(data) == live["package"]
store.close(lease)
```

`perf_artifact_store.py` publishes three 56 MiB artifacts that share a 16 MiB prefix, under a 64 MiB capacity and a 64 MiB address-space limit. It samples the directory at each publish's last missing block and after every return (≤ 104 MiB of regular files, counting an inode once), reads both later versions back in 64 KiB segments, and fails a wrong-fingerprint attempt without disturbing version 2 — all inside 30 seconds, standard library only.

## Masked log relay for the shared executor

`build_log.py` is a durable disk relay that a build executor (producer) and the forwarder open independently from one dedicated directory. Output is appended in chunks and the forwarder only ever receives a masked, acknowledged prefix; when the forwarder disconnects, unconfirmed bytes stay on disk within a capacity shared by every tenant.

`LogSpool(directory, capacity)` fixes a byte capacity (1 B–256 MiB) on first creation; reopening with a different capacity raises `SpoolConflict`. `open_stream(tenant, job, channel, patterns)` registers one channel (all three identifiers are 1–128 characters) carrying 0–16 distinct 1–64 byte masking literals and returns the `(tenant, job, channel)` stream id. Reporting the same rules again in any order is a retry; changing a channel's rules raises `SpoolConflict`, and a directory holds at most 512 channels.

`append(stream, offset, data, *, final=False)` writes up to 65536 raw bytes starting exactly at the current end (an empty `data` is allowed only together with `final=True`) and returns the new end offset. Repeating the most recent successful write with the same start, length, SHA-256 and `final` returns the same end even after it was acknowledged or the channel closed; any other mismatch raises `SpoolConflict`.

`pull(stream, max_bytes)` returns `(offset, data)` with the safe masked bytes after the confirmed position, filling up to `max_bytes` (1–65536) and returning `None` once nothing is readable. With `N` bytes written and longest literal length `L` (1 when there are no rules), only `max(0, N-L+1)` bytes are safe until `final`; afterwards all `N` are. Masked bytes may be pulled again after a reopen until they are acknowledged. `ack(stream, next_offset)` confirms a prefix that was already delivered and returns the current confirmed offset; an older or equal acknowledgement is a no-op, and confirming past the delivered end raises `SpoolConflict`.

Capacity is `sum(written - confirmed)` over all channels; only acknowledgement frees space, so delivered-but-unconfirmed, masked-but-unpulled and waiting-for-input bytes all count. A write that would exceed it raises `SpoolFull` and changes nothing, so the same write can be retried after space is freed; separate instances opening the same directory share one serialized view and never overshoot the remaining quota. Every successful call is committed before it returns, so it survives an immediate process exit, and a call that raises leaves no state behind.

```python
import tempfile
from build_log import LogSpool, SpoolFull

spool = LogSpool(tempfile.mkdtemp(), 12)
alpha = spool.open_stream("alpha", "build", "stdout",
                          [b"abcde", b"bcdef", b"efg"])
beta = spool.open_stream("beta", "build", "stderr", [])
gamma = spool.open_stream("gamma", "build", "stdout", [])

spool.append(alpha, 0, b"xab")
spool.append(alpha, 3, b"cdef")                 # "abcde" spans both writes
spool.append(beta, 0, b"hello", final=True)

# 7 bytes written, longest rule 5: only the first 3 are safe.  "abcde" is
# masked (the trailing "ef" of the first match is covered), so "abcdef" -> "x**".
assert spool.pull(alpha, 100) == (0, b"x**")

# Alpha's 3 delivered bytes and beta's 5 readable bytes fill 8 of 12; a 3-byte
# gamma write does not fit.
try:
    spool.append(gamma, 0, b"abc")
except SpoolFull:
    pass
spool.ack(alpha, 3)                             # confirming frees exactly 3 bytes
assert spool.append(gamma, 0, b"abc") == 3      # the same write now fits

spool.pull(beta, 100); spool.ack(beta, 5)       # drain beta
spool.append(alpha, 7, b"g!", final=True)       # close alpha
assert spool.pull(alpha, 100) == (3, b"*****!") # "abcde", "bcdef" over "abcdef"

# Pull in two pieces; a freshly reopened relay re-delivers the unconfirmed
# prefix, so confirming after a restart still works.
assert spool.pull(alpha, 3) == (3, b"***")
reopened = LogSpool(spool._directory, 12)
assert reopened.ack(alpha, 6) == 6
assert reopened.pull(alpha, 100) == (6, b"**!")
```

`perf_build_log.py` writes a full 128 MiB relay twice and drains it in 64 KiB blocks with masking literals straddling the block edges, checking every block against the expected masked output. Four samples of the dedicated directory's total regular-file bytes (database, WAL, SHM) stay under 176 MiB while the two rounds run in one process under a 96 MiB address-space limit, standard library only.

