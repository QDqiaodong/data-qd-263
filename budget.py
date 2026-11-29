"""Transactional compute-unit reservations and measured settlement.

Windowed jobs additionally reserve a launch opportunity: a shared calendar
of pool seats per slot is configured once per ledger, batches of jobs
reserve units plus a guaranteed seat somewhere inside their window, and the
launcher claims the seats of one slot at a time.
"""

import json
import sqlite3
from array import array
from bisect import bisect_left
from collections import deque
from collections.abc import Iterable, Mapping
from contextlib import closing, contextmanager
from dataclasses import dataclass
from typing import Optional


class BudgetExceeded(RuntimeError):
    pass


class ReservationConflict(RuntimeError):
    pass


class WindowUnavailable(RuntimeError):
    pass


@dataclass(frozen=True)
class Balance:
    limit: int
    reserved: int
    used: int

    @property
    def available(self):
        return self.limit - self.reserved - self.used


@dataclass(frozen=True)
class Reservation:
    estimate: int
    actual: Optional[int] = None


def _scc(node_count, arcs):
    """Iterative Tarjan: map each node to its strongly connected component."""
    head = [-1] * node_count
    to = []
    nxt = []
    for u, v in arcs:
        to.append(v)
        nxt.append(head[u])
        head[u] = len(to) - 1
    index = [0] * node_count
    low = [0] * node_count
    comp = [-1] * node_count
    stacked = [False] * node_count
    stack = []
    counter = 1
    ncomp = 0
    for start in range(node_count):
        if index[start]:
            continue
        call = [(start, head[start])]
        index[start] = low[start] = counter
        counter += 1
        stack.append(start)
        stacked[start] = True
        while call:
            x, edge = call[-1]
            if edge != -1:
                call[-1] = (x, nxt[edge])
                y = to[edge]
                if not index[y]:
                    index[y] = low[y] = counter
                    counter += 1
                    stack.append(y)
                    stacked[y] = True
                    call.append((y, head[y]))
                elif stacked[y] and index[y] < low[x]:
                    low[x] = index[y]
            else:
                call.pop()
                if low[x] == index[x]:
                    while True:
                        w = stack.pop()
                        stacked[w] = False
                        comp[w] = ncomp
                        if w == x:
                            break
                    ncomp += 1
                if call and low[x] < low[call[-1][0]]:
                    low[call[-1][0]] = low[x]
    return comp


class _Flow:
    """Dinic max-flow with per-edge integer costs and residual utilities."""

    __slots__ = ("n", "head", "nxt", "to", "cap", "cost", "level", "ptr")

    def __init__(self, n):
        self.n = n
        self.head = array("i", [-1]) * n
        self.nxt = array("i")
        self.to = array("i")
        self.cap = array("q")
        self.cost = array("b")
        self.level = []
        self.ptr = []

    def add_edge(self, u, v, cap, cost=0):
        self.to.append(v)
        self.cap.append(cap)
        self.cost.append(cost)
        self.nxt.append(self.head[u])
        self.head[u] = len(self.to) - 1
        self.to.append(u)
        self.cap.append(0)
        self.cost.append(-cost)
        self.nxt.append(self.head[v])
        self.head[v] = len(self.to) - 1
        return len(self.to) - 2

    def _bfs(self, source, sink):
        level = [-1] * self.n
        level[source] = 0
        queue = deque([source])
        to, cap, nxt = self.to, self.cap, self.nxt
        while queue:
            x = queue.popleft()
            edge = self.head[x]
            while edge != -1:
                y = to[edge]
                if cap[edge] and level[y] < 0:
                    level[y] = level[x] + 1
                    queue.append(y)
                edge = nxt[edge]
        self.level = level
        return level[sink] >= 0

    def _dfs(self, x, sink, flow):
        if x == sink:
            return flow
        while self.ptr[x] != -1:
            edge = self.ptr[x]
            y = self.to[edge]
            if self.cap[edge] and self.level[y] == self.level[x] + 1:
                pushed = self._dfs(y, sink, flow if flow < self.cap[edge] else self.cap[edge])
                if pushed:
                    self.cap[edge] -= pushed
                    self.cap[edge ^ 1] += pushed
                    return pushed
            self.ptr[x] = self.nxt[edge]
        return 0

    def max_flow(self, source, sink, limit):
        flow = 0
        while flow < limit and self._bfs(source, sink):
            self.ptr = list(self.head)
            while flow < limit:
                pushed = self._dfs(source, sink, limit - flow)
                if not pushed:
                    break
                flow += pushed
        return flow

    def potentials(self):
        """Shortest residual distances from a super-source (SPFA)."""
        dist = [0] * self.n
        in_queue = [True] * self.n
        queue = deque(range(self.n))
        to, cap, cost, nxt = self.to, self.cap, self.cost, self.nxt
        while queue:
            x = queue.popleft()
            in_queue[x] = False
            base = dist[x]
            edge = self.head[x]
            while edge != -1:
                if cap[edge]:
                    y = to[edge]
                    d = base + cost[edge]
                    if d < dist[y]:
                        dist[y] = d
                        if not in_queue[y]:
                            in_queue[y] = True
                            queue.append(y)
                edge = nxt[edge]
        return dist


def _zero_sccs(flow, dist, frozen):
    """Strongly connected components of the zero-reduced-cost residual graph."""
    to, cap, cost = flow.to, flow.cap, flow.cost
    arcs = []
    for edge in range(len(to)):
        if edge in frozen or not cap[edge]:
            continue
        if cost[edge] + dist[to[edge ^ 1]] - dist[to[edge]] == 0:
            arcs.append((to[edge ^ 1], to[edge]))
    return _scc(flow.n, arcs)


def _placement(jobs, calendar, future_start, seat_slot=None, live=None):
    """Build the flow network placing every job into one legal (pool, slot).

    jobs holds (tenant, job, earliest, latest, pools) tuples with sorted pool
    names.  Slots before future_start are closed.  When seat_slot is given,
    a job whose window covers it may also take one of that slot's live seats;
    those edges carry cost -1 so seat usage can be optimized afterwards.
    Cells are compressed into per-pool elementary intervals (atoms) plus a
    segment tree, which is exact for interval bipartite graphs.
    """
    pools = sorted(calendar)
    num_slots = len(calendar[pools[0]])
    prefix = {}
    for pool in pools:
        caps = calendar[pool]
        acc = [0] * (num_slots + 1)
        for slot in range(num_slots):
            acc[slot + 1] = acc[slot] + caps[slot]
        prefix[pool] = acc
    windows = []
    for _tenant, _job, earliest, latest, _pools in jobs:
        lo = earliest if earliest > future_start else future_start
        windows.append((lo, latest) if lo <= latest else None)
    ends = {pool: set() for pool in pools}
    for i, (_tenant, _job, _e, _l, job_pools) in enumerate(jobs):
        if windows[i] is None:
            continue
        lo, hi = windows[i]
        for pool in job_pools:
            ends[pool].add(lo)
            ends[pool].add(hi + 1)
    points = {pool: sorted(ends[pool]) for pool in pools}
    total = len(jobs)
    node = 2 + total
    seat_node = {}
    if seat_slot is not None:
        for pool in pools:
            seat_node[pool] = node
            node += 1
    trees = {}
    for pool in pools:
        atoms = len(points[pool]) - 1
        if atoms > 0:
            size = 1 << (atoms - 1).bit_length()
            trees[pool] = (node, size)
            node += 2 * size
    flow = _Flow(node)
    job_nodes = [2 + i for i in range(total)]
    for i in range(total):
        flow.add_edge(0, job_nodes[i], 1)
    seat_edges = {}
    seat_sink = {}
    if seat_slot is not None:
        for pool in pools:
            seat_sink[pool] = flow.add_edge(seat_node[pool], 1, live[pool])
        for i, (_tenant, _job, earliest, latest, job_pools) in enumerate(jobs):
            if earliest <= seat_slot <= latest:
                for pool in job_pools:
                    seat_edges[(i, pool)] = flow.add_edge(job_nodes[i], seat_node[pool], 1, -1)
    for pool in pools:
        if pool not in trees:
            continue
        base, size = trees[pool]
        for inner in range(1, size):
            flow.add_edge(base + inner, base + 2 * inner, total)
            flow.add_edge(base + inner, base + 2 * inner + 1, total)
        pts = points[pool]
        acc = prefix[pool]
        for atom in range(len(pts) - 1):
            seats = acc[pts[atom + 1]] - acc[pts[atom]]
            if seats:
                flow.add_edge(base + size + atom, 1, seats)
        for i, (_tenant, _job, _e, _l, job_pools) in enumerate(jobs):
            if windows[i] is None or pool not in job_pools:
                continue
            lo, hi = windows[i]
            left = bisect_left(pts, lo) + size
            right = bisect_left(pts, hi + 1) + size
            while left < right:
                if left & 1:
                    flow.add_edge(job_nodes[i], base + left, 1)
                    left += 1
                if right & 1:
                    right -= 1
                    flow.add_edge(job_nodes[i], base + right, 1)
                left //= 2
                right //= 2
    return flow, job_nodes, seat_node, seat_edges, seat_sink


def _unflow(flow, x, sink):
    """Remove one unit of flow along the unit path from x to the sink."""
    cap, to, nxt, head = flow.cap, flow.to, flow.nxt, flow.head
    while x != sink:
        edge = head[x]
        while edge & 1 or not cap[edge ^ 1]:
            edge = nxt[edge]
        cap[edge ^ 1] -= 1
        cap[edge] += 1
        x = to[edge]


def _maximize_seats(flow, jobs, job_nodes, seat_node, seat_edges, seat_sink):
    """Move jobs onto slot seats until the seat matching is maximum."""
    cap = flow.cap
    total = len(jobs)
    pool_of_seat = {node: pool for pool, node in seat_node.items()}
    while True:
        seat_of = [None] * total
        users = {pool: [] for pool in seat_node}
        for (i, pool), edge in seat_edges.items():
            if cap[edge] == 0:
                seat_of[i] = pool
                users[pool].append(i)
        prev = {}
        queue = deque()
        for i in range(total):
            if seat_of[i] is None:
                prev[job_nodes[i]] = (None, None)
                queue.append(job_nodes[i])
        found = None
        while queue and found is None:
            x = queue.popleft()
            if x < 2 + total:
                i = x - 2
                for pool in jobs[i][4]:
                    edge = seat_edges.get((i, pool))
                    if edge is None or not cap[edge]:
                        continue
                    node = seat_node[pool]
                    if node in prev:
                        continue
                    prev[node] = (x, edge)
                    if cap[seat_sink[pool]]:
                        found = node
                        break
                    queue.append(node)
            else:
                pool = pool_of_seat[x]
                for i in users[pool]:
                    node = job_nodes[i]
                    if node not in prev:
                        prev[node] = (x, seat_edges[(i, pool)] ^ 1)
                        queue.append(node)
        if found is None:
            return
        x = found
        path = []
        while prev[x][0] is not None:
            path.append(prev[x][1])
            x = prev[x][0]
        _unflow(flow, x, 1)
        for edge in path:
            cap[edge] -= 1
            cap[edge ^ 1] += 1
        edge = seat_sink[pool_of_seat[found]]
        cap[edge] -= 1
        cap[edge ^ 1] += 1


def _augment_cycle(flow, dist, start, target, closing, frozen):
    """Push one unit around the zero-cost cycle: closing edge + residual path."""
    to, cap, cost = flow.to, flow.cap, flow.cost
    prev = {start: (None, None)}
    queue = deque([start])
    while queue:
        x = queue.popleft()
        if x == target:
            break
        edge = flow.head[x]
        while edge != -1:
            y = to[edge]
            if (edge not in frozen and cap[edge] and y not in prev
                    and cost[edge] + dist[to[edge ^ 1]] - dist[y] == 0):
                prev[y] = (x, edge)
                queue.append(y)
            edge = flow.nxt[edge]
    x = target
    while True:
        px, pe = prev[x]
        if px is None:
            break
        cap[pe] -= 1
        cap[pe ^ 1] += 1
        x = px
    cap[closing] -= 1
    cap[closing ^ 1] += 1


def _claim_plan(jobs, calendar, slot, live):
    """Pick the jobs claiming the live seats of one slot.

    Returns the lexicographically smallest sorted (tenant, job, pool) plan
    among the plans claiming the most seats while keeping every other
    unclaimed job placeable in later slots, or None when no claim plan can
    keep every job seatable.
    """
    flow, job_nodes, seat_node, seat_edges, seat_sink = _placement(
        jobs, calendar, slot + 1, seat_slot=slot, live=live)
    total = len(jobs)
    if flow.max_flow(0, 1, total) < total:
        return None
    cap = flow.cap
    _maximize_seats(flow, jobs, job_nodes, seat_node, seat_edges, seat_sink)
    dist = flow.potentials()
    candidates = []
    for i, (tenant, job, earliest, latest, job_pools) in enumerate(jobs):
        if earliest <= slot <= latest:
            for pool in job_pools:
                if live[pool]:
                    candidates.append((tenant, job, pool, i))
    candidates.sort()
    wanted = sum(1 for edge in seat_edges.values() if cap[edge] == 0)
    frozen = set()
    comp = _zero_sccs(flow, dist, frozen)
    committed = [None] * total
    per_pool = {pool: 0 for pool in live}
    plan = []
    for tenant, job, pool, i in candidates:
        if len(plan) == wanted:
            break
        if committed[i] is not None or per_pool[pool] == live[pool]:
            continue
        edge = seat_edges[(i, pool)]
        if cap[edge] == 0:
            forcible = True
        else:
            forcible = (
                flow.cost[edge] + dist[flow.to[edge ^ 1]] - dist[flow.to[edge]] == 0
                and comp[job_nodes[i]] == comp[seat_node[pool]])
        if not forcible:
            continue
        committed[i] = pool
        per_pool[pool] += 1
        plan.append((tenant, job, pool))
        if cap[edge]:
            _augment_cycle(flow, dist, seat_node[pool], job_nodes[i], edge, frozen)
        frozen.add(edge ^ 1)
        comp = _zero_sccs(flow, dist, frozen)
    return plan


class Budget:
    def __init__(self, path):
        self._path = path
        with self._transaction(write=True) as db:
            db.execute("""CREATE TABLE IF NOT EXISTS accounts (
                tenant TEXT PRIMARY KEY, allowance INTEGER NOT NULL)""")
            db.execute("""CREATE TABLE IF NOT EXISTS reservations (
                tenant TEXT NOT NULL REFERENCES accounts(tenant), job TEXT NOT NULL,
                estimate INTEGER NOT NULL, actual INTEGER, PRIMARY KEY (tenant, job))""")
            db.execute("""CREATE TABLE IF NOT EXISTS meta (
                key TEXT PRIMARY KEY, value TEXT NOT NULL)""")
            columns = {row[1] for row in db.execute("PRAGMA table_info(reservations)")}
            for name, ddl in (
                ("kind", "INTEGER NOT NULL DEFAULT 0"),
                ("earliest", "INTEGER"),
                ("latest", "INTEGER"),
                ("pools", "TEXT"),
                ("claimed_slot", "INTEGER"),
                ("claimed_pool", "TEXT"),
            ):
                if name not in columns:
                    db.execute(f"ALTER TABLE reservations ADD COLUMN {name} {ddl}")

    @contextmanager
    def _transaction(self, *, write=False):
        with closing(sqlite3.connect(self._path)) as db, db:
            db.execute("PRAGMA foreign_keys=ON")
            db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            yield db

    @staticmethod
    def _units(value, minimum):
        if type(value) is not int or not minimum <= value <= 2**63 - 1:
            raise ValueError(f"units must be a signed 64-bit integer >= {minimum}")

    @staticmethod
    def _name(key):
        if not isinstance(key, str) or not key:
            raise ValueError("tenant and job IDs must be nonempty strings")

    @staticmethod
    def _meta_get(db, key):
        row = db.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
        return json.loads(row[0]) if row is not None else None

    @staticmethod
    def _meta_set(db, key, value):
        db.execute("INSERT OR REPLACE INTO meta VALUES (?, ?)", (key, json.dumps(value)))

    def register(self, tenant, allowance):
        self._name(tenant)
        self._units(allowance, 0)
        with self._transaction(write=True) as db:
            db.execute("INSERT OR IGNORE INTO accounts VALUES (?, ?)", (tenant, allowance))
            if self._balance(db, tenant).limit != allowance:
                raise ReservationConflict("tenant already has a different allowance")

    @staticmethod
    def _balance(db, tenant):
        account = db.execute("SELECT allowance FROM accounts WHERE tenant = ?", (tenant,)).fetchone()
        if account is None:
            raise KeyError(tenant)
        reserved, used = db.execute("""SELECT
            COALESCE(SUM(CASE WHEN actual IS NULL THEN estimate END), 0),
            COALESCE(SUM(actual), 0) FROM reservations WHERE tenant = ?""", (tenant,)).fetchone()
        return Balance(account[0], reserved, used)

    def balance(self, tenant):
        self._name(tenant)
        with self._transaction() as db:
            return self._balance(db, tenant)

    def reserve(self, tenant, job, estimate):
        self._name(tenant)
        self._name(job)
        self._units(estimate, 1)
        with self._transaction(write=True) as db:
            row = db.execute("SELECT estimate, actual, kind FROM reservations WHERE tenant = ? AND job = ?",
                             (tenant, job)).fetchone()
            if row is not None:
                if row[2] != 0:
                    raise ReservationConflict("job already holds a windowed reservation")
                if row[0] != estimate:
                    raise ReservationConflict("job already has a different estimate")
                return Reservation(row[0], row[1])
            if estimate > self._balance(db, tenant).available:
                raise BudgetExceeded("insufficient uncommitted units")
            db.execute("INSERT INTO reservations (tenant, job, estimate, actual) VALUES (?, ?, ?, NULL)",
                       (tenant, job, estimate))
            return Reservation(estimate)

    def settle(self, tenant, job, actual):
        self._name(tenant)
        self._name(job)
        self._units(actual, 0)
        with self._transaction(write=True) as db:
            row = db.execute("""SELECT estimate, actual, kind, claimed_slot FROM reservations
                WHERE tenant = ? AND job = ?""", (tenant, job)).fetchone()
            if row is None:
                raise KeyError((tenant, job))
            estimate, settled, kind, claimed_slot = row
            if settled is not None:
                if settled != actual:
                    raise ReservationConflict("job was already settled with different usage")
                return Reservation(estimate, settled)
            if kind != 0 and claimed_slot is None:
                raise ReservationConflict("windowed job has not been claimed yet")
            if actual > estimate + self._balance(db, tenant).available:
                raise BudgetExceeded("actual usage exceeds the available budget")
            db.execute("UPDATE reservations SET actual = ? WHERE tenant = ? AND job = ?", (actual, tenant, job))
            return Reservation(estimate, actual)

    def configure_calendar(self, capacity):
        if not isinstance(capacity, Mapping) or not 1 <= len(capacity) <= 8:
            raise ValueError("calendar must name between 1 and 8 pools")
        parsed = {}
        lengths = set()
        for pool, caps in capacity.items():
            self._name(pool)
            if isinstance(caps, str) or not isinstance(caps, Iterable):
                raise ValueError("slot capacities must be a sequence of integers")
            caps = list(caps)
            if not 1 <= len(caps) <= 2048:
                raise ValueError("calendars must have between 1 and 2048 slots")
            for seats in caps:
                if type(seats) is not int or not 0 <= seats <= 32:
                    raise ValueError("slot capacity must be an integer between 0 and 32")
            parsed[pool] = caps
            lengths.add(len(caps))
        if len(lengths) != 1:
            raise ValueError("all pools must have the same number of slots")
        with self._transaction(write=True) as db:
            existing = self._meta_get(db, "calendar")
            if existing is None:
                self._meta_set(db, "calendar", parsed)
            elif existing != parsed:
                raise ReservationConflict("a different calendar is already configured")

    def reserve_windowed(self, tenant, jobs):
        self._name(tenant)
        try:
            items = [tuple(item) for item in jobs]
        except TypeError:
            raise ValueError("jobs must be an iterable of (job, estimate, earliest, latest, pools)") from None
        if not 1 <= len(items) <= 5000:
            raise ValueError("a batch must contain between 1 and 5000 jobs")
        with self._transaction(write=True) as db:
            calendar = self._meta_get(db, "calendar")
            if calendar is None:
                raise ReservationConflict("no calendar configured for this ledger")
            num_slots = len(next(iter(calendar.values())))
            parsed = []
            seen = set()
            for item in items:
                if len(item) != 5:
                    raise ValueError("each job must be (job, estimate, earliest, latest, pools)")
                job, estimate, earliest, latest, pools = item
                self._name(job)
                self._units(estimate, 1)
                if (type(earliest) is not int or type(latest) is not int
                        or not 0 <= earliest <= latest < num_slots):
                    raise ValueError("window bounds must be calendar slot indices with earliest <= latest")
                if isinstance(pools, str) or not isinstance(pools, Iterable):
                    raise ValueError("pools must be a collection of pool names")
                plist = list(pools)
                if not plist:
                    raise ValueError("pools must name at least one pool")
                for pool in plist:
                    self._name(pool)
                if len(set(plist)) != len(plist):
                    raise ValueError("pools must not contain duplicates")
                if not set(plist) <= set(calendar):
                    raise ValueError("pools must exist in the calendar")
                if job in seen:
                    raise ValueError("job IDs must be unique within a batch")
                seen.add(job)
                parsed.append((job, estimate, earliest, latest, tuple(sorted(plist))))
            balance = self._balance(db, tenant)
            new_jobs = []
            current = {}
            for job, estimate, earliest, latest, pools in parsed:
                row = db.execute("""SELECT estimate, actual, kind, earliest, latest, pools FROM reservations
                    WHERE tenant = ? AND job = ?""", (tenant, job)).fetchone()
                if row is None:
                    new_jobs.append((job, estimate, earliest, latest, pools))
                    current[job] = Reservation(estimate)
                    continue
                est, act, kind, w_early, w_late, w_pools = row
                if kind != 1:
                    raise ReservationConflict("job already reserved without a time window")
                if (est, w_early, w_late, tuple(sorted(json.loads(w_pools)))) != (estimate, earliest, latest, pools):
                    raise ReservationConflict("job already has a different windowed reservation")
                current[job] = Reservation(est, act)
            if new_jobs:
                if sum(item[1] for item in new_jobs) > balance.available:
                    raise BudgetExceeded("insufficient uncommitted units")
                rows = db.execute("""SELECT tenant, job, earliest, latest, pools FROM reservations
                    WHERE kind = 1 AND claimed_slot IS NULL""").fetchall()
                unclaimed = [(t, j, e, l, tuple(sorted(json.loads(p)))) for t, j, e, l, p in rows]
                unclaimed += [(tenant, job, earliest, latest, pools)
                              for job, _estimate, earliest, latest, pools in new_jobs]
                if len(unclaimed) > 5000:
                    raise WindowUnavailable("too many unclaimed windowed jobs")
                last = self._meta_get(db, "last_claim")
                future_start = last["slot"] + 1 if last is not None else 0
                flow, _, _, _, _ = _placement(unclaimed, calendar, future_start)
                if flow.max_flow(0, 1, len(unclaimed)) < len(unclaimed):
                    raise WindowUnavailable("windowed jobs cannot all be placed in open slots")
                for job, estimate, earliest, latest, pools in new_jobs:
                    db.execute("""INSERT INTO reservations
                        (tenant, job, estimate, actual, kind, earliest, latest, pools)
                        VALUES (?, ?, ?, NULL, 1, ?, ?, ?)""",
                               (tenant, job, estimate, earliest, latest, json.dumps(list(pools))))
            return tuple((job, current[job]) for job, *_ in sorted(parsed))

    def claim_slot(self, slot, live_capacity):
        with self._transaction(write=True) as db:
            calendar = self._meta_get(db, "calendar")
            if calendar is None:
                raise ReservationConflict("no calendar configured for this ledger")
            num_slots = len(next(iter(calendar.values())))
            if type(slot) is not int or not 0 <= slot < num_slots:
                raise ValueError("slot must be a calendar slot index")
            if not isinstance(live_capacity, Mapping) or set(live_capacity) != set(calendar):
                raise ValueError("live_capacity must report exactly the calendar pools")
            for pool, seats in live_capacity.items():
                if type(seats) is not int or not 0 <= seats <= calendar[pool][slot]:
                    raise ValueError("live_capacity values must be integers between 0 and the calendar capacity")
            live = {pool: live_capacity[pool] for pool in calendar}
            last = self._meta_get(db, "last_claim")
            if last is not None:
                if slot < last["slot"]:
                    raise ReservationConflict("slot is already closed")
                if slot == last["slot"]:
                    if live != last["live_capacity"]:
                        raise ReservationConflict("slot was already claimed with a different capacity")
                    return tuple(tuple(item) for item in last["result"])
            rows = db.execute("""SELECT tenant, job, earliest, latest, pools FROM reservations
                WHERE kind = 1 AND claimed_slot IS NULL""").fetchall()
            unclaimed = [(t, j, e, l, tuple(sorted(json.loads(p)))) for t, j, e, l, p in rows]
            plan = _claim_plan(unclaimed, calendar, slot, live)
            if plan is None:
                raise WindowUnavailable("no claim plan keeps every unclaimed job seatable")
            for tenant, job, pool in plan:
                db.execute("""UPDATE reservations SET claimed_slot = ?, claimed_pool = ?
                    WHERE tenant = ? AND job = ?""", (slot, pool, tenant, job))
            self._meta_set(db, "last_claim", {
                "slot": slot,
                "live_capacity": live,
                "result": [list(item) for item in plan],
            })
            return tuple(plan)
