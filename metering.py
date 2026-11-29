"""Hardware-counter metering for a shared build executor.

Counters export readings over half-open tick intervals.  Readings may overlap
job handovers and each other, and some intervals are only available on
request.  This module turns those readings into per-job and per-tenant usage:

* ``meter_usage`` decides which totals are already forced by the readings at
  hand and leaves the rest as ``None``.
* ``collect_metered`` plans the cheapest set of on-demand device probes that
  guarantees every total, stays inside a read budget, and settles the jobs.

The per-tick usage is an integer in ``[0, max_per_tick]``.  Prefix sums turn
every fact into a linear constraint:

* a reading over ``[a, b)`` equal to ``units`` is the exact equality
  ``P_b - P_a = units``;
* a physical tick is ``0 <= P_i+1 - P_i <= cap``, a pair of one-sided
  difference constraints.

A weighted union-find records all equalities.  The physical chain turns the
component graph into a tree, so two tree sweeps decide feasibility and yield
a concrete assignment in linear time.  A total is forced exactly when its
coefficients cancel inside every equivalence class of tight constraints.
Probe planning adds selectable equality edges to that graph and searches at
most 2**20 subsets with branch-and-bound and full rollback.
"""

from bisect import bisect_left
from collections import deque


class MeterConflict(Exception):
    """No physical per-tick usage can satisfy the supplied readings."""


class ProbeUnavailable(Exception):
    """No probe group, at any cost, guarantees every metered total."""


class ProbeBudgetExceeded(Exception):
    """The cheapest guaranteeing probe group costs more than the budget."""

    def __init__(self, minimum_cost):
        super().__init__(f"minimum probe cost {minimum_cost} exceeds budget")
        self.minimum_cost = minimum_cost


# ---------------------------------------------------------------------------
# Validation
# ---------------------------------------------------------------------------

def _is_int(value):
    return type(value) is int


def _as_tuple_list(values, arity, label, limit=None):
    if isinstance(values, str) or not hasattr(values, "__iter__"):
        raise ValueError(f"{label} must be an iterable of tuples")
    items = list(values)
    if limit is not None and not 0 <= len(items) <= limit:
        raise ValueError(f"{label} must contain at most {limit} entries")
    for item in items:
        if type(item) is not tuple or len(item) != arity:
            raise ValueError(f"each {label} entry must be a {arity}-tuple")
    return items


def _check_bounds(start, end, duration, label):
    if not (_is_int(start) and _is_int(end) and 0 <= start < end <= duration):
        raise ValueError(f"{label} bounds must satisfy 0 <= start < end <= duration")


def _check_name(value, label):
    if not isinstance(value, str) or not value:
        raise ValueError(f"{label} must be a nonempty string")


def _validate_base(duration, max_per_tick, ownership):
    if not _is_int(duration) or not 1 <= duration <= 10**9:
        raise ValueError("duration must be an integer in [1, 10**9]")
    if not _is_int(max_per_tick) or not 1 <= max_per_tick <= 10**6:
        raise ValueError("max_per_tick must be an integer in [1, 10**6]")
    raw = _as_tuple_list(ownership, 4, "ownership", limit=12000)
    if not raw:
        raise ValueError("ownership must contain at least one segment")
    segments = []
    jobs = set()
    tenants = set()
    for start, end, tenant, job in raw:
        _check_bounds(start, end, duration, "ownership")
        _check_name(tenant, "tenant")
        _check_name(job, "job")
        segments.append((start, end, tenant, job))
        jobs.add((tenant, job))
        tenants.add(tenant)
    if len(jobs) > 2000:
        raise ValueError("at most 2000 distinct jobs may be metered at once")
    if len(tenants) > 256:
        raise ValueError("at most 256 distinct tenants may be metered at once")
    segments.sort()
    previous_end = 0
    for start, end, _tenant, _job in segments:
        if start < previous_end:
            raise ValueError("ownership segments must not overlap on a tick")
        previous_end = end
    return segments, jobs, tenants


def _validate_readings(readings, duration, limit):
    raw = _as_tuple_list(readings, 3, "readings", limit=limit)
    parsed = []
    for start, end, units in raw:
        _check_bounds(start, end, duration, "reading")
        if not _is_int(units) or units < 0:
            raise ValueError("reading units must be a non-negative integer")
        parsed.append((start, end, units))
    return parsed


def _validate_probes(probes, duration):
    raw = _as_tuple_list(probes, 4, "probes", limit=20)
    parsed = []
    seen = set()
    for probe_id, start, end, cost in raw:
        _check_name(probe_id, "probe_id")
        if probe_id in seen:
            raise ValueError("probe_id values must be unique")
        seen.add(probe_id)
        _check_bounds(start, end, duration, "probe")
        if not _is_int(cost) or not 1 <= cost <= 10**6:
            raise ValueError("probe cost must be an integer in [1, 10**6]")
        parsed.append((probe_id, start, end, cost))
    return parsed


# ---------------------------------------------------------------------------
# Model construction
# ---------------------------------------------------------------------------

def _build_atoms(duration, segments, readings, probes=()):
    """Compress the tick line into atoms split at every relevant endpoint."""
    endpoints = {0, duration}
    for start, end, *_ in segments:
        endpoints.add(start)
        endpoints.add(end)
    for start, end, *_ in readings:
        endpoints.add(start)
        endpoints.add(end)
    for _probe_id, start, end, _cost in probes:
        endpoints.add(start)
        endpoints.add(end)
    return sorted(endpoints)


def _interval_range(coords, start, end):
    return bisect_left(coords, start), bisect_left(coords, end)


def _object_entries(segments, coords):
    """Sparse prefix-sum coefficients for each job and tenant.

    A segment over atoms [a, b) contributes -1 at prefix node a and +1 at
    prefix node b; the usage is that linear functional on prefix sums.
    Zero balances are kept as explicit keys so later component merges always
    find a matching entry.
    """
    job_entries = {}
    tenant_entries = {}
    for start, end, tenant, job in segments:
        a, b = _interval_range(coords, start, end)
        for store, key in ((job_entries, (tenant, job)),
                           (tenant_entries, tenant)):
            table = store.setdefault(key, {})
            table[a] = table.get(a, 0) - 1
            table[b] = table.get(b, 0) + 1
    return job_entries, tenant_entries


def _build_edges(coords, max_per_tick, equation_readings):
    """Difference constraints on prefix sums P_0 .. P_n.

    Edge (u, v, w) means P_v <= P_u + w.  Returns the adjacency list and the
    (a, b, units) equality ranges in atom-index form.
    """
    n = len(coords) - 1
    adjacency = [[] for _ in range(n + 1)]
    for i in range(n):
        upper = max_per_tick * (coords[i + 1] - coords[i])
        adjacency[i].append((i + 1, upper))
        adjacency[i + 1].append((i, 0))
    ranges = []
    for start, end, units in equation_readings:
        a, b = _interval_range(coords, start, end)
        width = coords[b] - coords[a]
        if units > max_per_tick * width:
            raise MeterConflict("reading exceeds the physical maximum of its interval")
        adjacency[a].append((b, units))
        adjacency[b].append((a, -units))
        ranges.append((a, b, units))
    return adjacency, ranges


# ---------------------------------------------------------------------------
# Equality union-find and feasibility
# ---------------------------------------------------------------------------

class _WeightedDSU:
    """Union-find with offsets: after find, P_x = P_root + offset."""

    __slots__ = ("parent", "offset")

    def __init__(self, size):
        self.parent = list(range(size))
        self.offset = [0] * size

    def find(self, x):
        root = x
        total = 0
        while self.parent[root] != root:
            total += self.offset[root]
            root = self.parent[root]
        cursor = x
        accumulated = 0
        while self.parent[cursor] != cursor:
            nxt = self.parent[cursor]
            step = self.offset[cursor]
            self.parent[cursor] = root
            self.offset[cursor] = total - accumulated
            accumulated += step
            cursor = nxt
        return root, total

    def relate(self, a, b, units):
        """Assert P_b - P_a = units; raise MeterConflict if inconsistent."""
        ra, da = self.find(a)
        rb, db = self.find(b)
        if ra == rb:
            if db - da != units:
                raise MeterConflict("readings are mutually inconsistent")
            return
        # P_rb - P_ra = units + da - db ; attach rb under ra.
        self.parent[rb] = ra
        self.offset[rb] = units + da - db


def _tarjan_scc(head, to, nxt, n_nodes):
    """Iterative Tarjan SCC over a forward-star graph."""
    index = [0] * n_nodes
    low = [0] * n_nodes
    comp = [-1] * n_nodes
    stacked = [False] * n_nodes
    stack = []
    counter = 1
    n_comp = 0
    for start in range(n_nodes):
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
                        comp[w] = n_comp
                        if w == x:
                            break
                    n_comp += 1
                if call and low[x] < low[call[-1][0]]:
                    low[call[-1][0]] = low[x]
    return comp


def _solve_constraints(adjacency, ranges):
    """Return (feasible prefix distances, tight-edge SCC labels).

    Equality readings are merged with a weighted union-find, recording every
    prefix node as P_node = P_root + offset.  Each physical-chain atom that
    joins two different equality components contributes a pair of directed
    inequalities on their representatives.  The resulting component graph is
    a tree rooted at the component containing P_0; SPFA over that tree gives
    the shortest-path upper bounds in linear time and detects any infeasible
    (negative) cycle.  A concrete feasible assignment is reconstructed from
    the representatives and offsets, and tight-edge SCCs identify the prefix
    variables forced equal across every feasible solution.
    """
    n_nodes = len(adjacency)
    dsu = _WeightedDSU(n_nodes)
    for a, b, units in ranges:
        dsu.relate(a, b, units)

    root_of = [0] * n_nodes
    offset = [0] * n_nodes
    for node in range(n_nodes):
        root, delta = dsu.find(node)
        root_of[node] = root
        offset[node] = delta
    roots = sorted(set(root_of))
    root_index = {root: i for i, root in enumerate(roots)}
    n_comp = len(roots)

    # Physical chain weights per atom.  The lower-bound edge P_i <= P_i+1
    # always has weight 0 (monotonic prefix sums); the upper-bound edge is
    # the per-atom capacity.  Reading edges are appended after the chain
    # edges, so identify the upper edge by its target i+1.
    up_weight = [0] * (n_nodes - 1)
    for i in range(n_nodes - 1):
        for v, w in adjacency[i]:
            if v == i + 1:
                up_weight[i] = w
                break

    # Equality components whose nodes are joined by physical chain atoms must
    # respect the bounds on those atoms; the fixed offsets make this exact.
    for i in range(n_nodes - 1):
        cu = root_index[root_of[i]]
        cv = root_index[root_of[i + 1]]
        if cu == cv:
            gap = offset[i + 1] - offset[i]
            if gap > up_weight[i] or gap < 0:
                raise MeterConflict("readings are mutually inconsistent")

    # The component graph: one undirected adjacency per physical-chain
    # transition.  Reading components can span many chain atoms, so this graph
    # is a tree rooted at the component containing P_0.  Bounds are stored in
    # their true directed form R_cv <= R_cu + w.
    directed = {}   # (cu, cv) -> tightest w with R_cv <= R_cu + w
    for i in range(n_nodes - 1):
        cu = root_index[root_of[i]]
        cv = root_index[root_of[i + 1]]
        if cu == cv:
            continue
        up_bound = up_weight[i] + offset[i] - offset[i + 1]   # R_cv <= R_cu
        down_bound = offset[i + 1] - offset[i]                # R_cu <= R_cv
        if (cu, cv) not in directed or up_bound < directed[(cu, cv)]:
            directed[(cu, cv)] = up_bound
        if (cv, cu) not in directed or down_bound < directed[(cv, cu)]:
            directed[(cv, cu)] = down_bound

    tree = [[] for _ in range(n_comp)]
    for (cu, cv), w in directed.items():
        tree[cu].append((cv, w))

    pin_local = root_index[root_of[0]]
    pin_value = -offset[0]  # makes P_0 = R_pin + offset[0] = 0

    # Confirm the component graph is one connected tree and build a traversal
    # order from the pin component.
    parent = [-1] * n_comp
    parent[pin_local] = pin_local
    order = [pin_local]
    for node in order:
        for child, _w in tree[node]:
            if parent[child] != -1:
                continue
            parent[child] = node
            order.append(child)
    if len(order) != n_comp:
        raise MeterConflict("readings are mutually inconsistent")

    # Shortest-path upper bounds from the pinned representative over the
    # difference constraints R_v <= R_u + w.  The component graph is a tree,
    # so SPFA relaxes every edge only a bounded number of times and stays
    # linear; a node updated more than n_comp times implies a negative cycle
    # and hence an infeasible system.
    upper = [None] * n_comp
    relax_count = [0] * n_comp
    upper[pin_local] = pin_value
    queue = deque([pin_local])
    in_queue = {pin_local}
    while queue:
        u = queue.popleft()
        in_queue.discard(u)
        base = upper[u]
        for v, w in tree[u]:
            candidate = base + w
            if upper[v] is None or candidate < upper[v]:
                upper[v] = candidate
                relax_count[v] += 1
                if relax_count[v] > n_comp:
                    raise MeterConflict("readings are mutually inconsistent")
                if v not in in_queue:
                    in_queue.add(v)
                    queue.append(v)
        upper[pin_local] = pin_value

    # The pin is fixed: any constraint that would move it is infeasible.
    if upper[pin_local] != pin_value:
        raise MeterConflict("readings are mutually inconsistent")
    for (u, v), w in directed.items():
        if upper[u] is None or upper[v] > upper[u] + w:
            raise MeterConflict("readings are mutually inconsistent")

    representative = upper
    dist = [representative[root_index[root_of[node]]] + offset[node]
            for node in range(n_nodes)]

    tight_head = [-1] * n_nodes
    tight_to = []
    tight_nxt = []
    for u in range(n_nodes):
        du = dist[u]
        for v, w in adjacency[u]:
            if du + w == dist[v]:
                tight_to.append(v)
                tight_nxt.append(tight_head[u])
                tight_head[u] = len(tight_to) - 1
    tight_comp = _tarjan_scc(tight_head, tight_to, tight_nxt, n_nodes)
    return dist, tight_comp


def _forced_totals(entries, roots, pin_root, dist):
    """Evaluate each sparse functional, or None when it is not forced."""
    result = {}
    for key, table in entries.items():
        balances = {}
        for node, delta in table.items():
            root = roots[node]
            balances[root] = balances.get(root, 0) + delta
        forced = all(balance == 0 for root, balance in balances.items()
                     if root != pin_root)
        if forced:
            total = 0
            for node, delta in table.items():
                total += delta * dist[node]
            result[key] = total
        else:
            result[key] = None
    return result


def _solve(coords, max_per_tick, readings):
    adjacency, ranges = _build_edges(coords, max_per_tick, readings)
    dist, comp = _solve_constraints(adjacency, ranges)
    return dist, comp, comp[0]


# ---------------------------------------------------------------------------
# Public entry: meter_usage
# ---------------------------------------------------------------------------

def meter_usage(duration, max_per_tick, ownership, readings):
    """Return ((tenant, job, units|None)...), (tenant, units|None)...)."""
    segments, jobs, tenants = _validate_base(duration, max_per_tick, ownership)
    parsed_readings = _validate_readings(readings, duration, 20020)
    coords = _build_atoms(duration, segments, parsed_readings)
    job_entries, tenant_entries = _object_entries(segments, coords)
    dist, comp, pin = _solve(coords, max_per_tick, parsed_readings)
    job_totals = _forced_totals(job_entries, comp, pin, dist)
    tenant_totals = _forced_totals(tenant_entries, comp, pin, dist)
    jobs_out = tuple((tenant, job, job_totals[(tenant, job)])
                     for tenant, job in sorted(jobs))
    tenants_out = tuple((tenant, tenant_totals[tenant])
                        for tenant in sorted(tenants))
    return jobs_out, tenants_out


# ---------------------------------------------------------------------------
# Probe planning on the continuous equality graph
# ---------------------------------------------------------------------------

class _RollbackDSU:
    """Union-find with explicit rollback; the pin root always survives."""

    __slots__ = ("parent", "size", "log", "pin_root")

    def __init__(self, size, pin_root):
        self.parent = list(range(size))
        self.size = [1] * size
        self.log = []
        self.pin_root = pin_root

    def find(self, x):
        while self.parent[x] != x:
            x = self.parent[x]
        return x

    def union(self, keep, child):
        if self.find(keep) == self.find(child):
            self.log.append(None)
            return
        self.log.append((child, keep, self.size[keep]))
        self.parent[child] = keep
        self.size[keep] += self.size[child]

    def rollback(self):
        entry = self.log.pop()
        if entry is None:
            return
        child, keep, old_size = entry
        self.parent[child] = child
        self.size[keep] = old_size


def _plan_probes(coords, node_comp, probes, job_entries, tenant_entries):
    """Cheapest probe subset whose equalities pin every object total.

    ``node_comp`` labels tight-edge SCCs under the existing readings (forced
    equal prefix nodes, physical bounds included).  A probe adds a two-way
    equality and hence merges two components; an object total is pinned once
    its coefficient balances vanish inside every merged component other than
    the P_0 one.  Contracting the existing SCCs is exact: the lineality space
    of the constraint polytope consists exactly of directions constant on
    those SCCs, and probe equalities can only merge them further.
    """
    relevant_set = {node_comp[0]}
    for _probe_id, start, end, _cost in probes:
        a, b = _interval_range(coords, start, end)
        relevant_set.add(node_comp[a])
        relevant_set.add(node_comp[b])
    for table in job_entries.values():
        for node in table:
            relevant_set.add(node_comp[node])
    for table in tenant_entries.values():
        for node in table:
            relevant_set.add(node_comp[node])
    relevant = {label: i for i, label in enumerate(sorted(relevant_set))}

    probe_edges = []
    for probe_id, start, end, cost in probes:
        a, b = _interval_range(coords, start, end)
        probe_edges.append((probe_id, cost,
                            relevant[node_comp[a]],
                            relevant[node_comp[b]]))
    pin_local = relevant[node_comp[0]]

    object_tables = []
    for table in list(job_entries.values()) + list(tenant_entries.values()):
        local_table = {}
        for node, delta in table.items():
            root = relevant[node_comp[node]]
            local_table[root] = local_table.get(root, 0) + delta
        object_tables.append(local_table)

    dsu = _RollbackDSU(len(relevant), pin_local)
    # obal[o] keeps one key per touched root, zero values included, so merges
    # and rollbacks always find the entries they move.
    obal = [dict(table) for table in object_tables]
    touch_count = [dict() for _ in range(len(relevant))]
    bad = [0] * len(obal)
    for o, table in enumerate(obal):
        for root, balance in table.items():
            touch_count[root][o] = 1
            if root != pin_local and balance != 0:
                bad[o] += 1

    pin = pin_local
    merge_log = []

    def merge(x, y):
        rx, ry = dsu.find(x), dsu.find(y)
        if rx == ry:
            merge_log.append(None)
            return
        if ry == pin:
            rx, ry = ry, rx
        moved = []
        for o, count in touch_count[ry].items():
            balance_small = obal[o].get(ry, 0)
            balance_keep = obal[o].get(rx, 0)
            if ry != pin and balance_small != 0:
                bad[o] -= 1
            if rx != pin and balance_keep != 0:
                bad[o] -= 1
            combined = balance_small + balance_keep
            if rx != pin and combined != 0:
                bad[o] += 1
            obal[o][rx] = combined
            if ry in obal[o]:
                obal[o][ry] = 0
            touch_count[rx][o] = touch_count[rx].get(o, 0) + count
            moved.append((o, count, balance_small, balance_keep))
        touch_count[ry].clear()
        dsu.union(rx, ry)
        merge_log.append((ry, rx, moved))

    def undo():
        entry = merge_log.pop()
        if entry is None:
            return
        child, keep, moved = entry
        dsu.rollback()
        for o, count, balance_small, balance_keep in moved:
            combined = balance_small + balance_keep
            if keep != pin and combined != 0:
                bad[o] -= 1
            if keep != pin and balance_keep != 0:
                bad[o] += 1
            if child != pin and balance_small != 0:
                bad[o] += 1
            obal[o][child] = balance_small
            if balance_keep:
                obal[o][keep] = balance_keep
            elif keep in obal[o]:
                obal[o][keep] = 0
            touch_count[keep][o] -= count
            if touch_count[keep][o] == 0:
                del touch_count[keep][o]
            touch_count[child][o] = count

    def all_forced():
        return not any(bad)

    best = None

    def consider(cost, chosen):
        nonlocal best
        if not all_forced():
            return
        key = (cost, len(chosen), tuple(sorted(chosen)))
        if best is None or key < best:
            best = key

    ordered = sorted(probe_edges, key=lambda edge: (edge[1], edge[0]))

    # If even every probe together leaves an object free, no group can win.
    for _probe_id, _cost, x, y in probe_edges:
        merge(x, y)
    if not all_forced():
        return None
    for _ in probe_edges:
        undo()

    def search(index, cost, chosen):
        consider(cost, chosen)
        # Every probe has positive cost: superseries of a state at the
        # incumbent cost are strictly more expensive and never better.
        if best is not None and cost >= best[0]:
            return
        if index == len(ordered):
            return
        _probe_id, edge_cost, x, y = ordered[index]
        merge(x, y)
        search(index + 1, cost + edge_cost, chosen + [_probe_id])
        undo()
        search(index + 1, cost, chosen)

    search(0, 0, [])
    return None if best is None else best[2]


# ---------------------------------------------------------------------------
# Public entry: collect_metered
# ---------------------------------------------------------------------------

def collect_metered(duration, max_per_tick, ownership, readings, probes,
                    read_budget, read_probe):
    """Plan and execute the cheapest completing probe group."""
    segments, jobs, tenants = _validate_base(duration, max_per_tick, ownership)
    parsed_readings = _validate_readings(readings, duration, 20000)
    parsed_probes = _validate_probes(probes, duration)
    if not _is_int(read_budget) or not 0 <= read_budget <= 2 * 10**7:
        raise ValueError("read_budget must be an integer in [0, 2*10**7]")
    if not callable(read_probe):
        raise ValueError("read_probe must be callable")

    coords = _build_atoms(duration, segments, parsed_readings, parsed_probes)
    job_entries, tenant_entries = _object_entries(segments, coords)

    # Validate existing readings and plan the whole query group before any
    # device access.
    dist, comp, pin = _solve(coords, max_per_tick, parsed_readings)
    chosen = _plan_probes(coords, comp, parsed_probes, job_entries,
                          tenant_entries)
    if chosen is None:
        raise ProbeUnavailable("no probe group guarantees every metered total")
    probe_by_id = {probe_id: (start, end, cost)
                   for probe_id, start, end, cost in parsed_probes}
    minimum_cost = sum(probe_by_id[probe_id][2] for probe_id in chosen)
    if minimum_cost > read_budget:
        raise ProbeBudgetExceeded(minimum_cost)

    # Device phase: sorted ids, each callback at most once.  Any failure stops
    # the sequence and no partial usage is returned.
    combined = list(parsed_readings)
    called = []
    for probe_id in chosen:
        start, end, _cost = probe_by_id[probe_id]
        units = read_probe(probe_id, start, end)
        if not _is_int(units) or units < 0:
            raise ValueError("probe callback must return a non-negative integer")
        combined.append((start, end, units))
        called.append(probe_id)
        adjacency, ranges = _build_edges(coords, max_per_tick, combined)
        _solve_constraints(adjacency, ranges)

    dist, comp, pin = _solve(coords, max_per_tick, combined)
    job_totals = _forced_totals(job_entries, comp, pin, dist)
    tenant_totals = _forced_totals(tenant_entries, comp, pin, dist)
    jobs_out = tuple((tenant, job, job_totals[(tenant, job)])
                     for tenant, job in sorted(jobs))
    tenants_out = tuple((tenant, tenant_totals[tenant])
                        for tenant in sorted(tenants))
    return tuple(called), jobs_out, tenants_out
