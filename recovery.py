"""Checkpoint recovery chains and storage-failure drain approval.

A cache catalog is described by two lists over the same failure domains:

* ``blobs`` lists immutable, verified objects ``(blob_id, size, locations)``;
  any single online replica can serve the object.
* ``checkpoints`` lists ``(checkpoint_id, tenant, job, generation, variants)``
  rows where every variant is a recipe ``(variant_id, base_id, blob_ids)``.
  A recipe with ``base_id is None`` is a full recipe; an incremental recipe
  must be applied on top of its base checkpoint of the same job.

A recovery chain starts at a full recipe and follows incremental recipes, one
recipe per stage.  Every stage reads all of its blobs; bytes accumulate across
stages and the same blob read in several stages counts each time.  A recipe is
only usable when every blob it names still has an online replica.

* :func:`recovery_recipe` delivers the best readable chain for one executor
  requirement against a set of already offline domains.
* :func:`approve_drain` proves that every running job keeps a valid chain
  under the planned drain and under each possible additional single-domain
  failure before the maintenance driver is allowed to take domains offline.
"""

_MAX_DOMAINS = 2048
_MAX_BLOBS = 32000
_MAX_CHECKPOINTS = 24000
_MAX_RECIPES = 36000
_MAX_REFS = 72000
_MAX_JOBS = 2048
_MAX_VARIANTS = 3
_MAX_BLOB_REFS = 8
_MAX_LOCATIONS = 8
_MAX_STEPS = 8
_MAX_GENERATION = 2**31 - 1
_MAX_BLOB_SIZE = 2**40
_MAX_BYTES_BUDGET = 2**55


# ---------------------------------------------------------------------------
# Validation helpers
# ---------------------------------------------------------------------------

def _is_int(value):
    # Booleans are ints in Python; recovery inputs must not accept them.
    return type(value) is int


def _check_name(value, label):
    if not isinstance(value, str) or not value:
        raise ValueError(f"{label} must be a nonempty string")


def _check_iterable(value, label):
    if isinstance(value, str) or not hasattr(value, "__iter__"):
        raise ValueError(f"{label} must be an iterable")
    return list(value)


def _check_tuple_arity(item, arity, label):
    if type(item) is not tuple or len(item) != arity:
        raise ValueError(f"each {label} entry must be a {arity}-tuple")


def _check_domain_group(values, label, domain_index, *, min_count=1):
    raw = _check_iterable(values, label)
    if not min_count <= len(raw) <= _MAX_DOMAINS:
        raise ValueError(
            f"{label} must contain between {min_count} and {_MAX_DOMAINS} domains")
    seen = set()
    for domain_id in raw:
        _check_name(domain_id, "domain id")
        if domain_id in seen:
            raise ValueError(f"{label} contains duplicate domain {domain_id!r}")
        if domain_id not in domain_index:
            raise ValueError(f"{label} references unknown domain {domain_id!r}")
        seen.add(domain_id)
    return tuple(domain_index[d] for d in raw)


# ---------------------------------------------------------------------------
# Catalog parsing
# ---------------------------------------------------------------------------

class _Catalog:
    """Compact, index-based view of one cache catalog."""

    __slots__ = ("domain_names", "domain_index", "blob_names", "blob_index",
                 "blob_size", "blob_locs", "ckpt_names", "ckpt_index",
                 "ckpt_variants", "job_index", "job_gens", "job_recipes",
                 "job_members")

    def __init__(self):
        self.domain_names = ()
        self.domain_index = {}
        self.blob_names = ()
        self.blob_index = {}
        self.blob_size = []
        self.blob_locs = []
        self.ckpt_names = ()
        self.ckpt_index = {}
        self.ckpt_variants = []
        self.job_index = {}
        self.job_gens = []
        self.job_recipes = []
        # Per-job global checkpoint indices in generation order; recipe rows
        # in job_recipes use the corresponding local positions instead.
        self.job_members = []


def _parse_catalog(domains, blobs, checkpoints):
    catalog = _Catalog()

    # --- domains -----------------------------------------------------------
    raw_domains = _check_iterable(domains, "domains")
    if not 1 <= len(raw_domains) <= _MAX_DOMAINS:
        raise ValueError(f"domains must contain between 1 and {_MAX_DOMAINS} entries")
    domain_index = {}
    for domain_id in raw_domains:
        _check_name(domain_id, "domain id")
        if domain_id in domain_index:
            raise ValueError(f"duplicate domain id {domain_id!r}")
        domain_index[domain_id] = 0
    # Index order follows lexicographic id order so comparing indices matches
    # comparing the names required by the public contract.
    catalog.domain_names = tuple(sorted(domain_index))
    catalog.domain_index = {name: i for i, name in enumerate(catalog.domain_names)}

    # --- blobs -------------------------------------------------------------
    raw_blobs = _check_iterable(blobs, "blobs")
    if not 1 <= len(raw_blobs) <= _MAX_BLOBS:
        raise ValueError(f"blobs must contain between 1 and {_MAX_BLOBS} entries")
    blob_rows = []
    blob_seen = set()
    for entry in raw_blobs:
        _check_tuple_arity(entry, 3, "blob")
        blob_id, size, locations = entry
        _check_name(blob_id, "blob id")
        if blob_id in blob_seen:
            raise ValueError(f"duplicate blob id {blob_id!r}")
        blob_seen.add(blob_id)
        if not _is_int(size) or not 1 <= size <= _MAX_BLOB_SIZE:
            raise ValueError("blob size must be an integer in [1, 2**40]")
        raw_locs = _check_iterable(locations, "blob locations")
        if not 1 <= len(raw_locs) <= _MAX_LOCATIONS:
            raise ValueError("each blob must list between 1 and 8 locations")
        locs = []
        loc_seen = set()
        for domain_id in raw_locs:
            _check_name(domain_id, "domain id")
            if domain_id in loc_seen:
                raise ValueError(f"blob {blob_id!r} lists duplicate location {domain_id!r}")
            if domain_id not in catalog.domain_index:
                raise ValueError(f"blob {blob_id!r} references unknown domain {domain_id!r}")
            loc_seen.add(domain_id)
            locs.append(catalog.domain_index[domain_id])
        blob_rows.append((blob_id, size, tuple(sorted(locs))))
    catalog.blob_names = tuple(sorted(blob_seen))
    catalog.blob_index = {name: i for i, name in enumerate(catalog.blob_names)}
    catalog.blob_size = [0] * len(blob_rows)
    catalog.blob_locs = [()] * len(blob_rows)
    for blob_id, size, locs in blob_rows:
        idx = catalog.blob_index[blob_id]
        catalog.blob_size[idx] = size
        catalog.blob_locs[idx] = locs

    # --- checkpoints (structural pass) ------------------------------------
    raw_ckpts = _check_iterable(checkpoints, "checkpoints")
    if not 1 <= len(raw_ckpts) <= _MAX_CHECKPOINTS:
        raise ValueError(
            f"checkpoints must contain between 1 and {_MAX_CHECKPOINTS} entries")
    ckpt_seen = set()
    rows = []
    total_recipes = 0
    total_refs = 0
    for entry in raw_ckpts:
        _check_tuple_arity(entry, 5, "checkpoint")
        ckpt_id, tenant, job, generation, variants = entry
        _check_name(ckpt_id, "checkpoint id")
        if ckpt_id in ckpt_seen:
            raise ValueError(f"duplicate checkpoint id {ckpt_id!r}")
        ckpt_seen.add(ckpt_id)
        _check_name(tenant, "tenant")
        _check_name(job, "job")
        if not _is_int(generation) or not 0 <= generation <= _MAX_GENERATION:
            raise ValueError("generation must be an integer in [0, 2**31-1]")
        raw_variants = _check_iterable(variants, "variants")
        if not 1 <= len(raw_variants) <= _MAX_VARIANTS:
            raise ValueError("each checkpoint must contain between 1 and 3 variants")
        variant_seen = set()
        recipes = []
        for variant in raw_variants:
            _check_tuple_arity(variant, 3, "variant")
            variant_id, base_id, blob_ids = variant
            _check_name(variant_id, "variant id")
            if variant_id in variant_seen:
                raise ValueError(
                    f"checkpoint {ckpt_id!r} has duplicate variant {variant_id!r}")
            variant_seen.add(variant_id)
            if base_id is not None:
                _check_name(base_id, "base id")
            raw_refs = _check_iterable(blob_ids, "blob ids")
            if not 1 <= len(raw_refs) <= _MAX_BLOB_REFS:
                raise ValueError("each recipe must reference between 1 and 8 blobs")
            ref_seen = set()
            ref_indices = []
            for blob_id in raw_refs:
                _check_name(blob_id, "blob id")
                if blob_id in ref_seen:
                    raise ValueError(
                        f"recipe {ckpt_id!r}/{variant_id!r} repeats blob {blob_id!r}")
                ref_seen.add(blob_id)
                if blob_id not in catalog.blob_index:
                    raise ValueError(
                        f"recipe {ckpt_id!r}/{variant_id!r} references unknown blob {blob_id!r}")
                ref_indices.append(catalog.blob_index[blob_id])
            recipes.append((variant_id, base_id, tuple(sorted(ref_indices))))
            total_refs += len(ref_indices)
            total_recipes += 1
            if total_recipes > _MAX_RECIPES:
                raise ValueError(f"a catalog holds at most {_MAX_RECIPES} recipes")
            if total_refs > _MAX_REFS:
                raise ValueError(f"a catalog holds at most {_MAX_REFS} blob references")
        rows.append((ckpt_id, tenant, job, generation, recipes))

    catalog.ckpt_names = tuple(sorted(ckpt_seen))
    catalog.ckpt_index = {name: i for i, name in enumerate(catalog.ckpt_names)}
    n_ckpts = len(rows)
    catalog.ckpt_variants = [()] * n_ckpts
    ckpt_tenant = [None] * n_ckpts
    ckpt_job = [None] * n_ckpts
    ckpt_gen = [-1] * n_ckpts
    ckpt_recipes = [None] * n_ckpts
    # job key -> checkpoint rows awaiting the cross-reference pass
    job_members = {}
    for ckpt_id, tenant, job, generation, recipes in rows:
        cidx = catalog.ckpt_index[ckpt_id]
        ckpt_tenant[cidx] = tenant
        ckpt_job[cidx] = job
        ckpt_gen[cidx] = generation
        ordered = sorted(recipes, key=lambda item: item[0])
        catalog.ckpt_variants[cidx] = tuple(v[0] for v in ordered)
        ckpt_recipes[cidx] = ordered
        job_members.setdefault((tenant, job), []).append(cidx)
    if len(job_members) > _MAX_JOBS:
        raise ValueError(f"a catalog involves at most {_MAX_JOBS} jobs")

    # --- cross references and per-job flattened recipe arrays --------------
    for jidx, (job_key, members) in enumerate(sorted(
            job_members.items(), key=lambda item: item[0])):
        catalog.job_index[job_key] = jidx
        members.sort(key=lambda c: (ckpt_gen[c], catalog.ckpt_names[c]))
        generations = []
        gen_seen = set()
        for cidx in members:
            gen = ckpt_gen[cidx]
            if gen in gen_seen:
                raise ValueError(
                    f"job {job_key[0]!r}/{job_key[1]!r} has two checkpoints "
                    f"at generation {gen}")
            gen_seen.add(gen)
            generations.append(gen)
        local_of = {cidx: local for local, cidx in enumerate(members)}
        flat = []
        for local, cidx in enumerate(members):
            for vidx, (variant_id, base_id, blob_refs) in enumerate(
                    ckpt_recipes[cidx]):
                if base_id is None:
                    base_local = -1
                else:
                    if base_id not in catalog.ckpt_index:
                        raise ValueError(
                            f"recipe {catalog.ckpt_names[cidx]!r}/{variant_id!r} "
                            f"references unknown base checkpoint {base_id!r}")
                    bidx = catalog.ckpt_index[base_id]
                    if ckpt_job[bidx] != job_key[1] or ckpt_tenant[bidx] != job_key[0]:
                        raise ValueError(
                            f"recipe {catalog.ckpt_names[cidx]!r}/{variant_id!r} "
                            "must build on a checkpoint of the same tenant and job")
                    if ckpt_gen[bidx] >= ckpt_gen[cidx]:
                        raise ValueError(
                            f"recipe {catalog.ckpt_names[cidx]!r}/{variant_id!r} "
                            "must build on an earlier generation")
                    base_local = local_of[bidx]
                recipe_bytes = sum(catalog.blob_size[b] for b in blob_refs)
                flat.append((local, vidx, base_local, recipe_bytes, blob_refs))
        catalog.job_gens.append(tuple(generations))
        catalog.job_recipes.append(tuple(flat))
        catalog.job_members.append(tuple(members))
    return catalog


def _parse_requirement(requirement):
    _check_tuple_arity(requirement, 5, "requirement")
    tenant, job, min_generation, max_steps, max_bytes = requirement
    _check_name(tenant, "tenant")
    _check_name(job, "job")
    if not _is_int(min_generation) or not 0 <= min_generation <= _MAX_GENERATION:
        raise ValueError("min_generation must be an integer in [0, 2**31-1]")
    if not _is_int(max_steps) or not 1 <= max_steps <= _MAX_STEPS:
        raise ValueError("max_steps must be an integer in [1, 8]")
    if not _is_int(max_bytes) or not 1 <= max_bytes <= _MAX_BYTES_BUDGET:
        raise ValueError("max_bytes must be an integer in [1, 2**55]")
    return tenant, job, min_generation, max_steps, max_bytes


# ---------------------------------------------------------------------------
# Recovery planning
# ---------------------------------------------------------------------------

def _best_chain(catalog, jidx, min_generation, max_steps, max_bytes, pick):
    """Best chain reaching one job, or None.

    ``pick[b]`` is the lexicographically smallest online domain index for
    blob ``b`` or ``-1`` when the blob is unavailable.  States are kept per
    step count (1..max_steps) because a cheaper chain may use more stages and
    therefore violate the step ceiling while a shorter chain still fits.
    """
    generations = catalog.job_gens[jidx]
    states = [None] * len(generations)
    for cidx, vidx, base, recipe_bytes, blob_refs in catalog.job_recipes[jidx]:
        if recipe_bytes > max_bytes:
            continue
        readable = True
        for bidx in blob_refs:
            if pick[bidx] < 0:
                readable = False
                break
        if not readable:
            continue
        slot = states[cidx]
        if slot is None:
            slot = [None] * (max_steps + 1)
            states[cidx] = slot
        if base < 0:
            candidate = (recipe_bytes, ((cidx, vidx),))
            current = slot[1]
            if current is None or candidate < current:
                slot[1] = candidate
            continue
        previous = states[base]
        if previous is None:
            continue
        for steps in range(1, max_steps):
            parent = previous[steps]
            if parent is None:
                continue
            total_bytes = parent[0] + recipe_bytes
            if total_bytes > max_bytes:
                continue
            candidate = (total_bytes, parent[1] + ((cidx, vidx),))
            target = slot[steps + 1]
            if target is None or candidate < target:
                slot[steps + 1] = candidate

    best_key = None
    best_chain = None
    for cidx, slot in enumerate(states):
        if slot is None or generations[cidx] < min_generation:
            continue
        for steps in range(1, max_steps + 1):
            candidate = slot[steps]
            if candidate is None:
                continue
            # Highest generation first, then fewest bytes, fewest stages,
            # then the lexicographically smallest (checkpoint, variant) path.
            key = (-generations[cidx], candidate[0], steps, candidate[1])
            if best_key is None or key < best_key:
                best_key = key
                best_chain = (generations[cidx], candidate[0], candidate[1])
    return best_chain


def recovery_recipe(domains, blobs, checkpoints, requirement, offline):
    """Return the best recovery chain readable while ``offline`` domains are down.

    The result is ``(generation, bytes_to_read, steps)`` where each step is
    ``(checkpoint_id, variant_id, sources)`` and ``sources`` lists
    ``(blob_id, domain)`` pairs sorted by blob id, choosing the smallest
    online domain for every object.  Returns ``None`` when no chain reaches
    the requirement.
    """
    catalog = _parse_catalog(domains, blobs, checkpoints)
    tenant, job, min_generation, max_steps, max_bytes = _parse_requirement(
        requirement)
    offline_indices = _check_domain_group(offline, "offline",
                                          catalog.domain_index, min_count=0)
    offline_set = set(offline_indices)

    jidx = catalog.job_index.get((tenant, job))
    if jidx is None:
        return None

    pick = [-1] * len(catalog.blob_names)
    for bidx, locations in enumerate(catalog.blob_locs):
        for didx in locations:  # locations are stored sorted
            if didx not in offline_set:
                pick[bidx] = didx
                break

    best = _best_chain(catalog, jidx, min_generation, max_steps, max_bytes, pick)
    if best is None:
        return None
    generation, total_bytes, sequence = best

    steps = []
    recipe_refs = {(entry[0], entry[1]): entry[4]
                   for entry in catalog.job_recipes[jidx]}
    members = catalog.job_members[jidx]
    for local, vidx in sequence:
        cidx = members[local]
        blob_refs = recipe_refs[(local, vidx)]
        sources = tuple(
            (catalog.blob_names[bidx], catalog.domain_names[pick[bidx]])
            for bidx in blob_refs
        )
        steps.append((catalog.ckpt_names[cidx],
                      catalog.ckpt_variants[cidx][vidx], sources))
    return generation, total_bytes, tuple(steps)


# ---------------------------------------------------------------------------
# Drain approval
# ---------------------------------------------------------------------------

def _feasible(generations, recipes, min_generation, max_steps, max_bytes,
              fail_bit):
    """Lightweight existence check; no chain sequences are tracked.

    A recipe is readable in this state when it survived the drain
    (``base_ok``) and names no blob whose single surviving domain is the
    extra failed domain (``fmask`` bit ``fail_bit``).
    """
    ceiling = max_bytes + 1
    states = [None] * len(generations)
    for cidx, _vidx, base, recipe_bytes, base_ok, fmask, _refs in recipes:
        if not base_ok or (fmask & fail_bit):
            continue
        if recipe_bytes > max_bytes:
            continue
        slot = states[cidx]
        if slot is None:
            slot = [ceiling] * (max_steps + 1)
            states[cidx] = slot
        if base < 0:
            if recipe_bytes < slot[1]:
                slot[1] = recipe_bytes
            continue
        previous = states[base]
        if previous is None:
            continue
        for steps in range(1, max_steps):
            parent_bytes = previous[steps]
            if parent_bytes >= ceiling:
                continue
            total = parent_bytes + recipe_bytes
            if total <= max_bytes and total < slot[steps + 1]:
                slot[steps + 1] = total
    for cidx, slot in enumerate(states):
        if slot is not None and generations[cidx] >= min_generation:
            if any(value < ceiling for value in slot[1:]):
                return True
    return False


def approve_drain(domains, blobs, checkpoints, requirements, drain_domains,
                  take_offline):
    """Approve a drain only if every job survives the drain plus one failure.

    Returns ``(True, None)`` after calling ``take_offline`` once with the
    sorted drain domain tuple, or ``(False, (extra_failed_domain, tenant,
    job))`` for the first state and lexicographically first job that loses
    every acceptable chain.  The maintenance driver is never called on a
    refusal or on invalid arguments.
    """
    if not callable(take_offline):
        raise ValueError("take_offline must be callable")
    catalog = _parse_catalog(domains, blobs, checkpoints)

    raw_requirements = _check_iterable(requirements, "requirements")
    if not 1 <= len(raw_requirements) <= _MAX_JOBS:
        raise ValueError(
            f"requirements must contain between 1 and {_MAX_JOBS} entries")
    parsed_requirements = []
    requirement_jobs = set()
    for entry in raw_requirements:
        parsed = _parse_requirement(entry)
        job_key = (parsed[0], parsed[1])
        if job_key in requirement_jobs:
            raise ValueError(f"duplicate requirement for job {job_key!r}")
        requirement_jobs.add(job_key)
        parsed_requirements.append(parsed)
    ordered_requirements = sorted(parsed_requirements, key=lambda item: (item[0], item[1]))

    drain_indices = _check_domain_group(
        drain_domains, "drain_domains", catalog.domain_index)
    drain_set = set(drain_indices)

    # Blob survival after the planned drain: dead (no online replica),
    # fragile on one domain (a single surviving replica), or robust.
    n_blobs = len(catalog.blob_names)
    fragile_domain = [-1] * n_blobs
    dead = bytearray(n_blobs)
    for bidx, locations in enumerate(catalog.blob_locs):
        survivors = [d for d in locations if d not in drain_set]
        if not survivors:
            dead[bidx] = 1
        elif len(survivors) == 1:
            fragile_domain[bidx] = survivors[0]

    # Per-job recipes annotated with drain-state readability and the bitmask
    # of extra failures that would additionally make each recipe unreadable.
    job_payloads = {}
    for job_key, jidx in catalog.job_index.items():
        annotated = []
        relevant_mask = 0
        for cidx, vidx, base, recipe_bytes, blob_refs in catalog.job_recipes[jidx]:
            base_ok = True
            fmask = 0
            for bidx in blob_refs:
                if dead[bidx]:
                    base_ok = False
                    break
                fragile = fragile_domain[bidx]
                if fragile >= 0:
                    fmask |= 1 << fragile
            if base_ok:
                relevant_mask |= fmask
            annotated.append((cidx, vidx, base, recipe_bytes, base_ok, fmask,
                              blob_refs))
        job_payloads[job_key] = (catalog.job_gens[jidx], tuple(annotated),
                                 relevant_mask)

    def job_fails(job_key, min_generation, max_steps, max_bytes, fail_bit):
        payload = job_payloads.get(job_key)
        if payload is None:
            return True
        generations, annotated, _relevant = payload
        return not _feasible(generations, annotated, min_generation,
                             max_steps, max_bytes, fail_bit)

    # State one: the drain itself, with no additional failure.
    for tenant, job, min_generation, max_steps, max_bytes in ordered_requirements:
        if job_fails((tenant, job), min_generation, max_steps, max_bytes, 0):
            return False, (None, tenant, job)

    # Further states: each remaining domain failing on its own, id order.
    remaining = [d for d in range(len(catalog.domain_names))
                 if d not in drain_set]
    for failed in remaining:
        bit = 1 << failed
        for tenant, job, min_generation, max_steps, max_bytes in ordered_requirements:
            payload = job_payloads.get((tenant, job))
            if payload is None or not (payload[2] & bit):
                # Unknown jobs already failed in the base state; jobs without
                # a fragile blob on this domain keep their base-state chains.
                continue
            if not _feasible(payload[0], payload[1], min_generation,
                             max_steps, max_bytes, bit):
                return False, (catalog.domain_names[failed], tenant, job)

    take_offline(tuple(catalog.domain_names[d] for d in sorted(drain_set)))
    return True, None
