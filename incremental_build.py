"""Incremental builds over dynamically discovered dependencies.

A shared build executor first scans the dynamic inputs selected by the
current configuration and only then compiles.  ``build_artifacts`` runs one
target-initiated incremental build: it resolves exactly the actions the
targets actually need, reuses previous scan and compile results whenever the
values they were based on still hold, and delivers this build's dependency
records together with an opaque snapshot for the next run.

Scanning and compiling interleave.  ``discover(action, revision, read)`` is a
pure scan: it may read source fingerprints and the current output
fingerprints of other actions (resolving those actions first) and returns the
compile input IDs.  ``compile_action(action, revision, inputs)`` executes one
action over its sorted resolved inputs and returns the product fingerprint.

Reuse rules:

* A scan is reused when the action version is unchanged and every control
  input read last time, checked in the original read order, still holds the
  same fingerprint.  The first changed value triggers a fresh scan; later
  recorded reads are not chased.
* A compile is reused when the action version and the complete sorted
  ``(input_id, fingerprint)`` sequence match the previous record, no matter
  whether the input IDs came from a reused or a fresh scan.

Active scan reads and compile inputs together form the action dependency
graph.  A referenced ID that is not declared raises :class:`BuildMissing`;
a cycle in the active graph raises :class:`BuildCycle`.
"""

from collections.abc import Iterable, Mapping
from concurrent.futures import Future, ThreadPoolExecutor

MAX_READS = 16        # scan read() calls per discover invocation
MAX_INPUTS = 32       # compile input IDs per discover invocation
MAX_DEPTH = 64        # actions on one dependency path
MAX_DECLARED = 12000  # entries per manifest
MAX_TARGETS = 2048


class BuildMissing(Exception):
    """An input referenced by the active branch is not declared."""

    def __init__(self, input_id):
        self.input_id = input_id
        super().__init__("missing input: %r" % (input_id,))


class BuildCycle(Exception):
    """Active scan reads and compile inputs form a dependency cycle."""

    def __init__(self, cycle):
        self.cycle = cycle
        super().__init__("dependency cycle: " + " -> ".join(cycle))


class _Record:
    """One action's delivered record inside a snapshot (immutable)."""

    __slots__ = ("revision", "controls", "inputs", "fingerprint")

    def __init__(self, revision, controls, inputs, fingerprint):
        self.revision = revision        # action implementation version
        self.controls = controls        # scan-read-order (input_id, fingerprint)
        self.inputs = inputs            # sorted (input_id, fingerprint) pairs
        self.fingerprint = fingerprint  # delivered product fingerprint


class _Snapshot:
    """Opaque per-(tenant, job) build state handed back as ``previous``."""

    __slots__ = ("tenant", "job", "records")

    def __init__(self, tenant, job, records):
        self.tenant = tenant
        self.job = job
        self.records = records  # {action_id: _Record}, never mutated


def _valid_name(value):
    return isinstance(value, str) and 1 <= len(value) <= 128


def _checked_mapping(value, label):
    if not isinstance(value, Mapping) or len(value) > MAX_DECLARED:
        raise ValueError("%s must be a mapping of at most %d entries"
                         % (label, MAX_DECLARED))
    checked = {}
    for key, item in value.items():
        if not _valid_name(key) or not _valid_name(item):
            raise ValueError("%s keys and values must be strings of 1..128"
                             " characters" % label)
        checked[key] = item
    return checked


class _Build:
    """Single-coordinator resolution of one build's actual dependency closure.

    The coordinator thread walks the active dependency graph depth first.
    Compile callbacks run on a shared pool; a dependency's fingerprint is
    awaited only when a scan read or a compile input list needs its value,
    so independent targets can be inside their compile callbacks at the
    same time.
    """

    def __init__(self, sources, actions, discover, compile_action,
                 old_records, pool):
        self.sources = sources
        self.actions = actions
        self.discover = discover
        self.compile_action = compile_action
        self.old_records = old_records
        self.pool = pool
        self.resolved = {}    # action -> fingerprint str or compile Future
        self.scan_info = {}   # action -> (controls, inputs) of this build
        self.futures = []     # every compile future submitted this build
        self.stack = []       # actions currently being resolved (cycle path)
        self.on_stack = set()

    def resolve_input(self, input_id):
        """Current fingerprint of a source or action input, waiting if needed."""
        if isinstance(input_id, str):
            if input_id in self.sources:
                return self.sources[input_id]
            if input_id in self.actions:
                result = self.resolve_action(input_id)
                if isinstance(result, Future):
                    return result.result()
                return result
        raise BuildMissing(input_id)

    def resolve_action(self, action):
        """Resolve one action to a fingerprint or a compile Future."""
        if action in self.resolved:
            return self.resolved[action]
        if action in self.on_stack:
            index = self.stack.index(action)
            raise BuildCycle(tuple(self.stack[index:]) + (action,))
        if len(self.stack) >= MAX_DEPTH:
            raise ValueError("dependency path exceeds %d actions" % MAX_DEPTH)
        self.stack.append(action)
        self.on_stack.add(action)
        try:
            revision = self.actions[action]
            record = self.old_records.get(action)
            controls = None
            input_ids = None
            if record is not None and record.revision == revision:
                # Same implementation: recheck the recorded control reads in
                # their original order and stop at the first changed value.
                reused = True
                for control_id, control_fp in record.controls:
                    if self.resolve_input(control_id) != control_fp:
                        reused = False
                        break
                if reused:
                    controls = record.controls
                    input_ids = tuple(key for key, _fp in record.inputs)
            if input_ids is None:
                controls, input_ids = self._scan(action, revision)
            inputs = tuple((input_id, self.resolve_input(input_id))
                           for input_id in input_ids)
            if (record is not None and record.revision == revision
                    and record.inputs == inputs):
                result = record.fingerprint
            else:
                result = self.pool.submit(self._compile, action, revision, inputs)
                self.futures.append(result)
            self.scan_info[action] = (controls, inputs)
            self.resolved[action] = result
            return result
        finally:
            self.on_stack.discard(action)
            self.stack.pop()

    def _scan(self, action, revision):
        """Fresh discover call; returns (controls, sorted input IDs)."""
        reads = []

        def read(input_id):
            if len(reads) >= MAX_READS:
                raise ValueError("discover for %r read more than %d inputs"
                                 % (action, MAX_READS))
            fingerprint = self.resolve_input(input_id)
            reads.append((input_id, fingerprint))
            return fingerprint

        result = self.discover(action, revision, read)
        if isinstance(result, str) or not isinstance(result, Iterable):
            raise ValueError("discover must return an iterable of input IDs")
        input_ids = list(result)
        if len(input_ids) > MAX_INPUTS:
            raise ValueError("discover must return at most %d input IDs"
                             % MAX_INPUTS)
        for input_id in input_ids:
            if not _valid_name(input_id):
                raise ValueError("discover must return input IDs of 1..128"
                                 " characters")
        if len(set(input_ids)) != len(input_ids):
            raise ValueError("discover must not return duplicate input IDs")
        input_ids.sort()
        return tuple(reads), tuple(input_ids)

    def _compile(self, action, revision, inputs):
        fingerprint = self.compile_action(action, revision, inputs)
        if not _valid_name(fingerprint):
            raise ValueError("compile_action returned an invalid fingerprint"
                             " for %r" % (action,))
        return fingerprint


def build_artifacts(tenant, job, sources, actions, targets, discover,
                    compile_action, previous=None, *, parallelism=1):
    """Run one target-initiated incremental build.

    ``sources`` maps input IDs to content fingerprints and ``actions`` maps
    action IDs to implementation versions; the two ID sets must be disjoint.
    ``targets`` names 1..2048 distinct declared actions to deliver.
    ``previous`` is the opaque snapshot returned by the last successful
    build of the same ``(tenant, job)`` identity, or ``None``.

    Returns ``(receipts, snapshot)`` where receipts is a tuple of
    ``(action, fingerprint, controls, inputs)`` rows sorted by action ID,
    covering this build's actually resolved targets and action dependencies.
    """
    if not _valid_name(tenant) or not _valid_name(job):
        raise ValueError("tenant and job must be strings of 1..128 characters")
    sources = _checked_mapping(sources, "sources")
    actions = _checked_mapping(actions, "actions")
    if not actions:
        raise ValueError("actions must declare at least one action")
    if set(sources).intersection(actions):
        raise ValueError("source and action IDs must be disjoint")
    if isinstance(targets, str) or not isinstance(targets, Iterable):
        raise ValueError("targets must be an iterable of action IDs")
    targets = list(targets)
    if not 1 <= len(targets) <= MAX_TARGETS:
        raise ValueError("targets must name between 1 and %d actions"
                         % MAX_TARGETS)
    for target in targets:
        if not _valid_name(target):
            raise ValueError("targets must be action IDs of 1..128 characters")
    if len(set(targets)) != len(targets):
        raise ValueError("targets must not contain duplicates")
    for target in targets:
        if target not in actions:
            raise BuildMissing(target)
    if not callable(discover) or not callable(compile_action):
        raise ValueError("discover and compile_action must be callable")
    if type(parallelism) is not int or not 1 <= parallelism <= 8:
        raise ValueError("parallelism must be an integer between 1 and 8")
    if previous is None:
        old_records = {}
    elif isinstance(previous, _Snapshot):
        if (previous.tenant, previous.job) != (tenant, job):
            raise ValueError("previous snapshot belongs to a different"
                             " (tenant, job) build")
        old_records = previous.records
    else:
        raise ValueError("previous must be a snapshot returned by"
                         " build_artifacts")

    with ThreadPoolExecutor(max_workers=parallelism) as pool:
        build = _Build(sources, actions, discover, compile_action,
                       old_records, pool)
        try:
            for target in sorted(targets):
                build.resolve_action(target)
            outputs = {}
            for action, result in build.resolved.items():
                if isinstance(result, Future):
                    outputs[action] = result.result()
                else:
                    outputs[action] = result
        except BaseException:
            for future in build.futures:
                future.cancel()
            raise
    records = {}
    receipts = []
    for action, (controls, inputs) in build.scan_info.items():
        fingerprint = outputs[action]
        records[action] = _Record(actions[action], controls, inputs,
                                  fingerprint)
        receipts.append((action, fingerprint, controls, inputs))
    # Keep one record per still-declared action, including ones this build
    # did not request, so later builds can check them again.
    for action, record in old_records.items():
        if action not in records and action in actions:
            records[action] = record
    receipts.sort()
    return tuple(receipts), _Snapshot(tenant, job, records)
