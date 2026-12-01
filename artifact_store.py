"""Content-addressed artifact store with atomic multi-target releases.

A shared build executor and any number of deployment processes open one
dedicated directory independently.  ``build_artifacts`` returns a product
fingerprint for every built target; the deploy side needs the exact bytes that
produced those fingerprints.  :class:`ArtifactStore` keeps those bytes once per
distinct chunk and publishes a whole target set -- its checksums and all of its
content -- as one commit per ``(tenant, job)``.

Chunks
------
Each artifact is an ordered list of chunks.  A chunk is identified by the
SHA-256 of its bytes and stored once per directory, so chunks shared between
targets, versions and jobs are billed once.  A publish reuses any chunk the
directory already holds and calls ``read_block(digest, size)`` once per
distinct digest it still needs.  The callback may return a chunk whose only
holder was a lease closed during the call; the publish keeps using it without
asking again.

Publishing
----------
``publish`` validates every chunk's digest and length and each target's whole
artifact before switching anything.  A failed publish leaves the previous
version and every lease intact, so old readers keep reading old bytes.  A
version that already committed is only repeatable with identical
fingerprints and manifest; a higher version replaces the current one.

Leases
------
``open_current`` pins the whole current target set at the moment of the call
and returns a lease token plus the full-artifact fingerprints.  Leases survive
a version switch, a reopen and concurrent publishes; ``close`` releases them.

Capacity
--------
The directory holds ``capacity`` bytes, counted as the distinct chunks needed
by all current versions and all open leases.  A publish checks the set it
would create -- the proposed version in place of this job's current version,
every other job and every lease still counted -- before reading any block, and
repeats the check against the leases that really exist at commit time.

Durability
----------
Chunk bytes live in ``chunks/`` files and bookkeeping in a SQLite database
inside the directory.  A call that returns has committed and survives an
immediate process exit; a call that raises changes nothing.  Interrupted work
stays in the same directory and its space is reused by later calls.
"""

import fcntl
import hashlib
import json
import os
import sqlite3
import threading

__all__ = [
    "ArtifactStore",
    "ArtifactBusy",
    "ArtifactCapacity",
    "ArtifactConflict",
    "ArtifactMismatch",
]

_MAX_CAPACITY = 128 * 1024 * 1024
_MAX_JOBS = 64
_MAX_LEASES = 128
_MAX_NAME = 128
_MAX_TARGETS = 512
_MAX_CHUNK = 65536
_MAX_CHUNK_REFS = 8192
_MAX_COMMIT_BYTES = 96 * 1024 * 1024
_MAX_READ = 65536
_MAX_VERSION = 2 ** 31 - 1

_SCHEMA_VERSION = 1


class ArtifactConflict(RuntimeError):
    """A request disagreed with stored state or reused an identity."""


class ArtifactCapacity(RuntimeError):
    """Publishing would exceed the directory's capacity."""

    def __init__(self, required):
        self.required = required
        super().__init__("publishing would need %d bytes of capacity" % required)


class ArtifactBusy(RuntimeError):
    """Another publish is already running in this directory."""


class ArtifactMismatch(RuntimeError):
    """A chunk or a whole artifact did not match its fingerprint.

    ``digest`` names the offending chunk when ``target`` is ``None``; a whole
    artifact mismatch sets ``target`` and leaves ``digest`` as ``None``.
    """

    def __init__(self, target=None, digest=None):
        self.target = target
        self.digest = digest
        if target is None:
            message = "chunk %r does not match its digest" % (digest,)
        else:
            message = "artifact %r does not match its fingerprint" % (target,)
        super().__init__(message)


# ---------------------------------------------------------------------------
# Validation helpers
# ---------------------------------------------------------------------------

def _is_int(value):
    # Booleans are ints in Python; sizes and versions must not accept them.
    return type(value) is int


def _check_name(value, label):
    if not isinstance(value, str) or not 1 <= len(value) <= _MAX_NAME:
        raise ValueError("%s must be a string of 1..%d characters"
                         % (label, _MAX_NAME))
    return value


def _check_digest(value):
    if (not isinstance(value, str) or len(value) != 64
            or any(char not in "0123456789abcdef" for char in value)):
        raise ValueError("digests must be 64 lowercase hex characters")
    return value


def _check_fingerprints(fingerprints):
    if not isinstance(fingerprints, dict):
        raise ValueError("fingerprints must be a mapping of target to digest")
    checked = {}
    for target, digest in fingerprints.items():
        _check_name(target, "target ID")
        checked[target] = _check_digest(digest)
    return checked


def _check_manifest(manifest):
    """Return ``{target: ((digest, size), ...)}`` with all limits enforced."""
    if not isinstance(manifest, dict):
        raise ValueError("manifest must be a mapping of target to chunks")
    if not 1 <= len(manifest) <= _MAX_TARGETS:
        raise ValueError("manifest must hold between 1 and %d targets"
                         % _MAX_TARGETS)
    checked = {}
    refs = 0
    distinct = {}
    for target, chunks in manifest.items():
        _check_name(target, "target ID")
        if (isinstance(chunks, (str, bytes, bytearray, dict))
                or not hasattr(chunks, "__iter__")):
            raise ValueError("each target's chunks must be a sequence")
        rows = []
        for chunk in chunks:
            if (isinstance(chunk, (str, bytes, bytearray, dict))
                    or not hasattr(chunk, "__iter__")):
                raise ValueError("each chunk must be a (digest, size) pair")
            pair = tuple(chunk)
            if len(pair) != 2:
                raise ValueError("each chunk must be a (digest, size) pair")
            digest, size = pair
            _check_digest(digest)
            if not _is_int(size) or not 1 <= size <= _MAX_CHUNK:
                raise ValueError("each chunk must be 1..%d bytes" % _MAX_CHUNK)
            previous = distinct.get(digest)
            if previous is not None and previous != size:
                raise ValueError(
                    "chunk %s is declared with two different sizes" % digest)
            distinct[digest] = size
            rows.append((digest, size))
            refs += 1
        checked[target] = tuple(rows)
    if refs > _MAX_CHUNK_REFS:
        raise ValueError("a publish may reference at most %d chunks"
                         % _MAX_CHUNK_REFS)
    if sum(distinct.values()) > _MAX_COMMIT_BYTES:
        raise ValueError("a publish may commit at most %d bytes of chunks"
                         % _MAX_COMMIT_BYTES)
    return checked




# ---------------------------------------------------------------------------
# SQLite plumbing
# ---------------------------------------------------------------------------

class _Transaction:
    """One immediate SQLite transaction, serialised within the process too."""

    def __init__(self, path, lock):
        self._path = path
        self._lock = lock
        self._db = None

    def __enter__(self):
        if self._lock is not None:
            self._lock.acquire()
        try:
            db = sqlite3.connect(self._path, timeout=60.0,
                                 isolation_level=None)
            db.execute("PRAGMA busy_timeout = 60000")
            db.execute("PRAGMA synchronous = NORMAL")
            db.execute("PRAGMA mmap_size = 0")
            db.execute("PRAGMA cache_size = -512")
            db.execute("PRAGMA wal_autocheckpoint = 32")
            db.execute("BEGIN IMMEDIATE")
            self._db = db
        except BaseException:
            if self._db is not None:
                self._db.close()
                self._db = None
            if self._lock is not None:
                self._lock.release()
            raise
        return self._db

    def __exit__(self, exc_type, exc, tb):
        try:
            db = self._db
            if db is not None:
                try:
                    if exc_type is None:
                        db.execute("COMMIT")
                    else:
                        db.execute("ROLLBACK")
                finally:
                    db.close()
        finally:
            if self._lock is not None:
                self._lock.release()
        return False


_LOCKS = {}
_LOCKS_GUARD = threading.Lock()


def _directory_lock(path):
    with _LOCKS_GUARD:
        lock = _LOCKS.get(path)
        if lock is None:
            lock = threading.Lock()
            _LOCKS[path] = lock
        return lock


def _connect(path):
    db = sqlite3.connect(path, timeout=60.0, isolation_level=None)
    db.execute("PRAGMA busy_timeout = 60000")
    db.execute("PRAGMA cache_size = -1024")
    db.execute("PRAGMA wal_autocheckpoint = 64")
    return db


# ---------------------------------------------------------------------------
# ArtifactStore
# ---------------------------------------------------------------------------

class ArtifactStore:
    """Content-addressed chunks and atomic per-job version switches."""

    def __init__(self, directory, capacity):
        if not _is_int(capacity) or not 1 <= capacity <= _MAX_CAPACITY:
            raise ValueError("capacity must be an integer between 1 and %d"
                             % _MAX_CAPACITY)
        if not isinstance(directory, (str, bytes, os.PathLike)):
            raise ValueError("directory must be a filesystem path")
        path = os.fsdecode(os.path.abspath(os.fspath(directory)))
        self._directory = path
        self._path = os.path.join(path, "artifacts.sqlite3")
        self._chunk_dir = os.path.join(path, "chunks")
        self._tmp_dir = os.path.join(path, "tmp")
        self._lock = _directory_lock(self._path)
        self._layouts = {}
        os.makedirs(self._chunk_dir, exist_ok=True)
        os.makedirs(self._tmp_dir, exist_ok=True)
        self._enable_wal()
        with _Transaction(self._path, self._lock) as db:
            db.execute("""CREATE TABLE IF NOT EXISTS meta (
                key TEXT PRIMARY KEY, value INTEGER NOT NULL)""")
            db.execute("""CREATE TABLE IF NOT EXISTS current (
                tenant TEXT NOT NULL, job TEXT NOT NULL,
                version INTEGER NOT NULL, generation INTEGER NOT NULL,
                fingerprints TEXT NOT NULL,
                PRIMARY KEY (tenant, job))""")
            db.execute("""CREATE TABLE IF NOT EXISTS manifests (
                tenant TEXT NOT NULL, job TEXT NOT NULL,
                generation INTEGER NOT NULL, target TEXT NOT NULL,
                position INTEGER NOT NULL, chunk TEXT NOT NULL,
                PRIMARY KEY (tenant, job, generation, target, position))""")
            db.execute("""CREATE TABLE IF NOT EXISTS targets (
                tenant TEXT NOT NULL, job TEXT NOT NULL,
                generation INTEGER NOT NULL, target TEXT NOT NULL,
                PRIMARY KEY (tenant, job, generation, target))""")
            db.execute("""CREATE TABLE IF NOT EXISTS leases (
                lease TEXT PRIMARY KEY, tenant TEXT NOT NULL,
                job TEXT NOT NULL, generation INTEGER NOT NULL,
                fingerprints TEXT NOT NULL)""")
            db.execute("""CREATE TABLE IF NOT EXISTS chunks (
                digest TEXT PRIMARY KEY, size INTEGER NOT NULL)""")
            row = db.execute(
                "SELECT value FROM meta WHERE key = 'capacity'").fetchone()
            if row is None:
                db.execute("INSERT INTO meta VALUES ('capacity', ?)",
                           (capacity,))
                db.execute("INSERT INTO meta VALUES ('version', ?)",
                           (_SCHEMA_VERSION,))
            elif row[0] != capacity:
                raise ArtifactConflict(
                    "store already exists with capacity %d" % row[0])
        self._capacity = capacity

    def _enable_wal(self):
        try:
            db = sqlite3.connect(self._path, timeout=60.0,
                                 isolation_level=None)
            try:
                db.execute("PRAGMA busy_timeout = 60000")
                db.execute("PRAGMA journal_mode = WAL")
            finally:
                db.close()
        except sqlite3.OperationalError:
            pass

    def _transaction(self):
        return _Transaction(self._path, self._lock)

    def _chunk_path(self, digest):
        return os.path.join(self._chunk_dir, digest)

    # -- publishing ---------------------------------------------------------

    def publish(self, tenant, job, version, fingerprints, manifest, read_block):
        """Make ``manifest`` the current target set of ``(tenant, job)``.

        Returns the published ``version``.  Reuses every chunk the directory
        already holds and calls ``read_block(digest, size)`` once per
        distinct digest still needed.  Nothing is switched unless every chunk
        and whole artifact verifies and the switch fits the capacity.
        """
        _check_name(tenant, "tenant")
        _check_name(job, "job")
        if not _is_int(version) or not 1 <= version <= _MAX_VERSION:
            raise ValueError("version must be an integer in [1, %d]"
                             % _MAX_VERSION)
        wanted = _check_manifest(manifest)
        prints = _check_fingerprints(fingerprints)
        if set(prints) != set(wanted):
            raise ValueError("fingerprints and manifest must name the same"
                             " targets")
        if not callable(read_block):
            raise ValueError("read_block must be callable")

        needed = {digest for chunks in wanted.values()
                  for digest, _size in chunks}
        sizes = {digest: size for chunks in wanted.values()
                 for digest, size in chunks}

        fd = self._acquire_publish()
        try:
            # A committed version is only repeatable verbatim; this check runs
            # inside the publish lock so no other publish can change it.
            if self._repeat_current(tenant, job, version, wanted, prints):
                return version
            self._precheck_new_job(tenant, job)

            # Blocks a current version or an open lease holds must be reused.
            # Everything else is requested once per digest from the source,
            # even if an interrupted attempt left the bytes staged on disk.
            with self._transaction() as db:
                self._drop_stale_generations(db)
                raw_held = self._held_digests(db)
                held_sizes = self._sizes(db, needed & raw_held)
            # A held digest without a stored size (only after an unusual
            # crash) is treated as missing and re-read.
            held = set(held_sizes)
            for digest in held:
                if held_sizes[digest] != sizes[digest]:
                    raise ArtifactConflict(
                        "chunk %s is held with size %d, not %d"
                        % (digest, held_sizes[digest], sizes[digest]))

            # Reclaim staged bytes from failed or interrupted attempts so they
            # do not consume physical space they no longer need to.
            self._clean_work_space(set())

            # Refuse an already oversized switch before touching any source.
            self._check_capacity(tenant, job, needed, sizes)

            missing = sorted(needed - held)
            if missing:
                db = _connect(self._path)
                try:
                    for digest in missing:
                        self._fetch_chunk(db, read_block, digest,
                                          sizes[digest])
                finally:
                    db.close()

            self._verify_artifacts(tenant, job, wanted, prints)

            with self._transaction() as db:
                self._commit(db, tenant, job, version, wanted, prints, needed)
            self._clean_work_space(needed)
            return version
        finally:
            self._release_publish(fd)

    def _repeat_current(self, tenant, job, version, wanted, prints):
        """True when ``version`` already committed with exactly this content."""
        db = _connect(self._path)
        try:
            row = db.execute(
                "SELECT version, generation, fingerprints FROM current"
                " WHERE tenant = ? AND job = ?", (tenant, job)).fetchone()
            if row is None:
                return False
            if version < row[0]:
                raise ArtifactConflict(
                    "version %d is older than the current %d"
                    % (version, row[0]))
            if version > row[0]:
                return False
            if json.loads(row[2]) != prints:
                raise ArtifactConflict(
                    "version %d already committed with other fingerprints"
                    % version)
            if self._stored_manifest(db, tenant, job, row[1]) != wanted:
                raise ArtifactConflict(
                    "version %d already committed with other content"
                    % version)
            return True
        finally:
            db.close()

    def _commit(self, db, tenant, job, version, wanted, prints, needed):
        row = db.execute(
            "SELECT version, generation FROM current"
            " WHERE tenant = ? AND job = ?", (tenant, job)).fetchone()
        if row is not None and version < row[0]:
            raise ArtifactConflict(
                "version %d is older than the current %d" % (version, row[0]))
        # Re-check against the leases that really exist at commit time.
        self._check_capacity_at(db, tenant, job, needed)
        generation = db.execute(
            "SELECT COALESCE(MAX(generation), 0) FROM manifests"
            " WHERE tenant = ? AND job = ?", (tenant, job)).fetchone()[0] + 1
        for target, chunks in wanted.items():
            db.execute("INSERT INTO targets VALUES (?, ?, ?, ?)",
                       (tenant, job, generation, target))
            for position, (digest, _size) in enumerate(chunks):
                db.execute("INSERT INTO manifests VALUES (?, ?, ?, ?, ?, ?)",
                           (tenant, job, generation, target, position, digest))
        db.execute("INSERT OR REPLACE INTO current VALUES (?, ?, ?, ?, ?)",
                   (tenant, job, version, generation,
                    json.dumps(prints, sort_keys=True)))

    def _verify_artifacts(self, tenant, job, wanted, prints):
        """Recompute each target's whole SHA-256 from the stored chunk bytes."""
        for target in sorted(wanted):
            whole = hashlib.sha256()
            for digest, size in wanted[target]:
                whole.update(self._read_chunk(digest, 0, size))
            if whole.hexdigest() != prints[target]:
                raise ArtifactMismatch(target=target)

    def _fetch_chunk(self, db, read_block, digest, size):
        data = read_block(digest, size)
        if not isinstance(data, (bytes, bytearray)):
            raise ArtifactMismatch(digest=digest)
        data = bytes(data)
        if len(data) != size or hashlib.sha256(data).hexdigest() != digest:
            raise ArtifactMismatch(digest=digest)
        self._write_chunk_file(digest, data)
        db.execute("BEGIN IMMEDIATE")
        try:
            row = db.execute("SELECT size FROM chunks WHERE digest = ?",
                             (digest,)).fetchone()
            if row is not None and row[0] != size:
                raise ArtifactConflict(
                    "chunk %s is stored with size %d, not %d"
                    % (digest, row[0], size))
            if row is None:
                db.execute("INSERT INTO chunks VALUES (?, ?)", (digest, size))
            db.execute("COMMIT")
        except BaseException:
            db.execute("ROLLBACK")
            raise

    def _write_chunk_file(self, digest, data):
        # Only process-exit durability is required, so the bytes are written
        # directly and atomically renamed; no fsync is needed.
        final = self._chunk_path(digest)
        temp = os.path.join(self._tmp_dir,
                            "%s.%d.%d" % (digest, os.getpid(),
                                          threading.get_ident()))
        with open(temp, "wb") as handle:
            handle.write(data)
        os.replace(temp, final)

    # -- leases -------------------------------------------------------------

    def open_current(self, tenant, job):
        """Pin the whole current version; return ``(lease, version, prints)``."""
        _check_name(tenant, "tenant")
        _check_name(job, "job")
        with self._transaction() as db:
            row = db.execute(
                "SELECT version, generation, fingerprints FROM current"
                " WHERE tenant = ? AND job = ?", (tenant, job)).fetchone()
            if row is None:
                raise KeyError((tenant, job))
            count = db.execute("SELECT COUNT(*) FROM leases").fetchone()[0]
            if count >= _MAX_LEASES:
                raise ArtifactConflict(
                    "store already holds %d open leases" % _MAX_LEASES)
            lease = os.urandom(16).hex()
            db.execute("INSERT INTO leases VALUES (?, ?, ?, ?, ?)",
                       (lease, tenant, job, row[1], row[2]))
            return lease, row[0], json.loads(row[2])

    def read(self, lease, target, offset, max_bytes):
        """Read up to ``max_bytes`` from ``target`` in the leased version."""
        if not isinstance(lease, str):
            raise KeyError(lease)
        if not isinstance(target, str):
            raise KeyError(target)
        if not _is_int(offset) or offset < 0:
            raise ValueError("offset must be a non-negative integer")
        if not _is_int(max_bytes) or not 1 <= max_bytes <= _MAX_READ:
            raise ValueError("max_bytes must be an integer in [1, %d]"
                             % _MAX_READ)
        entry = self._lease_layout(lease)
        if entry is None:
            raise KeyError(lease)
        targets, sizes = entry
        if target not in targets:
            raise KeyError(target)
        chunks = targets[target]
        total = sum(sizes[digest] for digest in chunks)
        if offset > total:
            raise ValueError("offset must be within [0, %d]" % total)
        end = min(total, offset + max_bytes)
        if end <= offset:
            return b""
        parts = []
        cursor = 0
        for digest in chunks:
            size = sizes[digest]
            chunk_start = cursor
            chunk_end = cursor + size
            cursor = chunk_end
            if chunk_end <= offset:
                continue
            if chunk_start >= end:
                break
            start_in = max(offset, chunk_start) - chunk_start
            stop_in = min(end, chunk_end) - chunk_start
            parts.append(self._read_chunk(digest, start_in, stop_in))
        return b"".join(parts)

    def _read_chunk(self, digest, start, stop):
        try:
            with open(self._chunk_path(digest), "rb") as handle:
                handle.seek(start)
                piece = handle.read(stop - start)
        except FileNotFoundError:
            raise ArtifactConflict("stored chunk %s is missing" % digest)
        if len(piece) != stop - start:
            raise ArtifactConflict("stored chunk %s is incomplete" % digest)
        return piece

    def _lease_layout(self, lease):
        """``(targets, sizes)`` for a lease, loaded once and cached.

        ``targets`` maps a target ID to its ordered chunk digests; ``sizes``
        maps a digest to its length.  Leased manifests are immutable, so the
        cache never goes stale.  Returns ``None`` for an unknown lease.
        """
        cached = self._layouts.get(lease)
        if cached is not None:
            return cached
        db = _connect(self._path)
        try:
            row = db.execute(
                "SELECT tenant, job, generation FROM leases WHERE lease = ?",
                (lease,)).fetchone()
            if row is None:
                return None
            tenant, job, generation = row
            rows = db.execute(
                "SELECT m.target, m.chunk, c.size FROM manifests AS m"
                " JOIN chunks AS c ON c.digest = m.chunk"
                " WHERE m.tenant = ? AND m.job = ? AND m.generation = ?"
                " ORDER BY m.target, m.position",
                (tenant, job, generation)).fetchall()
            empty = [row[0] for row in db.execute(
                "SELECT target FROM targets WHERE tenant = ? AND job = ?"
                " AND generation = ?", (tenant, job, generation))]
        finally:
            db.close()
        targets = {target: [] for target in empty}
        sizes = {}
        for target, chunk, size in rows:
            targets.setdefault(target, []).append(chunk)
            sizes[chunk] = size
        layout = ({target: tuple(chunks) for target, chunks in targets.items()},
                  sizes)
        self._layouts[lease] = layout
        return layout

    def close(self, lease):
        """Release a lease; unknown leases raise ``KeyError``."""
        if not isinstance(lease, str):
            raise KeyError(lease)
        with self._transaction() as db:
            row = db.execute("SELECT 1 FROM leases WHERE lease = ?",
                             (lease,)).fetchone()
            if row is None:
                raise KeyError(lease)
            db.execute("DELETE FROM leases WHERE lease = ?", (lease,))
        self._layouts.pop(lease, None)

    # -- capacity -----------------------------------------------------------

    def _check_capacity(self, tenant, job, needed, sizes):
        with self._transaction() as db:
            self._check_capacity_at(db, tenant, job, needed, sizes)

    def _check_capacity_at(self, db, tenant, job, needed, sizes=None):
        used = set(needed)
        for (chunk,) in db.execute(
                "SELECT DISTINCT m.chunk FROM manifests AS m"
                " JOIN current AS c ON m.tenant = c.tenant"
                " AND m.job = c.job AND m.generation = c.generation"
                " WHERE c.tenant != ? OR c.job != ?", (tenant, job)):
            used.add(chunk)
        for (chunk,) in db.execute(
                "SELECT DISTINCT m.chunk FROM manifests AS m"
                " JOIN leases AS l ON m.tenant = l.tenant"
                " AND m.job = l.job AND m.generation = l.generation"):
            used.add(chunk)
        known = dict(sizes) if sizes is not None else {}
        pending = [digest for digest in used if digest not in known]
        for digest, size in self._sizes(db, pending).items():
            known[digest] = size
        total = 0
        for digest in used:
            if digest not in known:
                raise ArtifactConflict("chunk %s is not stored" % digest)
            total += known[digest]
        if total > self._capacity:
            raise ArtifactCapacity(total)

    @staticmethod
    def _sizes(db, digests):
        result = {}
        items = list(digests)
        for start in range(0, len(items), 500):
            batch = items[start:start + 500]
            marks = ",".join("?" for _ in batch)
            for digest, size in db.execute(
                    "SELECT digest, size FROM chunks WHERE digest IN (%s)"
                    % marks, batch):
                result[digest] = size
        return result

    def _held_digests(self, db):
        """Digests referenced by any current version or open lease."""
        held = set()
        for (chunk,) in db.execute(
                "SELECT DISTINCT m.chunk FROM manifests AS m"
                " JOIN current AS c ON m.tenant = c.tenant"
                " AND m.job = c.job AND m.generation = c.generation"):
            held.add(chunk)
        for (chunk,) in db.execute(
                "SELECT DISTINCT m.chunk FROM manifests AS m"
                " JOIN leases AS l ON m.tenant = l.tenant"
                " AND m.job = l.job AND m.generation = l.generation"):
            held.add(chunk)
        return held

    # -- stored state helpers ----------------------------------------------

    @staticmethod
    def _stored_manifest(db, tenant, job, generation):
        rows = db.execute(
            "SELECT target, position, chunk FROM manifests"
            " WHERE tenant = ? AND job = ? AND generation = ?"
            " ORDER BY target, position",
            (tenant, job, generation)).fetchall()
        targets = [row[0] for row in db.execute(
            "SELECT target FROM targets"
            " WHERE tenant = ? AND job = ? AND generation = ?",
            (tenant, job, generation))]
        manifest = {target: [] for target in targets}
        for target, _position, chunk in rows:
            manifest.setdefault(target, []).append(chunk)
        sizes = ArtifactStore._sizes(db, {chunk for _t, _p, chunk in rows})
        return {target: tuple((chunk, sizes[chunk]) for chunk in chunks)
                for target, chunks in manifest.items()}

    def _precheck_new_job(self, tenant, job):
        with self._transaction() as db:
            row = db.execute(
                "SELECT 1 FROM current WHERE tenant = ? AND job = ?",
                (tenant, job)).fetchone()
            if row is None:
                count = db.execute("SELECT COUNT(*) FROM current").fetchone()[0]
                if count >= _MAX_JOBS:
                    raise ArtifactConflict(
                        "store already holds %d published jobs" % _MAX_JOBS)

    # -- work space ---------------------------------------------------------

    @staticmethod
    def _drop_stale_generations(db):
        """Forget manifest generations no current version or lease points at.

        Their chunk rows survive, so an interrupted publish can still reuse
        the staged bytes; only bookkeeping is reclaimed.
        """
        db.execute(
            "DELETE FROM manifests WHERE NOT EXISTS ("
            " SELECT 1 FROM current WHERE current.tenant = manifests.tenant"
            " AND current.job = manifests.job"
            " AND current.generation = manifests.generation) AND NOT EXISTS ("
            " SELECT 1 FROM leases WHERE leases.tenant = manifests.tenant"
            " AND leases.job = manifests.job"
            " AND leases.generation = manifests.generation)")
        db.execute(
            "DELETE FROM targets WHERE NOT EXISTS ("
            " SELECT 1 FROM current WHERE current.tenant = targets.tenant"
            " AND current.job = targets.job"
            " AND current.generation = targets.generation) AND NOT EXISTS ("
            " SELECT 1 FROM leases WHERE leases.tenant = targets.tenant"
            " AND leases.job = targets.job"
            " AND leases.generation = targets.generation)")

    def _clean_work_space(self, keep):
        """Drop chunk files and rows no version, lease or this publish needs.

        ``keep`` are the digests the publish in progress is using; they are
        retained even when nothing references them yet so a failed or
        interrupted attempt can be retried without re-reading blocks.
        """
        active = set(keep)
        with self._transaction() as db:
            self._drop_stale_generations(db)
            for (chunk,) in db.execute(
                    "SELECT DISTINCT m.chunk FROM manifests AS m"
                    " JOIN current AS c ON m.tenant = c.tenant"
                    " AND m.job = c.job AND m.generation = c.generation"):
                active.add(chunk)
            for (chunk,) in db.execute(
                    "SELECT DISTINCT m.chunk FROM manifests AS m"
                    " JOIN leases AS l ON m.tenant = l.tenant"
                    " AND m.job = l.job AND m.generation = l.generation"):
                active.add(chunk)
            stored = [row[0] for row in db.execute("SELECT digest FROM chunks")]
            dead = [digest for digest in stored if digest not in active]
            for start in range(0, len(dead), 500):
                batch = dead[start:start + 500]
                marks = ",".join("?" for _ in batch)
                db.execute("DELETE FROM chunks WHERE digest IN (%s)" % marks,
                           batch)
        for digest in dead:
            try:
                os.unlink(self._chunk_path(digest))
            except FileNotFoundError:
                pass
        # Remove chunk files that never got a row (a crash between the file
        # write and the insert) and stale temp files.
        try:
            names = os.listdir(self._chunk_dir)
        except FileNotFoundError:
            names = []
        keep_files = self._stored_digests()
        for name in names:
            if name not in keep_files:
                try:
                    os.unlink(os.path.join(self._chunk_dir, name))
                except FileNotFoundError:
                    pass
        for name in os.listdir(self._tmp_dir):
            try:
                os.unlink(os.path.join(self._tmp_dir, name))
            except FileNotFoundError:
                pass

    def _stored_digests(self):
        db = _connect(self._path)
        try:
            return {row[0] for row in db.execute("SELECT digest FROM chunks")}
        finally:
            db.close()

    # -- publish serialisation ---------------------------------------------

    def _acquire_publish(self):
        path = os.path.join(self._directory, "publish.lock")
        fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            os.close(fd)
            raise ArtifactBusy("another publish is in progress")
        return fd

    @staticmethod
    def _release_publish(fd):
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)
