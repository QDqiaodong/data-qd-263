"""Durable, capacity-bounded spool for masked build output.

A shared build executor emits standard output and diagnostics in chunks and
the forwarding side ships them to the remote log system.  The log rules hide
literal byte sequences before anything leaves the machine, and when the
forwarder disconnects a local relay must hold on to every byte it has not
confirmed yet.  Many tenants share one relay directory.

:class:`LogSpool` is a disk relay opened from one dedicated directory by the
producing side and the forwarding side independently.  Each registered
channel is one ``(tenant, job, channel)`` log stream.  Writers append raw
bytes at an explicit offset; readers pull the safe, masked prefix and
acknowledge it.

Masking
-------
Every occurrence of any masking literal is replaced byte for byte with
``b'*'``.  Matches are computed over the *raw* bytes, so they may cross an
``append`` boundary and may overlap each other, and masking never changes an
offset.  A channel with ``N`` bytes written and longest literal length ``L``
(``1`` when there are no literals) can be read up to the exclusive end
``max(0, N - L + 1)`` until it is final, after which everything up to ``N``
is safe: a literal that starts anywhere in the safe prefix can no longer
grow, so its mask is already complete.

Capacity
--------
The whole spool holds ``capacity`` bytes, counted as the sum over channels of
written-end minus confirmed-offset.  Delivered-but-unconfirmed, masked-but-
unpulled and waiting-for-input bytes all occupy the quota; only an
acknowledgement releases space.  Instances opening the same directory share
one consistent view, and concurrent writers can never overshoot the
remaining quota.

Durability
----------
All bookkeeping and raw bytes live in a SQLite database inside the
directory, and every mutating call runs in one immediate transaction.  A call
that returns has committed, so it survives an immediate process exit and is
visible to a freshly opened instance.  A call that raises changes nothing.
"""

import hashlib
import os
import sqlite3
import threading

__all__ = [
    "LogSpool",
    "SpoolConflict",
    "SpoolFull",
]

_MAX_CAPACITY = 256 * 1024 * 1024
_MAX_STREAMS = 512
_MAX_PATTERNS = 16
_MAX_PATTERN_BYTES = 64
_MAX_NAME = 128
_MAX_APPEND = 65536
_MAX_PULL = 65536
_MAX_OFFSET = 2**48 - 1

_SCHEMA_VERSION = 1


class SpoolConflict(RuntimeError):
    """A state change was refused, or a request disagreed with stored state."""


class SpoolFull(RuntimeError):
    """The append would exceed the spool's capacity."""


_LOCKS = {}
_LOCKS_GUARD = threading.Lock()


def _directory_lock(path):
    with _LOCKS_GUARD:
        lock = _LOCKS.get(path)
        if lock is None:
            lock = threading.Lock()
            _LOCKS[path] = lock
        return lock


# ---------------------------------------------------------------------------
# Validation helpers
# ---------------------------------------------------------------------------

def _is_int(value):
    # Booleans are ints in Python; offsets and lengths must not accept them.
    return type(value) is int


def _check_name(value, label):
    if not isinstance(value, str) or not 1 <= len(value) <= _MAX_NAME:
        raise ValueError("%s must be a string of 1..%d characters"
                         % (label, _MAX_NAME))
    return value


def _check_offset(value, label):
    if not _is_int(value) or not 0 <= value <= _MAX_OFFSET:
        raise ValueError("%s must be an integer in [0, 2**48-1]" % label)
    return value


def _check_patterns(patterns):
    if isinstance(patterns, (bytes, bytearray, str)) or not hasattr(
            patterns, "__iter__"):
        raise ValueError("patterns must be an iterable of bytes literals")
    raw = list(patterns)
    if len(raw) > _MAX_PATTERNS:
        raise ValueError("patterns must contain at most %d literals"
                         % _MAX_PATTERNS)
    checked = set()
    for item in raw:
        if not isinstance(item, bytes):
            raise ValueError("each pattern must be a bytes literal")
        if not 1 <= len(item) <= _MAX_PATTERN_BYTES:
            raise ValueError("each pattern must be 1..%d bytes"
                             % _MAX_PATTERN_BYTES)
        checked.add(item)
    if len(checked) != len(raw):
        raise ValueError("patterns must be distinct")
    # Rules are order-independent; normalise so a re-registration in any
    # order counts as the same rule set.
    return tuple(sorted(checked))


def _check_stream_tuple(stream):
    if type(stream) is not tuple or len(stream) != 3:
        raise ValueError("stream must be a (tenant, job, channel) tuple")
    for part in stream:
        if not isinstance(part, str):
            raise ValueError("stream identifiers must be strings")
    return stream


def _encode_patterns(patterns):
    return "\n".join(p.hex() for p in patterns)


def _decode_patterns(text):
    return tuple(bytes.fromhex(part) for part in text.split("\n") if part)


# ---------------------------------------------------------------------------
# SQLite plumbing
# ---------------------------------------------------------------------------

class _Transaction:
    """One immediate, guarded SQLite transaction with process-local locking."""

    def __init__(self, path, lock):
        self._path = path
        self._lock = lock
        self._db = None

    def __enter__(self):
        self._lock.acquire()
        try:
            db = sqlite3.connect(self._path, timeout=60.0,
                                 isolation_level=None)
            db.execute("PRAGMA busy_timeout = 60000")
            db.execute("PRAGMA synchronous = NORMAL")
            db.execute("PRAGMA mmap_size = 0")
            db.execute("PRAGMA cache_size = -2048")
            db.execute("BEGIN IMMEDIATE")
            self._db = db
        except BaseException:
            if self._db is not None:
                self._db.close()
                self._db = None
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
            self._lock.release()
        return False


# ---------------------------------------------------------------------------
# Masking over a raw window
# ---------------------------------------------------------------------------

def _mask_window(raw, window_start, patterns, mask_start, mask_end):
    """Mask ``raw`` covering ``[window_start, window_start+len(raw))``.

    Returns the masked bytes for the absolute range
    ``[mask_start, mask_end)``.  The caller guarantees the window is wide
    enough that every match overlapping that range lies fully inside it, so
    a match is located once with ``bytes.find`` and turned into a run of
    ``b'*'`` without scanning every byte from Python.
    """
    a = mask_start - window_start
    b = mask_end - window_start
    result = bytearray(raw[a:b])
    if not patterns:
        return bytes(result)
    width = len(result)
    for pattern in patterns:
        size = len(pattern)
        index = raw.find(pattern)
        while index != -1:
            left = index - a
            right = index + size - a
            lo = left if left > 0 else 0
            hi = right if right < width else width
            if hi > lo:
                result[lo:hi] = b"*" * (hi - lo)
            index = raw.find(pattern, index + 1)
    return bytes(result)


# ---------------------------------------------------------------------------
# LogSpool
# ---------------------------------------------------------------------------

class LogSpool:
    """Disk-backed, masked relay shared by producers and the forwarder."""

    def __init__(self, directory, capacity):
        if not _is_int(capacity) or not 1 <= capacity <= _MAX_CAPACITY:
            raise ValueError("capacity must be an integer between 1 and %d"
                             % _MAX_CAPACITY)
        if not isinstance(directory, (str, bytes, os.PathLike)):
            raise ValueError("directory must be a filesystem path")
        path = os.fsdecode(os.path.abspath(os.fspath(directory)))
        self._directory = path
        self._path = os.path.join(path, "spool.sqlite3")
        self._lock = _directory_lock(self._path)
        os.makedirs(path, exist_ok=True)
        self._enable_wal()
        with _Transaction(self._path, self._lock) as db:
            db.execute("""CREATE TABLE IF NOT EXISTS meta (
                key TEXT PRIMARY KEY, value INTEGER NOT NULL)""")
            db.execute("""CREATE TABLE IF NOT EXISTS channels (
                tenant TEXT NOT NULL, job TEXT NOT NULL, channel TEXT NOT NULL,
                patterns TEXT NOT NULL,
                written INTEGER NOT NULL,
                confirmed INTEGER NOT NULL,
                delivered INTEGER NOT NULL,
                closed INTEGER NOT NULL,
                last_offset INTEGER NOT NULL,
                last_length INTEGER NOT NULL,
                last_digest TEXT NOT NULL,
                last_final INTEGER NOT NULL,
                PRIMARY KEY (tenant, job, channel))""")
            db.execute("""CREATE TABLE IF NOT EXISTS segments (
                tenant TEXT NOT NULL, job TEXT NOT NULL, channel TEXT NOT NULL,
                offset INTEGER NOT NULL, length INTEGER NOT NULL,
                data BLOB NOT NULL,
                PRIMARY KEY (tenant, job, channel, offset))""")
            row = db.execute(
                "SELECT value FROM meta WHERE key = 'capacity'").fetchone()
            if row is None:
                db.execute("INSERT INTO meta VALUES ('capacity', ?)", (capacity,))
                db.execute("INSERT INTO meta VALUES ('version', ?)",
                           (_SCHEMA_VERSION,))
            elif row[0] != capacity:
                raise SpoolConflict(
                    "spool already exists with capacity %d" % row[0])
        self._capacity = capacity

    def _enable_wal(self):
        # WAL is a persistent property of the database file; set it once on
        # the first open.  A concurrent writer may briefly hold the lock, in
        # which case the existing mode (already WAL) is left alone.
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

    # -- channels -----------------------------------------------------------

    def open_stream(self, tenant, job, channel, patterns):
        """Register a log channel and return its ``(tenant, job, channel)`` id."""
        _check_name(tenant, "tenant")
        _check_name(job, "job")
        _check_name(channel, "channel")
        checked = _check_patterns(patterns)
        encoded = _encode_patterns(checked)
        key = (tenant, job, channel)
        with self._transaction() as db:
            row = db.execute(
                "SELECT patterns FROM channels WHERE tenant = ? AND job = ?"
                " AND channel = ?", key).fetchone()
            if row is not None:
                if row[0] != encoded:
                    raise SpoolConflict(
                        "channel already exists with different rules")
                return key
            count = db.execute("SELECT COUNT(*) FROM channels").fetchone()[0]
            if count >= _MAX_STREAMS:
                raise SpoolConflict(
                    "spool already holds %d channels" % _MAX_STREAMS)
            db.execute("""INSERT INTO channels (tenant, job, channel, patterns,
                written, confirmed, delivered, closed, last_offset,
                last_length, last_digest, last_final)
                VALUES (?, ?, ?, ?, 0, 0, 0, 0, -1, 0, '', 0)""",
                key + (encoded,))
            return key

    # -- producer -----------------------------------------------------------

    def append(self, stream, offset, data, *, final=False):
        """Append ``data`` at the raw ``offset`` of ``stream``; return its end.

        Repeating the most recent successful append with the same offset,
        length, SHA-256 and ``final`` returns the same end offset again, even
        after it was acknowledged or the channel was closed.
        """
        if not isinstance(data, (bytes, bytearray)):
            raise ValueError("data must be a bytes literal")
        data = bytes(data)
        if len(data) > _MAX_APPEND:
            raise ValueError("data must be at most %d bytes" % _MAX_APPEND)
        _check_offset(offset, "offset")
        if not isinstance(final, bool):
            raise ValueError("final must be a boolean")
        if not data and not final:
            raise ValueError("only a final append may be empty")
        _check_stream_tuple(stream)
        digest = hashlib.sha256(data).hexdigest()
        length = len(data)

        with self._transaction() as db:
            row = self._fetch(db, stream)  # raises KeyError when unknown
            (raw_patterns, written, confirmed, delivered, closed,
             last_offset, last_length, last_digest, last_final) = row

            # Retry of the most recent successful append: idempotent, whether
            # or not it was acknowledged or the channel was closed afterwards.
            if (last_offset >= 0 and offset == last_offset
                    and length == last_length and digest == last_digest
                    and final == bool(last_final)):
                return offset + length

            if closed:
                raise SpoolConflict("channel is already final")
            if offset != written:
                raise SpoolConflict(
                    "append must start at the current end (%d)" % written)
            new_end = offset + length
            if new_end > _MAX_OFFSET:
                raise SpoolConflict("append would pass the maximum offset")
            if length:
                used = db.execute(
                    "SELECT COALESCE(SUM(written - confirmed), 0)"
                    " FROM channels").fetchone()[0]
                free = self._capacity - used
                if length > free:
                    raise SpoolFull(
                        "append of %d bytes exceeds %d free bytes"
                        % (length, free))
                db.execute("""INSERT INTO segments
                    (tenant, job, channel, offset, length, data)
                    VALUES (?, ?, ?, ?, ?, ?)""",
                    stream + (offset, length, sqlite3.Binary(data)))
            db.execute("""UPDATE channels SET written = ?, closed = ?,
                last_offset = ?, last_length = ?, last_digest = ?, last_final = ?
                WHERE tenant = ? AND job = ? AND channel = ?""",
                (new_end, 1 if final else 0, offset, length, digest,
                 1 if final else 0) + stream)
            return new_end

    # -- forwarder ----------------------------------------------------------

    def pull(self, stream, max_bytes):
        """Return up to ``max_bytes`` safe masked bytes after the confirmed offset."""
        if not _is_int(max_bytes) or not 1 <= max_bytes <= _MAX_PULL:
            raise ValueError("max_bytes must be an integer in [1, %d]"
                             % _MAX_PULL)
        _check_stream_tuple(stream)

        with self._transaction() as db:
            row = self._fetch(db, stream)
            raw_patterns, written, confirmed, delivered, closed = row[:5]
            if confirmed >= written:
                return None
            patterns = _decode_patterns(raw_patterns)
            safe_end = self._safe_end(written, patterns, closed)
            end = min(written, confirmed + max_bytes, safe_end)
            if end <= confirmed:
                return None
            data = self._masked_range(db, stream, patterns, closed,
                                      confirmed, end, written)
            if end > delivered:
                db.execute("""UPDATE channels SET delivered = ?
                    WHERE tenant = ? AND job = ? AND channel = ?""",
                    (end,) + stream)
            return (confirmed, data)

    def ack(self, stream, next_offset):
        """Confirm the delivered prefix through ``next_offset``; return the offset."""
        _check_offset(next_offset, "next_offset")
        _check_stream_tuple(stream)

        with self._transaction() as db:
            row = self._fetch(db, stream)
            raw_patterns, written, confirmed, delivered, closed = row[:5]
            if next_offset <= confirmed:
                return confirmed
            if next_offset > delivered:
                raise SpoolConflict(
                    "cannot confirm past the delivered end (%d)" % delivered)
            db.execute("""UPDATE channels SET confirmed = ?
                WHERE tenant = ? AND job = ? AND channel = ?""",
                (next_offset,) + stream)
            patterns = _decode_patterns(raw_patterns)
            self._trim(db, stream, patterns, next_offset)
            return next_offset

    # -- internals ----------------------------------------------------------

    @staticmethod
    def _safe_end(written, patterns, closed):
        if closed:
            return written
        longest = max((len(p) for p in patterns), default=1)
        return max(0, written - longest + 1)

    @staticmethod
    def _fetch(db, stream):
        row = db.execute("""SELECT patterns, written, confirmed, delivered,
            closed, last_offset, last_length, last_digest, last_final
            FROM channels WHERE tenant = ? AND job = ? AND channel = ?""",
            stream).fetchone()
        if row is None:
            raise KeyError(stream)
        return row

    @staticmethod
    def _trim(db, stream, patterns, confirmed):
        # Discard raw data that can no longer influence any future match,
        # keeping just enough left context for literals straddling ``confirmed``.
        longest = max((len(p) for p in patterns), default=1)
        keep_before = max(0, confirmed - (longest - 1))
        db.execute("""DELETE FROM segments
            WHERE tenant = ? AND job = ? AND channel = ? AND offset + length <= ?""",
            stream + (keep_before,))

    def _masked_range(self, db, stream, patterns, closed, start, end, written):
        if not patterns:
            raw = self._load_window(db, stream, start, end)
            return raw
        longest = max(len(p) for p in patterns)
        window_start = max(0, start - (longest - 1))
        window_end = min(written, end + longest)
        raw = self._load_window(db, stream, window_start, window_end)
        # ``end`` never passes the safe end (the caller bounds it), so every
        # literal starting inside the returned range is complete and cannot
        # grow into more bytes later; masking it now is final.
        return _mask_window(raw, window_start, patterns, start, end)

    def _load_window(self, db, stream, start, end):
        parts = []
        cursor = start
        rows = db.execute("""SELECT offset, data FROM segments
            WHERE tenant = ? AND job = ? AND channel = ?
              AND offset < ? AND offset + length > ?
            ORDER BY offset""", stream + (end, start))
        for offset, data in rows:
            data = bytes(data)
            if offset > cursor:
                raise SpoolConflict("stored content has a gap")
            chunk = data[cursor - offset:]
            take = min(len(chunk), end - cursor)
            if take > 0:
                parts.append(chunk[:take])
                cursor += take
            if cursor >= end:
                break
        if cursor < end:
            raise SpoolConflict("stored content is incomplete")
        return b"".join(parts)
