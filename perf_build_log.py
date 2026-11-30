"""Scale check for build_log.py under a 96 MiB address-space limit.

Two rounds each write a full 128 MiB relay and drain it again, 64 KiB at a
time.  A masking literal straddles the 64 KiB append boundary, so both the
producer and the forwarder must join matches across chunk edges.  Every
delivered block is checked against the expected masked output and folded into
a running SHA-256.

After every fill and after every drain (four samples) the logical size of all
regular files in the dedicated directory -- database, WAL, SHM and anything
else -- is summed and must stay within 176 MiB.  The directory is never
cleared: the second round starts by reopening the relay and reuses the space
freed by the first round for a brand new channel.

Run this script directly; the accompanying test enforces the limits.
"""

import bisect
import hashlib
import os
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from build_log import LogSpool

CAPACITY = 128 * 1024 * 1024
BLOCK = 64 * 1024
MARKER = b"SECRET-MARKER-XYZ"
RULES = [MARKER]
LIMIT = 176 * 1024 * 1024
# Absolute raw byte at position p is (p*7+3) & 0xFF; it repeats every 256.
CYCLE = bytes((i * 7 + 3) & 0xFF for i in range(256))


def directory_bytes(path):
    total = 0
    for entry in os.scandir(path):
        if entry.is_file(follow_symlinks=False):
            total += entry.stat(follow_symlinks=False).st_size
    return total


def marker_positions(total):
    """Complete-marker start offsets, some straddling a 64 KiB block edge.

    Starts are kept at least one literal length apart so no two masking spans
    overlap; that keeps the shared expected-output computation unambiguous.
    """
    candidates = []
    step = 3 * BLOCK + 17
    pos = 500
    while pos + len(MARKER) <= total:
        candidates.append(pos)
        pos += step
    for edge in range(BLOCK, total, 8 * BLOCK):
        start = edge - 12  # starts 12 bytes before the edge and crosses it
        if 0 <= start and start + len(MARKER) <= total:
            candidates.append(start)
    positions = []
    for start in sorted(candidates):
        if not positions or start - positions[-1] >= len(MARKER):
            positions.append(start)
    return positions


def cycle_block(start, length):
    off = start % 256
    reps = (length + off) // 256 + 1
    return (CYCLE * reps)[off:off + length]


def inject(data, block_start, positions):
    """Overwrite the marker spans that fall inside this block."""
    data = bytearray(data)
    begin = block_start
    end = block_start + len(data)
    lo = bisect.bisect_left(positions, begin - len(MARKER) + 1)
    for pos in positions[lo:]:
        if pos >= end:
            break
        a = max(pos, begin)
        b = min(pos + len(MARKER), end)
        if b > a:
            data[a - begin:b - begin] = MARKER[a - pos:b - pos]
    return bytes(data)


def expected_block(offset, data, positions):
    expect = bytearray(data)
    end = offset + len(data)
    lo = bisect.bisect_left(positions, offset - len(MARKER) + 1)
    for pos in positions[lo:]:
        if pos >= end:
            break
        a = max(pos, offset)
        b = min(pos + len(MARKER), end)
        if b > a:
            expect[a - offset:b - offset] = b"*" * (b - a)
    return bytes(expect)


def fill(spool, stream, positions):
    produced = 0
    while produced < CAPACITY:
        raw = cycle_block(produced, BLOCK)
        raw = inject(raw, produced, positions)
        assert spool.append(stream, produced, raw) == produced + BLOCK
        produced += BLOCK
    assert spool.append(stream, produced, b"", final=True) == produced


def drain(spool, stream, positions, digest):
    delivered = 0
    while True:
        got = spool.pull(stream, BLOCK)
        if got is None:
            break
        offset, data = got
        assert offset == delivered
        assert data == expected_block(offset, cycle_block(offset, len(data)),
                                      positions), offset
        digest.update(data)
        delivered += len(data)
        assert spool.ack(stream, delivered) == delivered
    assert delivered == CAPACITY


def main():
    start = time.monotonic()
    folder = tempfile.TemporaryDirectory()
    directory = os.path.join(folder.name, "relay")
    samples = []
    digests = []

    spool = LogSpool(directory, CAPACITY)
    for round_no in range(2):
        if round_no == 1:
            # Reopen before the second round's reads, reusing freed capacity.
            spool = LogSpool(directory, CAPACITY)
        stream = spool.open_stream("tenant-%d" % round_no, "job", "stdout",
                                   RULES)
        positions = marker_positions(CAPACITY)
        fill(spool, stream, positions)
        samples.append(directory_bytes(directory))
        digest = hashlib.sha256()
        drain(spool, stream, positions, digest)
        digests.append(digest.hexdigest())
        samples.append(directory_bytes(directory))

    # A brand-new channel after the drains must still accept a write.
    fresh = spool.open_stream("fresh", "job", "stdout", [])
    assert spool.append(fresh, 0, b"ok") == 2

    elapsed = time.monotonic() - start
    assert digests[0] == digests[1]
    assert max(samples) <= LIMIT, samples
    print({
        "elapsed": round(elapsed, 3),
        "delivered": 2 * CAPACITY,
        "max_files": max(samples),
        "digest": digests[0],
    })
    folder.cleanup()


if __name__ == "__main__":
    main()
