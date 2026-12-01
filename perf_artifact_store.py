"""Scale check for artifact_store.py under a 64 MiB address-space limit.

Three 56 MiB artifacts are published to one job.  Each version shares the
first 16 MiB (256 sixty-four-KiB blocks) with the others and adds 640 fresh
64 KiB blocks.  The store's capacity is 64 MiB, so only one version's distinct
blocks fit the steady-state budget even though the directory temporarily holds
two versions' blocks while a publish stages the next one.

Each publish is sampled when ``read_block`` hands over its last missing block
and again after it returns.  A third version with a deliberately wrong
whole-artifact fingerprint is attempted in between; it must fail and leave
version 2 readable, and its staged blocks are then reused by the real third
publish without going back to source.

Samples sum the logical size of every regular file under the dedicated
directory (chunk files, database, WAL, SHM, lock), counting a shared
``(device, inode)`` once.  Each stays within 104 MiB.  Two full read-backs hash
every 64 KiB segment and must match the artifact digest.

Run this script directly; the accompanying test enforces the limits.
"""

import hashlib
import os
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from artifact_store import ArtifactMismatch, ArtifactStore

CAPACITY = 64 * 1024 * 1024
BLOCK = 64 * 1024
SHARED = 256          # 16 MiB shared across every version
UNIQUE = 640          # 40 MiB unique per version
LIMIT = 104 * 1024 * 1024
VERSIONS = 3


def block_bytes(seed):
    """One deterministic 64 KiB block for ``seed``."""
    raw = seed.encode("ascii")
    return (raw * (BLOCK // len(raw) + 2))[:BLOCK]


def digest_of(seed):
    return hashlib.sha256(block_bytes(seed)).hexdigest()


def shared_seed(index):
    return "shared-%d" % index


def unique_seed(version, index):
    return "v%d-%d" % (version, index)


def chunk_list(version):
    rows = [(digest_of(shared_seed(i)), BLOCK) for i in range(SHARED)]
    rows += [(digest_of(unique_seed(version, i)), BLOCK)
             for i in range(UNIQUE)]
    return tuple(rows)


def artifact_digest(version):
    whole = hashlib.sha256()
    for i in range(SHARED):
        whole.update(block_bytes(shared_seed(i)))
    for i in range(UNIQUE):
        whole.update(block_bytes(unique_seed(version, i)))
    return whole.hexdigest()


def directory_bytes(path):
    seen = set()
    total = 0
    for root, _dirs, files in os.walk(path):
        for name in files:
            full = os.path.join(root, name)
            stat = os.stat(full, follow_symlinks=False)
            key = (stat.st_dev, stat.st_ino)
            if key in seen:
                continue
            seen.add(key)
            total += stat.st_size
    return total


class Source:
    """Serve every shared block and every version's unique blocks."""

    def __init__(self):
        self._seeds = {}
        for i in range(SHARED):
            self._seeds[digest_of(shared_seed(i))] = shared_seed(i)
        for v in range(1, VERSIONS + 1):
            for i in range(UNIQUE):
                self._seeds[digest_of(unique_seed(v, i))] = \
                    unique_seed(v, i)

    def read(self, digest, size):
        return block_bytes(self._seeds[digest])


def missing_count(version):
    """Distinct digests a publish from ``version - 1`` requests from source.

    Version 1 has nothing to reuse.  Every later version keeps the shared
    prefix from the current version (a lease pins it even if version 2 is
    replaced while version 3 stages), so only its unique blocks are fetched.
    """
    return SHARED + UNIQUE if version == 1 else UNIQUE


def read_back(store, version):
    lease, opened, prints = store.open_current("tenant", "job")
    assert opened == version, (opened, version)
    digest = hashlib.sha256()
    offset = 0
    while True:
        piece = store.read(lease, "package", offset, BLOCK)
        if not piece:
            break
        digest.update(piece)
        offset += len(piece)
    store.close(lease)
    assert digest.hexdigest() == prints["package"], version
    return digest.hexdigest()


def main():
    start = time.monotonic()
    folder = tempfile.TemporaryDirectory()
    directory = os.path.join(folder.name, "artifacts")
    source = Source()
    store = ArtifactStore(directory, CAPACITY)
    samples = {}

    def publish(version, fingerprints, manifest):
        # The last block a publish requests is its 896th callback (shared
        # blocks are already current).  Sample once, just before that block is
        # staged, then once more after the publish returns.
        expected = missing_count(version)
        state = {"n": 0}

        def read_block(digest, size):
            state["n"] += 1
            if state["n"] == expected:
                samples[("last", version)] = directory_bytes(directory)
            return source.read(digest, size)

        result = store.publish("tenant", "job", version, fingerprints,
                               manifest, read_block)
        return result

    # Version 1.
    assert publish(1, {"package": artifact_digest(1)},
                   {"package": chunk_list(1)}) == 1
    samples[("after", 1)] = directory_bytes(directory)

    # Version 2.
    assert publish(2, {"package": artifact_digest(2)},
                   {"package": chunk_list(2)}) == 2
    samples[("after", 2)] = directory_bytes(directory)

    # Full read-back of version 2.
    digest2 = read_back(store, 2)

    # Correct third-version blocks but a wrong whole fingerprint must fail and
    # leave version 2 readable.
    wrong = hashlib.sha256(b"not the artifact").hexdigest()
    try:
        publish(3, {"package": wrong}, {"package": chunk_list(3)})
    except ArtifactMismatch as exc:
        assert exc.target == "package" and exc.digest is None
    else:
        raise AssertionError("wrong whole-artifact fingerprint was accepted")
    samples[("after_bad", 3)] = directory_bytes(directory)
    assert read_back(store, 2) == digest2

    # The real third version reuses the blocks staged by the failed attempt.
    assert publish(3, {"package": artifact_digest(3)},
                   {"package": chunk_list(3)}) == 3
    samples[("after", 3)] = directory_bytes(directory)

    digest3 = read_back(store, 3)

    elapsed = time.monotonic() - start
    peak = max(samples.values())
    assert peak <= LIMIT, samples
    assert digest2 == artifact_digest(2)
    assert digest3 == artifact_digest(3)
    print({
        "elapsed": round(elapsed, 3),
        "delivered": 2 * (SHARED + UNIQUE) * BLOCK,
        "max_files": peak,
        "digest": digest3,
        "samples": len(samples),
    })
    folder.cleanup()


if __name__ == "__main__":
    main()
