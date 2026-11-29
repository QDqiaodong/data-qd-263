"""Scale check for recovery.py: 2048 domains, 24000 checkpoints, 2000 jobs.

Two synthetic catalogs are built before timing starts.  The topology mirrors
the acceptance story:

* 47 maintenance domains are drained together.
* Each ordinary job's main chain ends in a blob with a single online replica
  on that job's private domain; 1999 jobs also share a full checkpoint whose
  only online replica lives on one shared domain.
* Every ordinary job keeps a backup chain that starts at another full
  checkpoint and uses only multi-replica blobs, so losing the private or the
  shared domain forces a chain switch rather than a failure.
* One critical job has two online replicas of its starting full, but every
  chain reaching the target generation depends on a last-hop blob with a
  single online replica on its own private domain.  The first judgement must
  therefore refuse on that domain.  The second catalog adds one replica on
  another online domain, after which the drain is approved and the
  maintenance driver runs exactly once.

Run under a 192 MiB address-space limit; standard library only.
"""

import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from recovery import approve_drain, recovery_recipe

N_DRAIN = 47
N_JOBS = 2000
CRITICAL = N_JOBS - 1
SHARED_DOMAIN = "gshared"
DRAIN_DOMAINS = tuple("u%04d" % k for k in range(N_DRAIN))


def _robust_locations(j):
    """Two private domains, never the job's own last-hop domain."""
    return ("g%04d" % ((j + 1) % CRITICAL),
            "g%04d" % ((j + 2) % CRITICAL))


def _job_identity(j):
    if j == CRITICAL:
        return "crit", "job", "crit"
    return "w%04d" % j, "job", "j%04d" % j


def build_catalog(extra_critical_replica=False):
    domains = list(DRAIN_DOMAINS)
    domains.extend("g%04d" % k for k in range(N_JOBS))
    domains.append(SHARED_DOMAIN)
    domains = tuple(domains)

    blobs = []
    checkpoints = []

    # The full object shared by every ordinary job's main chain: one online
    # replica (gshared) plus one drained copy.
    blobs.append(("f0-shared", 1, (SHARED_DOMAIN, "u0000")))

    for j in range(N_JOBS):
        _tenant, _job, prefix = _job_identity(j)
        private = "g%04d" % j
        critical = j == CRITICAL

        def add_blob(name, size, locations):
            blobs.append((prefix + "-" + name, size, tuple(locations)))

        def blob_name(name):
            return prefix + "-" + name

        if critical:
            # Two online failure-domain replicas for the starting full.
            add_blob("f0", 1, ("g1998", "g1997"))
            robust = ("g1996", "g1995")
            # Backup-only continuation generations; the main chain ignores
            # these checkpoints entirely after the drain.
            for gen in range(1, 5):
                add_blob("p%d" % gen, 1, ("u%04d" % (5 + gen),))
            # Main-chain increments stay online on robust domains; only the
            # last hop is fragile on the critical job's private domain.
            for gen in range(5, 11):
                add_blob("i%d" % gen, 1, robust)
            add_blob("f7", 4, robust)          # readable full, dead continuation
            add_blob("f10", 2, ("u0020",))
            add_blob("big", 6, ("u0021",))     # gen-11 full, drain only
            last_locs = (private, "u0004")
            if extra_critical_replica:
                last_locs = ("g1998", private, "u0004")
            add_blob("i11", 1, last_locs)
        else:
            add_blob("f0", 1, (SHARED_DOMAIN, "u0000"))
            robust = _robust_locations(j)
            for gen in range(1, 5):
                add_blob("p%d" % gen, 1, robust)
            for gen in range(5, 11):
                add_blob("i%d" % gen, 1, robust)
            add_blob("f7", 4, robust)
            add_blob("f10", 2, robust)
            # The standalone gen-11 full is drain-only: after the drain the
            # backup must start at the gen-7 full and apply increments.
            add_blob("big", 6, ("u0030",))
            add_blob("i11", 1, (private, "u0001"))
            # Robust second gen-11 increment: the backup chain can finish
            # even when the main last hop's private domain has failed.
            add_blob("i11b", 1, robust)

        gen11 = [("inc11", prefix + "-c10", (blob_name("i11"),))]
        if not critical:
            gen11.append(
                ("inc11b", prefix + "-c10", (blob_name("i11b"),)))
        gen11.append(("bigfull", None, (blob_name("big"),)))
        variants_by_gen = {
            0: [("full", None, (blob_name("f0"),))],
            1: [("inc", prefix + "-c0", (blob_name("p1"),))],
            2: [("inc", prefix + "-c1", (blob_name("p2"),))],
            3: [("inc", prefix + "-c2", (blob_name("p3"),))],
            4: [("inc", prefix + "-c3", (blob_name("p4"),))],
            # Main chain jumps straight from gen 0 to gen 5.
            5: [("inc", prefix + "-c0", (blob_name("i5"),))],
            6: [("inc", prefix + "-c5", (blob_name("i6"),))],
            7: [("inc", prefix + "-c6", (blob_name("i7"),)),
                ("full7", None, (blob_name("f7"),))],
            8: [("inc", prefix + "-c7", (blob_name("i8"),))],
            9: [("inc", prefix + "-c8", (blob_name("i9"),))],
            10: [("inc", prefix + "-c9", (blob_name("i10"),)),
                 ("full10", None, (blob_name("f10"),))],
            11: gen11,
        }
        tenant, job, _prefix = _job_identity(j)
        for gen in range(12):
            checkpoints.append(
                (prefix + "-c%d" % gen, tenant, job, gen,
                 variants_by_gen[gen]))

    requirements = []
    for j in range(N_JOBS):
        tenant, job, _prefix = _job_identity(j)
        # 13 bytes admits both the 8-byte main chain and the 13-byte backup.
        requirements.append((tenant, job, 11, 8, 13))
    return domains, tuple(blobs), tuple(checkpoints), tuple(requirements)


def main():
    # Both catalogs exist before the clock starts.
    domains, blobs_a, checkpoints, requirements = build_catalog(False)
    _domains_b, blobs_b, _checkpoints_b, _requirements_b = build_catalog(True)
    driver_calls = []

    start = time.monotonic()
    first = approve_drain(domains, blobs_a, checkpoints, requirements,
                          DRAIN_DOMAINS, lambda planned: driver_calls.append(planned))
    second = approve_drain(domains, blobs_b, checkpoints, requirements,
                           DRAIN_DOMAINS, lambda planned: driver_calls.append(planned))
    elapsed = time.monotonic() - start

    # Delivered read lists after representative extra failures.
    offline_private = DRAIN_DOMAINS + ("g0000",)
    ordinary_spot = recovery_recipe(
        domains, blobs_b, checkpoints,
        ("w0000", "job", 11, 8, 13), offline_private)
    offline_shared = DRAIN_DOMAINS + (SHARED_DOMAIN,)
    shared_spot = recovery_recipe(
        domains, blobs_b, checkpoints,
        ("w0000", "job", 11, 8, 13), offline_shared)
    critical_spot = recovery_recipe(
        domains, blobs_b, checkpoints,
        ("crit", "job", 11, 8, 13), DRAIN_DOMAINS + ("g1999",))

    assert first == (False, ("g1999", "crit", "job")), first
    assert second == (True, None), second
    assert driver_calls == [DRAIN_DOMAINS], driver_calls
    # Both ordinary failures abandon the shared main chain and restart at a
    # later generation's full recipe before the final increment.
    assert ordinary_spot[0] == 11
    assert ordinary_spot[2][0][1] == "full10"
    assert [step[1] for step in ordinary_spot[2]][-1] == "inc11b"
    assert shared_spot[0] == 11
    assert shared_spot[2][0][1] == "full10"
    assert [step[1] for step in shared_spot[2]][-1] == "inc11"
    # The critical job still reaches its target generation on its own
    # checkpoint ids after the private-domain failure.
    assert critical_spot[0] == 11
    assert critical_spot[2][0][0].startswith("crit-c")

    print({
        "first": first,
        "second": second,
        "driver_calls": len(driver_calls),
        "elapsed": round(elapsed, 3),
        "ordinary_spot": (ordinary_spot[0], ordinary_spot[1],
                          len(ordinary_spot[2]),
                          ordinary_spot[2][0][1]),
        "shared_spot": (shared_spot[0], shared_spot[1], len(shared_spot[2]),
                        shared_spot[2][0][1]),
        "critical_spot": (critical_spot[0], critical_spot[1],
                          len(critical_spot[2]),
                          critical_spot[2][0][0]),
    })


if __name__ == "__main__":
    main()
