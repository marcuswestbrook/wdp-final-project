"""Kill a primary during replicated traffic, then restart and rebuild it."""

from contextlib import ExitStack
from itertools import count, islice
import sys

from client import ClusterClient, NodeUnavailable, print_outcome
from demos.cluster import ROOT, running_process
from rebuild import rebuild
from ring import HashRing


def check(label, outcome, expected, *, fallback=False, value=None):
    print(label)
    print_outcome(outcome)
    if outcome.status != expected or outcome.fallback != fallback:
        raise RuntimeError(f"{label}: expected {expected}, fallback={fallback}")
    if value is not None and outcome.attempts[-1].body.get("value") != value:
        raise RuntimeError(f"{label}: returned the wrong value")


def main():
    try:
        ring = HashRing.from_config(ROOT / "nodes_3.json")
        cluster = ClusterClient(ring)
        victim = ring.nodes[0]
        candidates = (f"failover-{number}" for number in count())
        keys = list(islice((key for key in candidates if ring.primary(key) == victim), 6))
        with ExitStack() as stack:
            processes = {node: stack.enter_context(running_process(node)) for node in ring.nodes}
            for key in keys[:3]:
                check(f"PUT {key}", cluster.put(key, key), "OK")

            processes[victim].kill()
            processes[victim].wait(timeout=5)
            print(f"Killed {victim.node_id} (PID {processes[victim].pid})")
            for existing, new in zip(keys[:3], keys[3:]):
                check(f"GET {existing}", cluster.get(existing), "DEGRADED",
                      fallback=True, value=existing)
                check(f"PUT {new}", cluster.put(new, new), "DEGRADED")
                check(f"GET {new}", cluster.get(new), "DEGRADED", fallback=True, value=new)

            # A restarted node is empty, so it starts in recovery mode: it answers
            # key reads with 503 and the client keeps falling back to the replica.
            stack.enter_context(running_process(victim, "--recovering"))
            check(f"GET {keys[0]} while {victim.node_id} recovers", cluster.get(keys[0]),
                  "DEGRADED", fallback=True, value=keys[0])
            rebuild(cluster, victim.node_id)
            for key in keys:
                check(f"GET {key} after rebuild", cluster.get(key), "OK", value=key)
            print("Verified failover and rebuild.")
    except (NodeUnavailable, OSError, RuntimeError, ValueError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
