"""Write deterministic sample keys through the cluster client."""

import argparse
from collections import Counter
import sys

from client import ClusterClient, NodeUnavailable
from ring import HashRing


def samples(count):
    for number in range(count):
        yield f"key-{number}", f"value-{number}"


def seed(cluster, count):
    if cluster.replicas != 1:
        raise ValueError("this seed script requires one copy per key")
    totals = Counter()
    for key, value in samples(count):
        attempt, = cluster.put(key, value).attempts
        if attempt.status not in (200, 201):
            detail = attempt.error or f"HTTP {attempt.status}"
            raise RuntimeError(f"PUT {key!r} on {attempt.node.node_id} failed ({detail})")
        totals[attempt.node.node_id] += 1
    for node in cluster.ring.nodes:
        print(f"{node.node_id}: {totals[node.node_id]} seeded")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default="nodes_3.json")
    parser.add_argument("--count", type=int, default=300)
    args = parser.parse_args(argv)
    if args.count < 1:
        parser.error("--count must be positive")
    try:
        seed(ClusterClient(HashRing.from_config(args.config), replicas=1), args.count)
    except (NodeUnavailable, OSError, RuntimeError, ValueError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
