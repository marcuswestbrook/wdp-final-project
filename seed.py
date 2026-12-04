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
    totals = Counter()
    for key, value in samples(count):
        node, (status, _) = cluster.put(key, value)
        if status not in (200, 201):
            raise RuntimeError(f"PUT {key!r} on {node.node_id} returned HTTP {status}")
        totals[node.node_id] += 1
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
        seed(ClusterClient(HashRing.from_config(args.config)), args.count)
    except (NodeUnavailable, OSError, RuntimeError, ValueError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
