"""Repopulate an empty returning node from the surviving owners."""

import argparse
import sys

from client import ClusterClient, NodeUnavailable
from ring import HashRing


def rebuild(cluster, target_id):
    if cluster.replicas != 2:
        raise ValueError("rebuild requires two configured copies per key")
    nodes = {node.node_id: node for node in cluster.ring.nodes}
    if target_id not in nodes:
        raise ValueError(f"unknown node ID {target_id!r}")
    target = nodes[target_id]
    inventories = {node: set(cluster.client_for(node).list_keys()) for node in nodes.values()}
    keys = set().union(*(keys for node, keys in inventories.items() if node != target))
    sources = {}
    for key in sorted(keys):
        owners = cluster.ring.owners(key, 2)
        if target in owners:
            other, = (node for node in owners if node != target)
            if key in inventories[other]:
                sources[key] = other

    if inventories[target] - sources.keys():
        raise RuntimeError(f"{target_id} contains keys with no surviving owner copy")
    destination = cluster.repair_client_for(target)
    copied = 0
    for key, other in sources.items():
        status, body = cluster.client_for(other).get(key)
        if status != 200 or not isinstance(body, dict) or not isinstance(body.get("value"), str):
            raise RuntimeError(f"cannot read {key!r} from {other.node_id} (HTTP {status})")
        if key in inventories[target]:
            if destination.get(key) != (200, body):
                raise RuntimeError(f"{target_id} already holds a different value for {key!r}")
            continue
        status, _ = destination.put(key, body["value"])
        if status not in (200, 201) or destination.get(key) != (200, body):
            raise RuntimeError(f"could not verify {key!r} on {target_id}")
        copied += 1
    destination.mark_ready()
    print(f"{target_id}: {copied} copied and verified, {len(sources) - copied} already present; "
          "now serving reads")
    return copied


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default="nodes_3.json")
    parser.add_argument("--node", required=True, help="ID of the returning node")
    args = parser.parse_args(argv)
    try:
        rebuild(ClusterClient(HashRing.from_config(args.config)), args.node)
    except (NodeUnavailable, OSError, RuntimeError, ValueError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
