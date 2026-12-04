"""Copy keys whose primary changes when a fourth node joins."""

import argparse
import sys

from client import ClusterClient, NodeUnavailable
from ring import HashRing


def migrate(old, new):
    if old.replicas != 1 or new.replicas != 1:
        raise ValueError("this migration script requires one copy per key")
    old_nodes, new_nodes = set(old.ring.nodes), set(new.ring.nodes)
    if len(old_nodes) != 3 or len(new_nodes) != 4 or not old_nodes < new_nodes:
        raise ValueError("the new config must add one node to the three existing nodes")
    if len({(node.host, node.port) for node in new_nodes}) != len(new_nodes):
        raise ValueError("each node must have a separate HTTP address")
    joining_node = next(iter(new_nodes - old_nodes))
    destination = new.client_for(joining_node)
    destination.list_keys()
    keys = set()
    for node in old.ring.nodes:
        keys.update(old.client_for(node).list_keys())

    copied = already_present = 0
    for key in sorted(keys):
        source_node = old.ring.primary(key)
        target_node = new.ring.primary(key)
        source = old.client_for(source_node)
        status, body = source.get(key)
        if status != 200 or not isinstance(body, dict) or not isinstance(body.get("value"), str):
            raise RuntimeError(f"cannot read {key!r} from its old primary {source_node.node_id} (HTTP {status})")
        print(f"{key!r}: {source_node.node_id} -> {target_node.node_id}")
        if source_node == target_node:
            continue

        status, existing = destination.get(key)
        if status == 200:
            if existing != body:
                raise RuntimeError(f"{target_node.node_id} already holds a different value for {key!r}")
            already_present += 1
            continue
        if status != 404:
            raise RuntimeError(f"cannot copy {key!r} to {target_node.node_id} (destination GET returned HTTP {status})")
        status, _ = destination.put(key, body["value"])
        if status not in (200, 201) or destination.get(key) != (200, body):
            raise RuntimeError(f"could not verify the copy of {key!r} on {target_node.node_id}")
        copied += 1
    stayed = len(keys) - copied - already_present
    print(f"{len(keys)} keys checked, {stayed} stayed, {copied} copied, {already_present} already present")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--old", default="nodes_3.json", help="three-node config")
    parser.add_argument("--new", default="nodes_4.json", help="four-node config")
    args = parser.parse_args(argv)
    try:
        migrate(ClusterClient(HashRing.from_config(args.old), replicas=1),
                ClusterClient(HashRing.from_config(args.new), replicas=1))
    except (NodeUnavailable, OSError, RuntimeError, ValueError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
