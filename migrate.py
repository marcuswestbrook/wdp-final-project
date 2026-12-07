"""Copy only the keys whose owners change when a fourth node joins.

Works with one copy per key (B tier) or two (A tier). With two copies, a
joining node becomes the primary for some keys and the replica for others;
both kinds of copy are moved.
"""

import argparse
from collections import Counter
import sys

from client import ClusterClient, NodeUnavailable
from ring import HashRing


def names(nodes):
    return ", ".join(node.node_id for node in nodes)


def read_agreed_value(old, key, holders):
    """Read the key from every old owner that holds it; the copies must agree."""
    bodies = {}
    for node in holders:
        status, body = old.client_for(node).get(key)
        if status != 200 or not isinstance(body, dict) or not isinstance(body.get("value"), str):
            raise RuntimeError(f"cannot read {key!r} from its old owner {node.node_id} (HTTP {status})")
        bodies[node] = body
    if len({body["value"] for body in bodies.values()}) != 1:
        raise RuntimeError(f"old owners {names(holders)} disagree about {key!r}; repair it first")
    return next(iter(bodies.values()))


def print_summary(old, new, before, after):
    print()
    print(f"{'Node':<12} {'Before':>7} {'After':>7}")
    for node in new.ring.nodes:
        was = before[node] if node in old.ring.nodes else "-"
        print(f"{node.node_id:<12} {was:>7} {after[node]:>7}")


def migrate(old, new):
    if old.replicas != new.replicas:
        raise ValueError("both configs must use the same number of copies per key")
    copies = old.replicas
    old_nodes, new_nodes = set(old.ring.nodes), set(new.ring.nodes)
    if len(old_nodes) != 3 or len(new_nodes) != 4 or not old_nodes < new_nodes:
        raise ValueError("the new config must add one node to the three existing nodes")
    if len({(node.host, node.port) for node in new_nodes}) != len(new_nodes):
        raise ValueError("each node must have a separate HTTP address")
    joining_node, = new_nodes - old_nodes
    destination = new.client_for(joining_node)
    destination.list_keys()
    inventories = {node: set(old.client_for(node).list_keys()) for node in old.ring.nodes}
    keys = set().union(*inventories.values())

    before, after = Counter(), Counter()
    copied = already_present = 0
    for key in sorted(keys):
        old_owners = old.ring.owners(key, copies)
        new_owners = new.ring.owners(key, copies)
        holders = [node for node in old_owners if key in inventories[node]]
        if not holders:
            raise RuntimeError(f"{key!r} is stored only on nodes that do not own it")
        body = read_agreed_value(old, key, holders)
        before.update(old_owners)
        after.update(new_owners)
        print(f"{key!r}: [{names(old_owners)}] -> [{names(new_owners)}]")

        gained = set(new_owners) - set(old_owners)
        # Adding one node can only hand ranges to that node.
        if gained - {joining_node}:
            raise RuntimeError(f"unexpected new owner for {key!r}: {names(gained)}")
        if joining_node not in gained:
            continue

        status, existing = destination.get(key)
        if status == 200:
            if existing != body:
                raise RuntimeError(f"{joining_node.node_id} already holds a different value for {key!r}")
            already_present += 1
            continue
        if status != 404:
            raise RuntimeError(f"cannot copy {key!r} to {joining_node.node_id} (destination GET returned HTTP {status})")
        status, _ = destination.put(key, body["value"])
        if status not in (200, 201) or destination.get(key) != (200, body):
            raise RuntimeError(f"could not verify the copy of {key!r} on {joining_node.node_id}")
        copied += 1

    print_summary(old, new, before, after)
    stayed = len(keys) - copied - already_present
    print(f"\n{len(keys)} keys checked with {copies} cop{'y' if copies == 1 else 'ies'} each: "
          f"{stayed} stayed, {copied} copied to {joining_node.node_id}, {already_present} already present")
    return copied


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--old", default="nodes_3.json", help="three-node config")
    parser.add_argument("--new", default="nodes_4.json", help="four-node config")
    parser.add_argument("--replicas", type=int, choices=(1, 2), default=1,
                        help="copies per key in the running cluster (default: 1)")
    args = parser.parse_args(argv)
    try:
        migrate(ClusterClient(HashRing.from_config(args.old), replicas=args.replicas),
                ClusterClient(HashRing.from_config(args.new), replicas=args.replicas))
    except (NodeUnavailable, OSError, RuntimeError, ValueError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
