"""Route keys clockwise on a SHA-1 ring."""

import argparse
from bisect import bisect_left
from dataclasses import dataclass
import hashlib
import json
from pathlib import Path


RING_SIZE = 1 << 160


def hash_position(text):
    return int.from_bytes(hashlib.sha1(text.encode("utf-8")).digest(), "big")


@dataclass(frozen=True)
class Node:
    node_id: str
    host: str
    port: int


class HashRing:
    def __init__(self, nodes):
        nodes = tuple(nodes)
        if not nodes or len({node.node_id for node in nodes}) != len(nodes):
            raise ValueError("a ring needs at least one node and unique node IDs")
        entries = sorted((hash_position(node.node_id), node.node_id, node) for node in nodes)
        self._positions = tuple(position for position, _, _ in entries)
        self.nodes = tuple(node for _, _, node in entries)

    @classmethod
    def from_config(cls, path):
        config = json.loads(Path(path).read_text(encoding="utf-8"))
        if not isinstance(config, dict) or not isinstance(config.get("nodes"), list):
            raise ValueError("config must contain a nodes list")
        nodes = []
        for entry in config["nodes"]:
            if not isinstance(entry, dict):
                raise ValueError("each node must be an object")
            node_id, host, port = entry.get("id"), entry.get("host"), entry.get("port")
            if (not isinstance(node_id, str) or not node_id.strip()
                    or not isinstance(host, str) or not host.strip()
                    or type(port) is not int or not 1 <= port <= 65535):
                raise ValueError("each node needs a nonempty id and host and a port from 1 to 65535")
            nodes.append(Node(node_id, host, port))
        return cls(nodes)

    def owners_at(self, position, count=1):
        if not 1 <= count <= len(self.nodes):
            raise ValueError("owner count must be between one and the number of nodes")
        start = bisect_left(self._positions, position)
        return [self.nodes[(start + offset) % len(self.nodes)] for offset in range(count)]

    def owners(self, key, count=1):
        return self.owners_at(hash_position(key), count)

    def primary(self, key):
        return self.owners(key)[0]

    def report(self):
        for index, (position, node) in enumerate(zip(self._positions, self.nodes)):
            previous = self._positions[index - 1]
            if index == 0:
                previous -= RING_SIZE
            yield node, position / RING_SIZE, (position - previous) / RING_SIZE


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", action="store_true", required=True,
                        help="print node positions and ownership shares")
    parser.add_argument("--config", default=Path(__file__).with_name("nodes_3.json"),
                        help="membership JSON (defaults to nodes_3.json)")
    args = parser.parse_args(argv)
    try:
        ring = HashRing.from_config(args.config)
    except (OSError, ValueError) as exc:
        parser.error(str(exc))

    print(f"{'Node':<16} {'Position':>10} {'Share':>9}")
    for node, position, share in ring.report():
        print(f"{node.node_id:<16} {position:>10.4f} {share:>9.2%}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
