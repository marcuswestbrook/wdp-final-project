from pathlib import Path
import unittest

from ring import HashRing, Node, RING_SIZE, hash_position


ROOT = Path(__file__).resolve().parents[1]


class RingTests(unittest.TestCase):
    def setUp(self):
        self.old = HashRing.from_config(ROOT / "nodes_3.json")
        self.new = HashRing.from_config(ROOT / "nodes_4.json")

    def test_stable_sha1_position(self):
        self.assertEqual(hash_position("abc"), 0xa9993e364706816aba3e25717850c26c9cd0d89d)
        self.assertEqual(hash_position("café"), 0xf424452a9673918c6f09b0cdd35b20be8e6ae7d7)

    def test_node_position_is_inclusive_and_owners_wrap(self):
        first, second, last = self.old.nodes
        position = hash_position(last.node_id)
        self.assertEqual(self.old.owners_at(position, 3), [last, first, second])
        self.assertEqual(self.old.owners_at(position + 1), [first])
        self.assertEqual(self.old.owners_at(0), [first])

    def test_routing_uses_id_and_ignores_input_order(self):
        changed = HashRing(Node(node.node_id, "localhost", node.port + 100)
                           for node in reversed(self.old.nodes))
        for key in ("name", "café", "a/b"):
            self.assertEqual(changed.primary(key).node_id, self.old.primary(key).node_id)

    def test_fourth_node_takes_only_its_slice(self):
        retained = moved = 0
        for number in range(300):
            key = f"key-{number}"
            old_owner = self.old.primary(key)
            new_owner = self.new.primary(key)
            if new_owner == old_owner:
                retained += 1
            else:
                self.assertEqual(new_owner.node_id, "kv-node-4")
                moved += 1
        self.assertGreater(retained, 0)
        self.assertGreater(moved, 0)

    def test_report_shares_cover_ring(self):
        rows = list(self.old.report())
        self.assertAlmostEqual(sum(share for _, _, share in rows), 1)
        previous = hash_position(rows[-1][0].node_id) - RING_SIZE
        for node, position, share in rows:
            current = hash_position(node.node_id)
            self.assertAlmostEqual(position, current / RING_SIZE)
            self.assertAlmostEqual(share, (current - previous) / RING_SIZE)
            previous = current
        single = HashRing(self.old.nodes[:1])
        self.assertEqual(list(single.report())[0][2], 1)

    def test_invalid_membership_and_owner_count(self):
        with self.assertRaises(ValueError):
            HashRing([])
        with self.assertRaises(ValueError):
            HashRing([self.old.nodes[0]] * 2)
        for count in (0, 4):
            with self.subTest(count=count), self.assertRaises(ValueError):
                self.old.owners("key", count)


if __name__ == "__main__":
    unittest.main()
