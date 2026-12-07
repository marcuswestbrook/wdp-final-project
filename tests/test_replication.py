from contextlib import ExitStack, redirect_stdout
import io
from time import monotonic
import unittest
from unittest.mock import patch

from client import ClusterClient
from handler import KVHandler
from migrate import migrate
from rebuild import rebuild
from ring import HashRing, Node
from tests.support import running_node


class ReplicationTests(unittest.TestCase):
    def cluster(self, *delays, timeout=0.5, recovering=()):
        with ExitStack() as startup:
            nodes = {}
            for index, delay in enumerate(delays):
                stop = startup.enter_context(ExitStack())
                port = stop.enter_context(running_node(delay=delay,
                                                       recovering=index in recovering))
                nodes[Node(f"node-{index}", "127.0.0.1", port)] = stop
            self.addCleanup(startup.pop_all().close)
        return ClusterClient(HashRing(nodes), timeout=timeout), nodes

    def test_read_falls_back_after_primary_stops(self):
        cluster, nodes = self.cluster(0, 0)
        self.assertEqual(cluster.put("key", "value").status, "OK")
        nodes[cluster.ring.primary("key")].close()
        result = cluster.get("key")
        self.assertEqual(result.status, "DEGRADED")
        self.assertTrue(result.fallback)
        self.assertIsNone(result.attempts[0].status)
        self.assertIsNotNone(result.attempts[0].error)
        self.assertEqual(result.attempts[1].body, {"key": "key", "value": "value"})

    def test_one_acknowledgment_is_degraded_and_none_is_failed(self):
        cluster, nodes = self.cluster(0, 0)
        primary, replica = cluster.ring.owners("key", 2)
        nodes[primary].close()
        result = cluster.put("key", "value")
        self.assertEqual((result.status, result.exit_code), ("DEGRADED", 2))
        self.assertEqual([attempt.status for attempt in result.attempts], [None, 201])
        result = cluster.delete("key")
        self.assertEqual(result.status, "DEGRADED")
        self.assertEqual(cluster.client_for(replica).get("key")[0], 404)
        nodes[replica].close()
        result = cluster.put("key", "value")
        self.assertEqual((result.status, result.exit_code), ("FAILED", 1))
        self.assertEqual([attempt.status for attempt in result.attempts], [None, None])

    def test_two_delayed_nodes_time_out_in_parallel(self):
        cluster, _ = self.cluster(2, 2, timeout=0.5)
        start = monotonic()
        result = cluster.put("key", "value")
        elapsed = monotonic() - start
        self.assertEqual(result.status, "FAILED")
        self.assertTrue(all(attempt.timed_out for attempt in result.attempts))
        self.assertLess(elapsed, 0.95)

    def test_read_falls_back_when_primary_times_out(self):
        cluster, nodes = self.cluster(2, 0)
        slow = next(iter(nodes))
        key = next(f"key-{i}" for i in range(100) if cluster.ring.primary(f"key-{i}") == slow)
        replica = cluster.ring.owners(key, 2)[1]
        cluster.client_for(replica).put(key, "value")
        result = cluster.get(key)
        self.assertEqual(result.status, "DEGRADED")
        self.assertTrue(result.fallback)
        self.assertTrue(result.attempts[0].timed_out)
        self.assertEqual(result.attempts[1].body["value"], "value")

    def test_read_falls_back_on_primary_server_error(self):
        cluster, _ = self.cluster(0, 0)
        self.assertEqual(cluster.put("key", "value").status, "OK")
        primary = cluster.ring.primary("key")
        normal_get = KVHandler.do_GET

        def get_with_error(handler):
            if handler.server.server_port == primary.port:
                handler.send_json(503, {"error": "unavailable"})
            else:
                normal_get(handler)

        with patch.object(KVHandler, "do_GET", get_with_error):
            result = cluster.get("key")
        self.assertEqual(result.status, "DEGRADED")
        self.assertTrue(result.fallback)
        self.assertEqual([attempt.status for attempt in result.attempts], [503, 200])

    def test_primary_404_is_final_and_rebuild_restores_both_roles(self):
        cluster, _ = self.cluster(0, 0, 0)
        target = cluster.ring.nodes[0]
        keys_by_role = {}
        for number in range(100):
            key = f"key-{number}"
            owners = cluster.ring.owners(key, 2)
            if target in owners:
                keys_by_role.setdefault(owners.index(target), key)
        self.assertEqual(set(keys_by_role), {0, 1})
        for key in keys_by_role.values():
            other, = (node for node in cluster.ring.owners(key, 2) if node != target)
            self.assertEqual(cluster.client_for(other).put(key, "value")[0], 201)
        result = cluster.get(keys_by_role[0])
        self.assertEqual(result.status, "NOT_FOUND")
        self.assertFalse(result.fallback)
        self.assertEqual(len(result.attempts), 1)
        with redirect_stdout(io.StringIO()):
            self.assertEqual(rebuild(cluster, target.node_id), 2)
            self.assertEqual(rebuild(cluster, target.node_id), 0)
        for key in keys_by_role.values():
            self.assertEqual(cluster.client_for(target).get(key)[1]["value"], "value")
            self.assertEqual(cluster.delete(key).status, "OK")
            self.assertEqual(cluster.delete(key).status, "NOT_FOUND")

    def test_recovering_primary_falls_back_until_rebuilt(self):
        cluster, _ = self.cluster(0, 0, 0, recovering={0})
        target = next(node for node in cluster.ring.nodes if node.node_id == "node-0")
        key = next(f"key-{i}" for i in range(200) if cluster.ring.primary(f"key-{i}") == target)
        replica = cluster.ring.owners(key, 2)[1]
        self.assertEqual(cluster.client_for(replica).put(key, "value")[0], 201)
        result = cluster.get(key)
        self.assertEqual(result.status, "DEGRADED")
        self.assertTrue(result.fallback)
        self.assertEqual([attempt.status for attempt in result.attempts], [503, 200])
        with redirect_stdout(io.StringIO()):
            self.assertEqual(rebuild(cluster, target.node_id), 1)
        result = cluster.get(key)
        self.assertEqual((result.status, result.fallback), ("OK", False))


class MigrationTests(unittest.TestCase):
    def run_migration(self, copies):
        with ExitStack() as stack:
            nodes = [Node(f"node-{i}", "127.0.0.1", stack.enter_context(running_node()))
                     for i in range(4)]
            old = ClusterClient(HashRing(nodes[:3]), replicas=copies)
            new = ClusterClient(HashRing(nodes), replicas=copies)
            joining = nodes[3]
            keys = [f"key-{i}" for i in range(200)]
            for key in keys:
                self.assertEqual(old.put(key, key).status, "OK")
            with redirect_stdout(io.StringIO()) as output:
                copied = migrate(old, new)
            expected = {key for key in keys if joining in new.ring.owners(key, copies)}
            self.assertTrue(expected)
            self.assertEqual(copied, len(expected))
            self.assertEqual(set(new.client_for(joining).list_keys()), expected)
            for key in keys:
                result = new.get(key)
                self.assertEqual((result.status, result.attempts[-1].body["value"]), ("OK", key))
                for owner in new.ring.owners(key, copies):
                    self.assertEqual(new.client_for(owner).get(key)[0], 200)
            self.assertIn("Before", output.getvalue())
            with redirect_stdout(io.StringIO()):
                self.assertEqual(migrate(old, new), 0)

    def test_migration_with_one_copy(self):
        self.run_migration(1)

    def test_migration_moves_primary_and_replica_copies(self):
        self.run_migration(2)

    def test_migration_stops_when_old_copies_disagree(self):
        with ExitStack() as stack:
            nodes = [Node(f"node-{i}", "127.0.0.1", stack.enter_context(running_node()))
                     for i in range(4)]
            old = ClusterClient(HashRing(nodes[:3]))
            new = ClusterClient(HashRing(nodes))
            primary, replica = old.ring.owners("key", 2)
            old.client_for(primary).put("key", "new")
            old.client_for(replica).put("key", "old")
            with redirect_stdout(io.StringIO()), self.assertRaisesRegex(RuntimeError, "disagree"):
                migrate(old, new)
