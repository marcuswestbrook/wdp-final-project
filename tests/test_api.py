import http.client
import json
from pathlib import Path
import socket
import subprocess
import sys
import unittest

from client import NodeClient
from tests.support import running_node

ROOT = Path(__file__).resolve().parents[1]


class APITests(unittest.TestCase):
    def setUp(self):
        self.node = running_node()
        self.port = self.node.__enter__()
        self.addCleanup(self.node.__exit__, None, None, None)
        self.client = NodeClient("127.0.0.1", self.port)

    def raw(self, method, path, body=b"", headers=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=3)
        try:
            # Low-level calls deliberately do not add Content-Length.
            conn.putrequest(method, path)
            for key, value in (headers or {}).items():
                conn.putheader(key, value)
            conn.endheaders(body)
            response = conn.getresponse()
            return response.status, dict(response.getheaders()), response.read()
        finally:
            conn.close()

    def test_lifecycle(self):
        self.assertEqual(self.client.put("name", "Ada")[0], 201)
        self.assertEqual(self.client.put("name", "Grace")[0], 200)
        self.assertEqual(self.client.get("name"),
                         (200, {"key": "name", "value": "Grace"}))
        self.assertEqual(self.client.delete("name"), (204, None))
        self.assertEqual(self.client.get("name")[0], 404)
        self.assertEqual(self.client.delete("name")[0], 404)

    def test_missing_key(self):
        for method in ("GET", "PUT", "DELETE"):
            with self.subTest(method=method):
                self.assertEqual(self.raw(method, "/")[0], 400)

    def test_unsupported_methods(self):
        for method in ("POST", "FOO", "PATCH", "HEAD", "OPTIONS"):
            with self.subTest(method=method):
                status, headers, body = self.raw(method, "/name")
                self.assertEqual(status, 405)
                self.assertEqual(headers["Allow"], "GET, PUT, DELETE")
                if method == "HEAD":
                    self.assertEqual(body, b"")

    def test_bad_put_bodies_do_not_change_value(self):
        self.client.put("name", "Ada")
        cases = [({}, b""), ({"Content-Length": "0"}, b""),
                 ({"Content-Length": "nope"}, b""),
                 ({"Content-Length": "-1"}, b""),
                 ({"Content-Length": "1"}, b"\xff")]
        for headers, body in cases:
            with self.subTest(headers=headers, body=body):
                status, _, raw = self.raw("PUT", "/name", body, headers)
                self.assertEqual(status, 400)
                self.assertIn("error", json.loads(raw))
                self.assertEqual(self.client.get("name")[1]["value"], "Ada")

    def test_empty_put_from_high_level_client(self):
        self.assertEqual(self.client.put("name", "")[0], 400)

    def test_unicode_and_encoded_key(self):
        self.assertEqual(self.client.put("a/b ? café", "你好 Ada")[0], 201)
        self.assertEqual(self.client.get("a/b ? café")[1]["value"], "你好 Ada")
        status, headers, raw = self.raw("GET", "/a%2Fb%20%3F%20caf%C3%A9")
        self.assertEqual(status, 200)
        self.assertEqual(int(headers["Content-Length"]), len(raw))

    def test_query_is_not_part_of_key(self):
        self.client.put("name", "Ada")
        status, _, raw = self.raw("GET", "/name?unused=yes")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(raw)["key"], "name")

    def test_admin_keys_lists_current_keys(self):
        path = "/_admin/keys"
        status, _, raw = self.raw("GET", path)
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(raw)["keys"], [])
        self.client.put("z", "value")
        self.client.put("a/b", "another value")
        self.client.put("_admin/keys", "ordinary key")
        self.assertEqual(self.client.get("_admin/keys")[1]["value"], "ordinary key")
        self.client.delete("z")
        status, _, raw = self.raw("GET", path + "?unused=yes")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(raw), {
            "node": f"127.0.0.1:{self.port}", "count": 2, "keys": ["_admin/keys", "a/b"],
            "recovering": False,
        })

    def test_cli(self):
        for command, expected in [(["put", "name", "Ada"], 201),
                                  (["get", "name"], 200),
                                  (["delete", "name"], 204),
                                  (["get", "name"], 404)]:
            result = subprocess.run(
                [sys.executable, "client.py", "--node", "127.0.0.1:%d" % self.port]
                + command, cwd=ROOT, capture_output=True, text=True, timeout=10)
            self.assertIn("HTTP %d" % expected, result.stdout)
            self.assertEqual(result.returncode, 0 if expected < 400 else 1)

    def test_unavailable_cli_has_no_traceback(self):
        # Reserve an unlistening port so another test cannot claim it.
        with socket.socket() as reserved:
            reserved.bind(("127.0.0.1", 0))
            port = reserved.getsockname()[1]
            result = subprocess.run(
                [sys.executable, "client.py", "--node", "127.0.0.1:%d" % port,
                 "get", "name"], cwd=ROOT, capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 1)
        self.assertIn("Error:", result.stderr)
        self.assertNotIn("Traceback", result.stderr)


class RecoveringNodeTests(unittest.TestCase):
    def test_reads_return_503_until_marked_ready(self):
        with running_node(recovering=True) as port:
            client = NodeClient("127.0.0.1", port)
            repair = NodeClient("127.0.0.1", port, repair=True)
            self.assertEqual(client.put("name", "Ada")[0], 201)
            self.assertEqual(client.get("name")[0], 503)
            self.assertEqual(client.get("absent")[0], 503)
            self.assertEqual(repair.get("name"), (200, {"key": "name", "value": "Ada"}))
            self.assertEqual(client.list_keys(), ["name"])
            repair.mark_ready()
            self.assertEqual(client.get("name")[0], 200)
            self.assertEqual(client.get("absent")[0], 404)


if __name__ == "__main__":
    unittest.main()
