"""HTTP request handling for one key-value node."""

import json
import socket
import time
from http.server import BaseHTTPRequestHandler
from urllib.parse import unquote, urlsplit


class KVHandler(BaseHTTPRequestHandler):
    # Each request uses a new connection; rejected bodies cannot become requests.
    protocol_version = "HTTP/1.0"
    max_body_bytes = 1024 * 1024

    def setup(self):
        super().setup()
        self.connection.settimeout(5.0)

    def __getattr__(self, name):
        if name.startswith("do_"):
            return self.method_not_allowed
        raise AttributeError(name)

    def is_repair_request(self):
        return self.headers.get("X-KV-Repair") == "1"

    def method_not_allowed(self):
        self.pause()
        self.method_not_allowed_now()

    def pause(self):
        if self.server.delay:
            time.sleep(self.server.delay)

    def send_json(self, status, payload, headers=None):
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        try:
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            for name, value in (headers or {}).items():
                self.send_header(name, value)
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError, socket.timeout):
            # The client may disconnect before receiving the response.
            pass

    def read_key_or_error(self):
        try:
            path = urlsplit(self.path).path
            key = unquote(path[1:], encoding="utf-8", errors="strict")
        except (ValueError, UnicodeDecodeError):
            self.send_json(400, {"error": "invalid request path"})
            return None
        if not path.startswith("/") or not key:
            self.send_json(400, {"error": "missing key; use /<key>"})
            return None
        return key

    def read_body_or_error(self):
        if self.headers.get("Transfer-Encoding") is not None:
            self.send_json(400, {"error": "use Content-Length, not Transfer-Encoding"})
            return None
        lengths = self.headers.get_all("Content-Length", [])
        if len(lengths) != 1:
            self.send_json(400, {"error": "exactly one Content-Length is required"})
            return None
        text = lengths[0].strip()
        if not text.isascii() or not text.isdecimal():
            self.send_json(400, {"error": "Content-Length must be a positive integer"})
            return None
        if len(text) > 10:
            self.send_json(413, {"error": "value exceeds 1 MiB"})
            return None
        length = int(text)
        if length <= 0:
            self.send_json(400, {"error": "missing body; empty values are not accepted"})
            return None
        if length > self.max_body_bytes:
            self.send_json(413, {"error": "value exceeds 1 MiB"})
            return None
        try:
            raw = self.rfile.read(length)
            if len(raw) != length:
                self.send_json(400, {"error": "body shorter than Content-Length"})
                return None
            return raw.decode("utf-8")
        except (UnicodeDecodeError, socket.timeout):
            self.send_json(400, {"error": "body must be complete UTF-8 text"})
            return None

    def do_PUT(self):
        self.pause()
        key = self.read_key_or_error()
        if key is None:
            return
        value = self.read_body_or_error()
        if value is None:
            return
        created = self.server.store.put(key, value)
        self.send_json(201 if created else 200, {"key": key, "value": value})

    def do_GET(self):
        self.pause()
        if self.path.partition("?")[0] == "/_admin/keys":
            keys = sorted(self.server.store.keys())
            host, port = self.server.server_address
            self.send_json(200, {"node": f"{host}:{port}", "count": len(keys), "keys": keys,
                                 "recovering": self.server.recovering.is_set()})
            return
        key = self.read_key_or_error()
        if key is None:
            return
        if self.server.recovering.is_set() and not self.is_repair_request():
            # An empty restarted node must not answer 404 for keys its replica holds.
            self.send_json(503, {"error": "node is recovering; read from the replica"})
            return
        value = self.server.store.get(key)
        if value is None:
            self.send_json(404, {"error": "key not found"})
        else:
            self.send_json(200, {"key": key, "value": value})

    def do_POST(self):
        self.pause()
        if self.path.partition("?")[0] != "/_admin/ready":
            self.method_not_allowed_now()
            return
        self.server.recovering.clear()
        self.send_json(200, {"recovering": False})

    def method_not_allowed_now(self):
        self.send_json(405, {"error": "method not allowed"},
                       {"Allow": "GET, PUT, DELETE"})

    def do_DELETE(self):
        self.pause()
        key = self.read_key_or_error()
        if key is None:
            return
        if self.server.store.delete(key):
            try:
                self.send_response(204)
                self.end_headers()
            except (BrokenPipeError, ConnectionResetError, socket.timeout):
                pass
        else:
            self.send_json(404, {"error": "key not found"})

    def log_message(self, format, *args):
        if not getattr(self.server, "quiet", False):
            super().log_message(format, *args)
