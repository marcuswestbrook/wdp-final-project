"""Send PUT, GET, and DELETE to one node (--node) or route them through a cluster (--config)."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
import http.client
import json
import socket
import sys
from urllib.parse import quote

from ring import HashRing, Node


class NodeUnavailable(Exception):
    """The server did not provide a valid response."""

    def __init__(self, message, *, timed_out=False):
        super().__init__(message)
        self.timed_out = timed_out


@dataclass(frozen=True)
class Attempt:
    node: Node
    status: int | None = None
    body: dict | None = None
    error: str | None = None
    timed_out: bool = False


@dataclass(frozen=True)
class Outcome:
    status: str
    attempts: tuple[Attempt, ...]
    fallback: bool = False

    @property
    def exit_code(self):
        return {"OK": 0, "DEGRADED": 2}.get(self.status, 1)


class NodeClient:
    def __init__(self, host, port, timeout=2.0, repair=False):
        self.host, self.port, self.timeout = host, port, timeout
        # Repair clients may read from a node that is still recovering.
        self.headers = {"X-KV-Repair": "1"} if repair else {}

    def request(self, method, key, value=None):
        return self._request_path(method, "/" + quote(key, safe=""), value)

    def _request_path(self, method, path, value=None):
        body = None if value is None else value.encode("utf-8")
        connection = http.client.HTTPConnection(self.host, self.port,
                                                timeout=self.timeout)
        try:
            connection.request(method, path, body=body, headers=self.headers)
            response = connection.getresponse()
            raw = response.read()
            return response.status, json.loads(raw.decode("utf-8")) if raw else None
        except socket.timeout as exc:
            raise NodeUnavailable("%s:%d timed out; operation outcome may be unknown"
                                  % (self.host, self.port), timed_out=True) from exc
        except (OSError, http.client.HTTPException) as exc:
            raise NodeUnavailable("%s:%d unavailable: %s"
                                  % (self.host, self.port, exc)) from exc
        except (UnicodeDecodeError, ValueError) as exc:
            raise NodeUnavailable("server returned invalid JSON text") from exc
        finally:
            connection.close()

    def put(self, key, value):
        return self.request("PUT", key, value)

    def get(self, key):
        return self.request("GET", key)

    def delete(self, key):
        return self.request("DELETE", key)

    def list_keys(self):
        status, body = self._request_path("GET", "/_admin/keys")
        keys = body.get("keys") if isinstance(body, dict) else None
        if status != 200 or not isinstance(keys, list) or any(
                not isinstance(key, str) for key in keys):
            raise NodeUnavailable(f"{self.host}:{self.port} returned an invalid key listing (HTTP {status})")
        return keys

    def mark_ready(self):
        status, _ = self._request_path("POST", "/_admin/ready")
        if status != 200:
            raise NodeUnavailable(f"{self.host}:{self.port} did not leave recovery (HTTP {status})")


class ClusterClient:
    def __init__(self, ring, timeout=2.0, replicas=2):
        if replicas not in (1, 2) or replicas > len(ring.nodes):
            raise ValueError("replicas must be 1 or 2 and cannot exceed the node count")
        self.ring = ring
        self.replicas = replicas
        self.timeout = timeout
        self._clients = {node: NodeClient(node.host, node.port, timeout)
                         for node in ring.nodes}

    def client_for(self, node):
        return self._clients[node]

    def repair_client_for(self, node):
        return NodeClient(node.host, node.port, self.timeout, repair=True)

    def _attempt(self, node, method, key, value=None):
        try:
            status, body = self.client_for(node).request(method, key, value)
        except NodeUnavailable as exc:
            return Attempt(node, error=str(exc), timed_out=exc.timed_out)
        return Attempt(node, status, body)

    def _write(self, method, key, value=None):
        owners = self.ring.owners(key, self.replicas)
        with ThreadPoolExecutor(max_workers=len(owners)) as pool:
            pending = [pool.submit(self._attempt, node, method, key, value) for node in owners]
            attempts = tuple(future.result() for future in pending)
        statuses = [attempt.status for attempt in attempts]
        if method == "DELETE":
            if all(status == 404 for status in statuses):
                return Outcome("NOT_FOUND", attempts)
            if all(status in (204, 404) for status in statuses):
                return Outcome("OK", attempts)
            acknowledged = 204 in statuses
        else:
            if all(status in (200, 201) for status in statuses):
                return Outcome("OK", attempts)
            acknowledged = any(status in (200, 201) for status in statuses)
        return Outcome("DEGRADED" if acknowledged else "FAILED", attempts)

    def put(self, key, value):
        return self._write("PUT", key, value)

    def get(self, key):
        primary, *replicas = self.ring.owners(key, self.replicas)
        attempt = self._attempt(primary, "GET", key)
        attempts = [attempt]
        if replicas and (attempt.status is None or 500 <= attempt.status < 600):
            attempt = self._attempt(replicas[0], "GET", key)
            attempts.append(attempt)
        fallback = len(attempts) > 1
        if attempt.status == 200:
            status = "DEGRADED" if fallback else "OK"
        else:
            status = "NOT_FOUND" if attempt.status == 404 else "FAILED"
        return Outcome(status, tuple(attempts), fallback)

    def delete(self, key):
        return self._write("DELETE", key)


def print_outcome(outcome):
    print(f"Outcome: {outcome.status} (fallback read: {'yes' if outcome.fallback else 'no'})")
    for attempt in outcome.attempts:
        if attempt.status is None:
            reason = "TIMEOUT" if attempt.timed_out else "ERROR"
            print(f"{attempt.node.node_id}: {reason}: {attempt.error}")
        else:
            print(f"{attempt.node.node_id}: HTTP {attempt.status}")
            if attempt.body is not None:
                print(json.dumps(attempt.body, ensure_ascii=False))


def node_address(text):
    try:
        host, port_text = text.rsplit(":", 1)
        port = int(port_text)
        if not host or not 1 <= port <= 65535:
            raise ValueError
        return host, port
    except ValueError:
        raise argparse.ArgumentTypeError("node must be HOST:PORT with port 1–65535")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    membership = parser.add_mutually_exclusive_group()
    membership.add_argument("--node", type=node_address, default=("127.0.0.1", 7101))
    membership.add_argument("--config", help="route through the nodes in this membership JSON")
    parser.add_argument("--replicas", type=int, choices=(1, 2),
                        help="number of copies with --config (default: 2)")
    commands = parser.add_subparsers(dest="command", required=True)
    for command in ("put", "get", "delete"):
        sub = commands.add_parser(command)
        sub.add_argument("key")
        if command == "put":
            sub.add_argument("value")
    args = parser.parse_args(argv)
    if args.replicas is not None and args.config is None:
        parser.error("--replicas requires --config")
    try:
        command_args = (args.key, args.value) if args.command == "put" else (args.key,)
        if args.config is not None:
            client = ClusterClient(HashRing.from_config(args.config), replicas=args.replicas or 2)
            outcome = getattr(client, args.command)(*command_args)
            print_outcome(outcome)
            return outcome.exit_code
        else:
            client = NodeClient(*args.node)
            status, body = getattr(client, args.command)(*command_args)
    except (NodeUnavailable, OSError, ValueError) as exc:
        print("Error: %s" % exc, file=sys.stderr)
        return 1
    print("HTTP %d" % status)
    if body is not None:
        print(json.dumps(body, ensure_ascii=False))
    return 0 if 200 <= status < 300 else 1


if __name__ == "__main__":
    sys.exit(main())
