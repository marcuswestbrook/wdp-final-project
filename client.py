import argparse
import http.client
import json
import socket
import sys
from urllib.parse import quote

from ring import HashRing


class NodeUnavailable(Exception):
    """The server did not provide a valid response."""


class NodeClient:
    def __init__(self, host, port, timeout=2.0):
        self.host, self.port, self.timeout = host, port, timeout

    def request(self, method, key, value=None):
        return self._request_path(method, "/" + quote(key, safe=""), value)

    def _request_path(self, method, path, value=None):
        body = None if value is None else value.encode("utf-8")
        connection = http.client.HTTPConnection(self.host, self.port,
                                                timeout=self.timeout)
        try:
            connection.request(method, path, body=body)
            response = connection.getresponse()
            raw = response.read()
            return response.status, json.loads(raw.decode("utf-8")) if raw else None
        except socket.timeout as exc:
            raise NodeUnavailable("%s:%d timed out; operation outcome may be unknown"
                                  % (self.host, self.port)) from exc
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


class ClusterClient:
    def __init__(self, ring, timeout=2.0):
        self.ring = ring
        self._clients = {node: NodeClient(node.host, node.port, timeout)
                         for node in ring.nodes}

    def client_for(self, node):
        return self._clients[node]

    def put(self, key, value):
        node = self.ring.primary(key)
        return node, self.client_for(node).put(key, value)

    def get(self, key):
        node = self.ring.primary(key)
        return node, self.client_for(node).get(key)

    def delete(self, key):
        node = self.ring.primary(key)
        return node, self.client_for(node).delete(key)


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
    commands = parser.add_subparsers(dest="command", required=True)
    for command in ("put", "get", "delete"):
        sub = commands.add_parser(command)
        sub.add_argument("key")
        if command == "put":
            sub.add_argument("value")
    args = parser.parse_args(argv)
    node = None
    try:
        command_args = (args.key, args.value) if args.command == "put" else (args.key,)
        if args.config is not None:
            client = ClusterClient(HashRing.from_config(args.config))
            node, (status, body) = getattr(client, args.command)(*command_args)
        else:
            client = NodeClient(*args.node)
            status, body = getattr(client, args.command)(*command_args)
    except (NodeUnavailable, OSError, ValueError) as exc:
        print("Error: %s" % exc, file=sys.stderr)
        return 1
    print("HTTP %d" % status)
    if node is not None:
        print(f"Node: {node.node_id} ({node.host}:{node.port})")
    if body is not None:
        print(json.dumps(body, ensure_ascii=False))
    return 0 if 200 <= status < 300 else 1


if __name__ == "__main__":
    sys.exit(main())
