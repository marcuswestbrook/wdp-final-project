import argparse
import os
import sys
from http.server import ThreadingHTTPServer

from handler import KVHandler
from store import KeyValueStore


class NodeServer(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 128
    allow_reuse_address = os.name != "nt"


def make_server(port, store=None, quiet=False):
    server = NodeServer(("127.0.0.1", port), KVHandler)
    server.store = store if store is not None else KeyValueStore()
    server.quiet = quiet
    return server


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--quiet", action="store_true")
    args = parser.parse_args(argv)
    if not 1 <= args.port <= 65535:
        parser.error("port must be between 1 and 65535")
    try:
        server = make_server(args.port, quiet=args.quiet)
    except OSError as exc:
        print("Cannot start server: %s" % exc, file=sys.stderr)
        return 1
    print("Listening on http://127.0.0.1:%d" % server.server_port, flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
