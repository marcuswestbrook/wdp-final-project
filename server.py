"""Run one key-value storage node over HTTP."""

import argparse
import math
import os
import sys
import threading
from http.server import ThreadingHTTPServer

from handler import KVHandler
from store import KeyValueStore


class NodeServer(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 128
    allow_reuse_address = os.name != "nt"


def make_server(port, store=None, quiet=False, delay=0, recovering=False):
    server = NodeServer(("127.0.0.1", port), KVHandler)
    server.store = store if store is not None else KeyValueStore()
    server.quiet = quiet
    server.delay = delay
    # While set, key reads return 503 so clients fall back to the replica.
    server.recovering = threading.Event()
    if recovering:
        server.recovering.set()
    return server


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--quiet", action="store_true")
    parser.add_argument("--delay", type=float, default=0, metavar="SECONDS",
                        help="delay each request before processing it")
    parser.add_argument("--recovering", action="store_true",
                        help="restarting after a failure: answer key reads with 503 until "
                             "rebuild.py repopulates this node")
    args = parser.parse_args(argv)
    if not 1 <= args.port <= 65535:
        parser.error("port must be between 1 and 65535")
    if not math.isfinite(args.delay) or args.delay < 0:
        parser.error("delay must be a finite, nonnegative number")
    try:
        server = make_server(args.port, quiet=args.quiet, delay=args.delay,
                             recovering=args.recovering)
    except OSError as exc:
        print("Cannot start server: %s" % exc, file=sys.stderr)
        return 1
    print("Listening on http://127.0.0.1:%d" % server.server_port, flush=True)
    if args.recovering:
        print("Recovering: key reads return 503 until rebuild.py finishes", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
