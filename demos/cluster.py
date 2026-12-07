"""Run a four-node migration demo using separate server processes."""

import argparse
from contextlib import ExitStack, contextmanager
from pathlib import Path
import subprocess
import sys
import tempfile
import time

from client import ClusterClient, NodeUnavailable
from migrate import migrate
from ring import HashRing
from seed import samples, seed


ROOT = Path(__file__).resolve().parents[1]


@contextmanager
def running_process(node, *extra_args):
    if node.host != "127.0.0.1":
        raise ValueError("the demo server binds to 127.0.0.1")
    with tempfile.TemporaryFile() as startup_log:
        process = subprocess.Popen(
            [sys.executable, str(ROOT / "server.py"), "--port", str(node.port), "--quiet",
             *extra_args],
            stdout=startup_log,
        )
        try:
            deadline = time.monotonic() + 5
            expected = f"Listening on http://{node.host}:{node.port}".encode("ascii")
            while time.monotonic() < deadline:
                if process.poll() is not None:
                    raise RuntimeError(f"{node.node_id} exited with status {process.returncode}")
                startup_log.seek(0)
                if startup_log.readline().strip() == expected:
                    break
                time.sleep(0.05)
            else:
                raise RuntimeError(f"{node.node_id} did not start within five seconds")
            print(f"Started {node.node_id} on {node.host}:{node.port} (PID {process.pid})")
            yield process
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--count", type=int, default=300)
    parser.add_argument("--replicas", type=int, choices=(1, 2), default=1,
                        help="copies per key (default: 1; use 2 for the A-tier cluster)")
    args = parser.parse_args(argv)
    if args.count < 1:
        parser.error("--count must be positive")

    old = ClusterClient(HashRing.from_config(ROOT / "nodes_3.json"), replicas=args.replicas)
    new = ClusterClient(HashRing.from_config(ROOT / "nodes_4.json"), replicas=args.replicas)
    joining_node, = set(new.ring.nodes) - set(old.ring.nodes)
    try:
        with ExitStack() as processes:
            for node in old.ring.nodes:
                processes.enter_context(running_process(node))
            seed(old, args.count)
            processes.enter_context(running_process(joining_node))
            migrate(old, new)

            expected_new_keys = set()
            for key, value in samples(args.count):
                outcome = new.get(key)
                attempt = outcome.attempts[-1]
                if outcome.status != "OK" or attempt.body != {"key": key, "value": value}:
                    raise RuntimeError(f"four-node read failed for {key!r} on {attempt.node.node_id}")
                for owner in new.ring.owners(key, args.replicas):
                    status, body = new.client_for(owner).get(key)
                    if (status, body) != (200, {"key": key, "value": value}):
                        raise RuntimeError(f"{owner.node_id} is missing its copy of {key!r}")
                if joining_node in new.ring.owners(key, args.replicas):
                    expected_new_keys.add(key)
            if set(new.client_for(joining_node).list_keys()) != expected_new_keys:
                raise RuntimeError("the fourth node does not contain exactly its assigned keys")
            print(f"Verified all {args.count} values, and every copy on its owners, "
                  f"through the four-node ring.")
    except (NodeUnavailable, OSError, RuntimeError, ValueError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
