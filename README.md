# Distributed Key-Value Store — WDP Final Project

**TL;DR:** I chose **Project 2: Redis-Like Key-Value Server**: a Python HTTP service that stores text by key, then extended with automatic routing across multiple nodes and replication for node failures.

**Stage:** C, B, and A tiers complete.

## Program summary

A key identifies a value, such as `name` → `ada`. A command-line client sends PUT, GET, and DELETE requests to my Python server. The server owns an in-memory dictionary and returns meaningful HTTP status codes.

The project is built in three cumulative tiers, each adding to the one before:

| Tier | What it adds |
| --- | --- |
| C | One correct, thread-safe HTTP storage node and a CLI client. |
| B | Three nodes, automatic consistent-hash routing, and controlled migration when a fourth joins. |
| A | Two copies per key, replica reads during primary failure, and documented failure behavior. |

## Quick start for grading

**Requirements:** Python 3.10 or newer. There are no third-party packages to install. On Windows, run the commands as written with `py`. On Linux or macOS, replace `py` with `python3`.

**Before you start:**

- Run every command from the repository root (the folder containing this README). The `-m` commands import modules relative to it.
- The demos start their own servers on fixed ports 7101–7104. Stop any servers you started by hand (Ctrl+C) before running a demo, or it cannot bind those ports.
- The tests start their own servers on free ports and need no setup.

Run these in order. Steps 1, 2, and 4–6 each start and stop their own servers.

| Step | Command | Tier | What to look for |
| ---: | --- | --- | --- |
| 1 | `py -m unittest discover -s tests -p "test_*.py"` | C, B, A | `Ran 27 tests … OK`. Covers the status codes (201/200/404/204/405/400), the hash ring, failover, recovery, and migration. |
| 2 | `py -m tests.race_test` | C | `PASS` for 20 simultaneous writes to distinct keys and for 20 to one shared key, then `OVERALL: PASS` |
| 3 | Single node by hand (below) | C | `HTTP 201`, `HTTP 200`, `HTTP 204`, then `HTTP 404` |
| 4 | `py -m demos.cluster` | B | Three separate server processes, each key's old → new owner, a per-node before/after table, then `Verified all 300 values…`. Only `kv-node-2` loses keys, all of them to `kv-node-4`. |
| 5 | `py -m demos.cluster --replicas 2` | A | The same scale-out with two copies per key. `kv-node-4` gains both primary and replica copies. |
| 6 | `py -m demos.demo_failover` | A | `Killed kv-node-3` partway through. Later reads show `DEGRADED (fallback read: yes)` and writes show `DEGRADED`. After the restart, reads still fall back while the node recovers. Ends with `Verified failover and rebuild.` |

On Windows, step 6 takes about 20 seconds, because each request to the killed node waits out the two-second client timeout (see [A tier](#a-tier--replication-and-failover)).

**Step 3: single node by hand.** Start a server in one terminal:

```shell
py server.py --port 7101
```

In a second terminal, send the commands from the assignment. The client talks to `127.0.0.1:7101` unless you pass `--node HOST:PORT` or `--config`.

```shell
py client.py put name Ada
py client.py get name
py client.py delete name
py client.py get name
```

Stop the server with Ctrl+C before step 4.

**Written analyses:**

- [docs/hashing.md](docs/hashing.md): how the hashing ring works and why keys moved when the fourth node joined (B tier, 1 page)
- [docs/consistency.md](docs/consistency.md): consistency guarantees, the write-failure policy and why it was chosen, stale nodes, and both replicas down (A tier, 1–2 pages)

### Where each requirement is shown

| Requirement | Evidence |
| --- | --- |
| Port given on the command line | `server.py --port`, step 3 |
| PUT 201/200, GET 200/404, DELETE 204/404 | Step 3; `tests/test_api.py` (`test_lifecycle`) |
| 405 for an unsupported method, 400 for a missing key or body | `tests/test_api.py` (`test_unsupported_methods`, `test_missing_key`, `test_bad_put_bodies_do_not_change_value`) |
| Thread safety, with 20 or more simultaneous writes | Step 2, `tests/race_test.py` |
| Client script with all three commands | Step 3, `client.py` |
| Consistent hashing with a stable hash (SHA-1) | `ring.py`; `tests/test_ring.py`; `py ring.py --config nodes_3.json --report` |
| Node list from a config file; automatic routing | `nodes_3.json`, `nodes_4.json`; `client.py --config` |
| At least 3 nodes as separate processes | Steps 4–6 print each server's PID |
| Adding a 4th node moves only the affected keys | Step 4 (`migrate.py`); `docs/hashing.md` |
| Primary plus the next node clockwise as replica | `ring.owners(key, 2)`; step 5 |
| Replica fallback and a timeout on every request | Step 6; `tests/test_replication.py` |
| Writes to both owners and a chosen failure policy | `DEGRADED` outcomes in step 6; `docs/consistency.md` |
| Demo that kills a node mid-run | Step 6, `demos/demo_failover.py` |

## C tier — one reliable storage node

The C tier is a single server that works correctly on its own, including under concurrent clients. It is the foundation for the distributed tiers.

The CLI sends requests over HTTP. The handler validates them and calls the storage class. Request threads share the same dictionary, so storage operations use a lock.

```mermaid
flowchart TD
    C["CLI client"] --> H["HTTP request handler"]
    H --> V["Validate key and body"]
    V --> S["Shared store with lock"]
    S --> D["In-memory dictionary"]
    V --> E["HTTP error response"]
    D --> R["HTTP success response"]
```

### Files

| File | Purpose |
| --- | --- |
| `store.py` | Locked `put`, `get`, and `delete` operations on an in-memory dictionary. |
| `handler.py` | Parses requests, validates input, and translates results into HTTP responses. |
| `server.py` | Reads `--port`, creates the shared store, and starts a threaded server. |
| `client.py` | Direct-node HTTP calls, cluster routing, and the CLI commands. |
| `tests/test_api.py` | Checks the required status codes and input errors. |
| `tests/race_test.py` | Sends 20 simultaneous writes and verifies that none are lost. |

### Required HTTP behavior

| Request | Result |
| --- | --- |
| PUT a new key | 201 |
| PUT an existing key | 200 |
| GET an existing / absent key | 200 / 404 |
| DELETE an existing / absent key | 204 / 404 |
| Unsupported HTTP method | 405 |
| Missing key or PUT body | 400 |
| GET `/_admin/keys` | 200 with the node address, count, local keys, and recovery flag |
| POST `/_admin/ready` | 200; ends recovery mode (used by `rebuild.py`) |

The server stores UTF-8 strings up to 1 MiB and rejects empty PUT bodies. Successful PUT and GET requests return a JSON object with the key and value. Successful DELETE requests return an empty body. Data disappears when the server stops.

### Completed checklist

- [x] Locked dictionary shared by all request threads.
- [x] Validated PUT, GET, and DELETE operations.
- [x] 405 for unsupported methods, including methods without a handler.
- [x] Server port given on the command line.
- [x] CLI put/get/delete commands with finite request timeouts.
- [x] Concurrency test on distinct keys, with every value read back.
- [x] Concurrency test on one new key: exactly one creation response, then replacements.
- [x] Startup and client commands verified from a clean environment.

### Run and test a single node

Requires Python 3.10 or newer and no third-party packages. On Windows, use `py`. On Linux or macOS, use `python3`.

```shell
py server.py --port 7101
```

In another terminal:

```shell
py client.py --node 127.0.0.1:7101 put name ada
py client.py --node 127.0.0.1:7101 get name
py client.py --node 127.0.0.1:7101 delete name
py -m unittest discover -s tests -p "test_*.py"
py -m tests.race_test
```

The API and race tests start and stop their own nodes on available ports.

---

## B tier — consistent hashing

`nodes_3.json` defines three local nodes on ports 7101 through 7103. `nodes_4.json` adds a fourth on port 7104. The ring hashes each node's stable ID and each key with SHA-1. A key belongs to the first node clockwise at or after its hash position.

```shell
py ring.py --config nodes_3.json --report
py ring.py --config nodes_4.json --report
```

`GET /_admin/keys` returns the node address, key count, and sorted snapshot of local keys as JSON. For the ordinary key `_admin/keys`, the client encodes the slash and sends `/_admin%2Fkeys`.

Run the complete demo to start three server processes, seed 300 keys, add the fourth server, and verify every migrated or retained value. The demo stops its servers on exit. Add `--replicas 2` to run the same scale-out with A-tier replication, where the new node receives both the keys it now leads and the keys it now backs up.

```shell
py -m demos.cluster
py -m demos.cluster --replicas 2
```

For a manual run, start each node in its own terminal so they run as separate processes:

```shell
py server.py --port 7101
py server.py --port 7102
py server.py --port 7103
```

Then, in another terminal, seed the three-node cluster and try a routed read.

The seed and migration tools default to one copy per key, matching B tier. Use `--replicas 1` for client commands against data created that way, or pass `--replicas 2` to all three tools for a replicated cluster.

```shell
py seed.py --config nodes_3.json
py client.py --config nodes_3.json --replicas 1 get key-0
```

Pause writes and deletes, then start a fourth server in a new terminal. Keep the original three servers running.

```shell
py server.py --port 7104
```

Migrate before switching client configurations:

```shell
py migrate.py --old nodes_3.json --new nodes_4.json
py client.py --config nodes_4.json --replicas 1 get key-0
```

Migration prints every key's old and new owners, then a per-node table of key counts before and after the change.

See [Consistent hashing and migration](docs/hashing.md) for the ownership calculation and migration procedure.

---

## A tier — replication and failover

With `--config`, the client defaults to two copies per key. It sends PUT and DELETE requests to both owners in parallel. A single acknowledgment yields `DEGRADED`. GET tries the replica if the primary is unreachable, times out, or returns a server error, including the 503 a recovering node sends. A primary 404 ends the read.

```shell
py -m demos.demo_failover
```

The demo starts three server processes, kills the primary for its sample keys mid-run, and continues reading and writing. It restarts the empty node in recovery mode, shows reads still falling back to the replica, rebuilds the node, and verifies reads through the restored primary.

On Windows, a request to a killed local node is reported as `TIMEOUT` rather than a refused connection, because Windows retries the connection until the client's two-second timeout expires. Each degraded request in the demo therefore takes about two seconds. On Linux and macOS the same failure appears immediately as `ERROR` with "connection refused".

To run commands manually, start the three servers in separate terminals as in B tier (ports 7101, 7102, and 7103). Each client request has a two-second socket timeout by default. Use `ring.py --report` to inspect membership and the client output to see which owners handled a key.

```shell
py client.py --config nodes_3.json put name ada
py client.py --config nodes_3.json get name
py client.py --config nodes_3.json delete name
```

To see failover by hand, write the key again, then press Ctrl+C in the terminal for port 7102. That is `kv-node-2`, the primary for `name`, and `kv-node-1` holds its replica. The read then reports `DEGRADED (fallback read: yes)` with the value from `kv-node-1`, and a new write reports `DEGRADED` with one acknowledgment.

```shell
py client.py --config nodes_3.json put name ada
# stop the server on port 7102 (Ctrl+C), then:
py client.py --config nodes_3.json get name
py client.py --config nodes_3.json put name grace
```

To bring the node back, restart it in recovery mode and rebuild it, as described below. To simulate a slow node instead of a dead one, start a server with `--delay 5`. Requests to it then time out after two seconds.

The CLI prints each contacted node, its HTTP response or error, and whether a fallback read occurred. Exit codes are 0 for `OK`, 2 for `DEGRADED`, and 1 for `FAILED` or `NOT_FOUND`.

The same HTTP routes serve both tiers. PUT and DELETE operate on one node per HTTP request. GET reads one node, and `GET /_admin/keys` provides the local inventory for migration and rebuild.

Restart a failed node with `--recovering`. Until it is rebuilt, it answers key reads with 503, so clients keep reading from the replica instead of getting a false 404 from the empty node. It still accepts writes. Then run the following with the ID of the returning node and the cluster's current config. Rebuild copies the node's keys back, verifies them, and switches the node out of recovery mode.

```shell
py server.py --port 7102 --recovering
py rebuild.py --config nodes_3.json --node kv-node-2
```

See [Replication and consistency](docs/consistency.md) for the write policy, repair procedure, and failure cases.
