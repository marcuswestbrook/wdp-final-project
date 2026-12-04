# Distributed Key-Value Store — WDP Final Project

**TL;DR:** I chose **Project 2: Redis-Like Key-Value Server**. I am building a Python HTTP service that stores text by key, then extending it with automatic routing across multiple nodes and replication for node failures.

**Stage:** C and B tiers complete.

## What I am building

A key identifies a value, such as `name` → `ada`. A command-line client sends PUT, GET, and DELETE requests to my Python server. The server owns an in-memory dictionary and returns meaningful HTTP status codes.

The project grows in three cumulative stages:

| Tier | Development goal |
| --- | --- |
| C | One correct, thread-safe HTTP storage node and a CLI client. |
| B | Three nodes, automatic consistent-hash routing, and controlled migration when a fourth joins. |
| A | Two copies per key, replica reads during primary failure, and documented failure behavior. |

## C tier — one reliable storage node

The first goal is a small server I can run, test, and explain before adding distributed behavior.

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

### Files | Purpose

| File | Work |
| --- | --- |
| `store.py` | Implement locked `put`, `get`, and `delete` operations. |
| `handler.py` | Parse requests, validate input, and translate results into HTTP responses. |
| `server.py` | Read `--port`, create the shared store, and start a threaded server. |
| `client.py` | Implement direct-node HTTP calls and CLI commands. |
| `tests/test_api.py` | Check the required status codes and input errors. |
| `tests/race_test.py` | Send at least 20 simultaneous writes and verify stored values. |

### Required HTTP behavior

| Request | Result |
| --- | --- |
| PUT a new key | 201 |
| PUT an existing key | 200 |
| GET an existing / absent key | 200 / 404 |
| DELETE an existing / absent key | 204 / 404 |
| Unsupported HTTP method | 405 |
| Missing key or PUT body | 400 |
| GET `/_admin/keys` | 200 with the node address, count, and local keys |

The server stores UTF-8 strings up to 1 MiB and rejects empty PUT bodies. Successful PUT and GET requests return a JSON object with the key and value. Successful DELETE requests return an empty body. Data disappears when the server stops.

### Work checklist

- [x] Implement the locked dictionary.
- [x] Implement and validate the HTTP operations.
- [x] Return 405 for unsupported methods, including methods without a handler.
- [x] Start the server using a command-line port.
- [x] Add CLI put/get/delete commands with finite request timeouts.
- [x] Test distinct-key concurrency and read every value back.
- [x] Test concurrent writes to one new key: exactly one creation response, then replacements.
- [x] Verify startup and client commands from a clean environment.

### Run and test a single node

On Windows, use `py`. On Linux or macOS, use `python3`.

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

Run the complete demo to start three server processes, seed 300 keys, add the fourth server, and verify every migrated or retained value. The demo stops its servers on exit.

```shell
py -m demos.cluster
```

For a manual run, start `server.py --port PORT` in separate terminals for ports 7101, 7102, and 7103. Seed the old cluster and try a routed read.

```shell
py seed.py --config nodes_3.json
py client.py --config nodes_3.json get key-0
```

Pause writes and deletes, then start a fourth server on port 7104. Keep the original three servers running and migrate before switching client configurations.

```shell
py migrate.py --old nodes_3.json --new nodes_4.json
py client.py --config nodes_4.json get key-0
```

See [Consistent hashing and migration](docs/hashing.md) for the ownership calculation and migration procedure.

---

## A tier — coming soon

I will store each key on its primary and the next distinct node clockwise. The client will attempt writes to both, fall back to a replica when the primary is unavailable, and use timeouts. A failure demo and a 1–2-page analysis will explain partial writes, stale nodes, and losing both copies.
