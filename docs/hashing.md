# Consistent hashing and migration

Each client loads membership from a JSON file. Each node has an ID, host, and port. The ring uses the ID to assign a position and the address to send HTTP requests. Changing a node's address alone leaves its position unchanged. For a given configuration, clients independently compute the same routing decisions.

## Assigning a key

The ring hashes UTF-8 node IDs and keys with SHA-1. It interprets each digest as an unsigned 160-bit integer. The client uses binary search over the sorted node positions to find the first position greater than or equal to the key's position. If the search passes the last node, it wraps to the first. An exact match belongs to the node at that position. Each key has one primary in B tier.

Each node owns the interval from just after its predecessor up to and including its own position. Dividing the interval length by 2¹⁶⁰ gives its share of the ring. With one position per node, shares depend on the distances between adjacent positions and can differ substantially. In the three-node ring below, `kv-node-2` owns half of all keys and `kv-node-1` only about a seventh.

| Node | Position | Three-node share | Four-node share |
| --- | ---: | ---: | ---: |
| `kv-node-3` | 0.1823 | 35.94% | 35.94% |
| `kv-node-4` | 0.4823 | | 30.00% |
| `kv-node-2` | 0.6801 | 49.78% | 19.79% |
| `kv-node-1` | 0.8229 | 14.27% | 14.27% |

Adding `kv-node-4` splits the interval previously owned by `kv-node-2`. Positions in `(kv-node-3, kv-node-4]` move to the fourth node. This is about 30% of the hash space. The fraction in a finite sample varies with the keys.

In the 300-key demo, 88 keys moved to `kv-node-4` (29.3%) and 212 kept their original primary. All 300 values were readable after switching to the four-node config. The migration prints these counts per node:

| Node | Keys before | Keys after |
| --- | ---: | ---: |
| `kv-node-3` | 105 | 105 |
| `kv-node-4` | | 88 |
| `kv-node-2` | 145 | 57 |
| `kv-node-1` | 50 | 50 |

Only `kv-node-2` lost keys, and every key it lost went to `kv-node-4`. Keys owned by `kv-node-1` and `kv-node-3` never moved, because the new position did not fall inside their intervals. With naive `hash(key) % N` routing, changing N from 3 to 4 would instead reassign about three quarters of all keys.

## Adding a node with replication

With two copies per key, each key is stored on its primary and the next node clockwise. The new node therefore gains two ranges. It becomes the **primary** for keys in `(kv-node-3, kv-node-4]`, which `kv-node-2` led with `kv-node-1` as its replica. It also becomes the **replica** for keys in `(kv-node-1, kv-node-3]`, whose replica used to be `kv-node-2`. Every other key keeps both of its owners. Adding one node can only move copies onto that node, and the migration script stops if it finds any other change.

`py -m demos.cluster --replicas 2` shows this. Of 300 keys, 193 gained a copy on `kv-node-4` (88 as primary and 105 as replica), and 107 kept both owners. Before copying a key, migration reads it from every old owner that holds it and stops if those copies disagree, so it never spreads one side of a split-brain value.

## Virtual nodes

Real systems give each physical node many positions on the ring, called virtual nodes. For example, hashing `kv-node-1#0` through `kv-node-1#99` gives 100 points per node. With many small intervals per node, each node's share of the ring averages out close to 1/N. When a node joins, it also takes small slices from every existing node rather than one large slice from a single neighbour, so the load it absorbs is spread evenly. This project uses one position per node to keep routing and migration output easy to trace by hand. The cost is the uneven 14% / 50% / 36% split shown above. Adding virtual nodes would only change how `HashRing` builds its sorted position list. With replication, the replica walk would then also need to skip further points owned by the same physical node.

## Copying keys and switching configs

Pause writes and deletes during the migration. Keep the three existing processes running and start the fourth node with an empty store. The migration checks that all four nodes answer, collects keys from the old nodes, and prints the old and new primary for each key. It copies values whose primary changes and verifies each copy by reading it back. The old copies remain in their original stores.

If migration is interrupted, keep the old configuration active. Rerun migration while writes are paused. A matching destination value is counted as already present. A conflicting destination value stops the run, so investigate the conflict before switching configs. After migration succeeds, switch clients to the four-node configuration before resuming writes. Subsequent writes go to the new primary, and retained old copies can become stale.

Run `py -m demos.cluster` (optionally with `--replicas 2`) for the full workflow. The demo starts three processes, seeds them through the cluster client, starts the fourth process, migrates, and reads every seeded value through the four-node ring before stopping the demo servers.
