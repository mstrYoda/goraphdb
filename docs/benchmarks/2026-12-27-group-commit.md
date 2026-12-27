# Group commit: profiling relationship creation, 2026-12-27

`create_edge` was GoraphDB's weakest result: 41% of Neo4j's speed with 16
clients. Profiling showed that the main cause was not special to edges, but
slowed down every durable write with more than one client. This report describes
the cause, the fix and its limits, and repeats the three-engine benchmark.
Everything ran on one laptop with other containers running.

## Summary

- **Cause:** a commit waits about 1 ms for the disk, however much it writes, so
  the number of writes that share a commit decides the speed. With 16 clients only
  about 8 did.
- **Fix:** the next commit waits a moment for the writers of the last one, but only
  if such writers usually come back at once. Now about 13 of 16 share a commit.
- **Against Neo4j, 16 writers:** 127% on `create_node`, 105% on `set_prop`, 69% on
  `create_edge`. `merge_upsert` shows 131%, but a disk stall hit one Neo4j round.
- **Edges stay behind** because each one changes two to three times as many pages.

## Where the time went

Medians per commit in a Linux container with 4 CPUs, 16 clients next to the
server, before the change:

| | `SET` | `CREATE` edge |
| --- | ---: | ---: |
| Writes per commit | 11 | 11 |
| Pages written | 21 | 53 |
| Log record | 74 KB | 152 KB |
| Write the pages to the database file | 0.03 ms | 0.08 ms |
| Sync the log | 1.05 ms | 0.98 ms |
| Whole commit | 1.18 ms | 1.25 ms |

(The averages are lower than these medians: 8.6 writes per commit.) A commit that
carries twice the data does not sync more slowly. CPU was not the limit: a
10 s profile showed 45% of one core in use.

**Why only half of the writers shared a commit.** After a commit its clients get
their answers and send the next write, which takes a network round trip. The
clients that had queued meanwhile were already there, so the next commit started at
once, without the first group. The two halves took turns from then on, and every
write waited for two syncs. The code did wait for "active writers", but a client
whose answer was still on its way did not count as one.

**Checked and left alone:**

- *Checkpoints:* syncing the database file took about 80 ms for edges and 8 ms for
  `SET`. Four times larger log files, and so fewer checkpoints, gave no reliable
  gain.
- *Disk stalls:* seconds with almost no writes happened to `SET` too, in a run with a
  single 7 ms checkpoint. That is this laptop's disk, and it explains the two slow
  `create_edge` rounds behind the 41%.

## The fix

`gatherWriters` in `storage.go` waits up to 0.5 ms, and at most three quarters of the
last commit, until as many writers have queued as were seen around that commit.

Waiting is wrong when clients do something else between their writes. A first
version that simply tried it made those 10% slower, and 16 clients on a fast disk
13% slower. So every commit now counts how many of its writers come back in time,
whether or not anybody waits. Commits wait only if at least 55% did, averaged over
about 32 commits. Measured with a 1 ms sync:

| Writers that come back in time | Nobody waits | Commits wait |
| --- | ---: | ---: |
| One write after another | 64–66% | 95–99% |
| 5 ms pause between writes | 36–40% | not measured |

## Before and after

**Fixed sync time.** Data in memory and an exact busy wait instead of the disk, to
judge the logic without noise. `SET`, writes per second, average of two rounds:

| Clients | 1 ms: before | now | 0.1 ms: before | now |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 925 | 926 | 6,304 | 6,329 |
| 2 | 980 | 1,759 | 6,580 | 9,411 |
| 4 | 1,961 | 3,277 | 10,264 | 12,718 |
| 16 | 6,814 | 9,680 | 20,167 | 20,297 |
| 64 | 17,731 | 18,237 | 26,266 | 27,150 |
| 16, pausing 5 ms | 2,054 | 2,024 | 2,349 | 2,383 |
| 48, pausing 5 ms | 5,922 | 5,829 | 7,180 | 7,266 |

Clients that pause had a higher p90 in some runs (up to 3.2 ms instead of 2.4).

**Real disk, clients on the host.** Both servers ran at the same time and took turns
every half second (mixed: 0.8 s), so that disk drift hit both. Medians of 12 slices
(mixed: 24):

| | Before | Now | Slices won |
| --- | ---: | ---: | ---: |
| `SET`, 16 clients | 7,182 | 9,109 (+27%) | 10 of 12 |
| `CREATE` node, 16 clients | 7,022 | 8,732 (+24%) | 10 of 12 |
| `CREATE` edge, 16 clients | 5,533 | 6,090 (+10%) | 7 of 12 |
| Mixed 80/20, 16 clients | 22,082 | 23,162 (+5%) | 15 of 24 |
| `SET`, 1 client | 976 | 972 | 6 of 12 |
| `CREATE` node, 1 client | 969 | 880 | 5 of 12 |
| `CREATE` edge, 1 client | 948 | 918 | 5 of 12 |

The edge gain is small enough that this test alone does not prove it. With the
clients next to the server it was 20% (median of 3 rounds), and 37% with a fixed 1 ms
sync.

Writes that go through Raft or the older WAL replication are ordered by those logs
and were not measured here.

## Three engines

4 CPUs / 4 GiB each, 100k nodes / 550k edges, random keys, parameters everywhere,
strict durability, median of 3 rounds on fresh volumes.

### Queries

Every engine gets the same query text and parameters. AGE runs it through its
`cypher()` function.

**Reads**

| Name | Query |
| --- | --- |
| `point_name` | `MATCH (p:Person {name: $name}) RETURN p.name` |
| `point_id` | `MATCH (p:Person {id: $id}) RETURN p.name` |
| `where_name` | `MATCH (p:Person) WHERE p.name = $name RETURN p.name` |
| `one_hop` | `MATCH (p:Person {name: $name})-[:FOLLOWS]->(f) RETURN f.name LIMIT 20` |
| `two_hop` | `MATCH (p:Person {name: $name})-[:FOLLOWS*2..2]->(x) RETURN x.name LIMIT 50` |
| `three_hop` | `MATCH (a:Person {name: $name})-[:FOLLOWS*3..3]->(x) RETURN x.name LIMIT 50` |
| `var_len_1_2` | `MATCH (p:Person {name: $name})-[:FOLLOWS*1..2]->(x) RETURN x.name LIMIT 50` |
| `neighborhood` | `MATCH (p:Person {name: $name})-[r]->(n) RETURN type(r), n.name LIMIT 50` |
| `acted_in` | `MATCH (p:Person {name: $name})-[:ACTED_IN]->(m:Movie) RETURN m.title LIMIT 20` |
| `optional_match` | `MATCH (p:Person {name: $name}) OPTIONAL MATCH (p)-[:ACTED_IN]->(m:Movie) RETURN m.title` |
| `label_scan` | `MATCH (p:Person) RETURN p.name LIMIT 20` |
| `filter_scan` | `MATCH (p:Person) WHERE p.age > 50 RETURN p.name LIMIT 20` |
| `order_limit` | `MATCH (p:Person) RETURN p.name, p.age ORDER BY p.age DESC LIMIT 10` |

**Writes**

| Name | Query |
| --- | --- |
| `create_node` | `CREATE (e:Event {k: $k, v: $v}) RETURN e.k` |
| `set_prop` | `MATCH (p:Person {name: $name}) SET p.age = $age RETURN p.name` |
| `merge_upsert` | `MERGE (p:Person {name: $name}) ON MATCH SET p.age = $age RETURN p.name` |
| `create_edge` | `MATCH (a:Person {name: $a}) MATCH (b:Person {name: $b}) CREATE (a)-[:FOLLOWS {since: 2026}]->(b) RETURN 1` |

**Mixed 80/20:** 80% reads (`point_name` and `one_hop`, half each) and 20% `set_prop`.

### Reads (p50 ms, 1 client / ops/s, 16 clients / p99 ms, 16 clients)

| Query | GoraphDB | Neo4j 5.26 | AGE 1.7 |
| --- | ---: | ---: | ---: |
| `point_name` | 0.086 / 42,570 / 1.01 | 0.193 / 26,148 / 1.58 | 0.127 / 37,842 / 0.92 |
| `point_id` | 0.083 / 42,294 / 1.03 | 0.192 / 26,469 / 1.51 | 0.128 / 37,750 / 0.91 |
| `where_name` | 0.082 / 42,887 / 0.98 | 0.190 / 27,286 / 1.48 | 0.087 / 46,308 / 0.71 |
| `one_hop` | 0.094 / 38,606 / 1.20 | 0.209 / 24,592 / 1.67 | 0.273 / 16,836 / 12.02 |
| `two_hop` | 0.116 / 31,487 / 1.57 | 0.289 / 17,308 / 1.84 | 138.154 / 12* / 1,303.40* |
| `three_hop` | 0.150 / 24,144 / 2.19 | 0.402 / 13,109 / 2.44 | 251.454 / 9* / 2,101.97* |
| `var_len_1_2` | 0.124 / 29,754 / 1.73 | 0.308 / 15,385 / 2.07 | 162.120 / 16* / 1,385.59* |
| `neighborhood` | 0.096 / 38,637 / 1.21 | 0.209 / 24,486 / 1.46 | 10.115 / 296 / 99.44 |
| `acted_in` | 0.087 / 40,977 / 1.09 | 0.194 / 26,420 / 1.33 | 0.191 / 19,036 / 2.25 |
| `optional_match` | 0.087 / 40,542 / 1.11 | 0.195 / 26,591 / 1.45 | 0.190 / 20,685 / 1.99 |
| `label_scan` | 0.089 / 36,265 / 1.20 | 0.257 / 19,685 / 1.78 | 0.112 / 41,146 / 0.77 |
| `filter_scan` | 0.099 / 34,200 / 1.34 | 0.258 / 19,396 / 1.84 | 0.131 / 38,593 / 0.82 |
| `order_limit` | 1.287 / 962 / 50.60 | 9.551 / 330 / 93.50 | 61.191 / 22 / 1,187.95 |

### Writes (p50 ms, 1 client / ops/s, 16 clients / p99 ms, 16 clients)

| Query | GoraphDB | Neo4j 5.26 | AGE 1.7 |
| --- | ---: | ---: | ---: |
| `create_node` | 0.716 / 12,778 / 2.50 | 0.662 / 10,024 / 3.77 | 0.576 / 11,522 / 3.48 |
| `set_prop` | 0.671 / 8,854 / 3.70 | 0.747 / 8,423 / 3.42 | 3.266 / 1,582 / 48.81 |
| `merge_upsert` | 0.679 / 8,494 / 4.61 | 0.971 / 6,505 / 7.28 | unsupported |
| `create_edge` | 0.776 / 5,577 / 13.00 | 2.092 / 8,064 / 4.11 | 6.550 / 711 / 70.34 |

\* From the separate 6 s run of 2026-12-23, because a 2 s window mostly measures
AGE's connection warmup on these queries.

### Per round

| | GoraphDB rounds 1 / 2 / 3 | Neo4j rounds 1 / 2 / 3 |
| --- | ---: | ---: |
| `create_node` | 12,778 / 12,844 / 12,749 | 9,695 / 10,345 / 10,024 |
| `set_prop` | 8,515 / 9,066 / 8,854 | 8,423 / 10,316 / 8,377 |
| `merge_upsert` | 8,868 / 8,443 / 8,494 | 6,505 / 2,752 / 9,687 |
| `create_edge` | 5,388 / 6,962 / 5,577 | 8,064 / 3,266 / 8,077 |
| Mixed 80/20, reads | 11,692 / 11,713 / 17,254 | 16,344 / 10,765 / 14,951 |
| Mixed 80/20, writes | 2,895 / 2,936 / 4,362 | 4,113 / 2,669 / 3,788 |

`set_prop` is about level with the published run before this change (8,982). That run
had a good disk phase: side by side, the same old version reached 7,182. Compare
versions with the side-by-side table, not across benchmark runs.

**Mixed traffic:** Neo4j is ahead (14,951 against 11,713 reads/s). Two GoraphDB rounds
had stalls of about 150 ms. The side-by-side test above shows no loss from
this change.

As before, AGE's reads are slow after its write phase for a reason we did not
find. Do not quote its mixed result as a fair comparison.

### Load and footprint

| | GoraphDB | Neo4j | AGE |
| --- | ---: | ---: | ---: |
| Load | 1.56 s / 2.31 s wall | 3.54 s import | 3.82 s / 3.86 s wall |
| Disk | 234.5 MB | 596.3 MB | 324.0 MB |
| Memory, idle | 18.3 MiB | 2.34 GiB | 168 MiB |
| Memory, after the benchmark | 399 MiB | 2.54 GiB | 190 MiB |

## What would help edges next

An edge is stored under both of its nodes (`adj_out` and `adj_in`), in two random
places, plus the edge itself and its type index. Packing the relationships of a node
together could reduce that, but it changes the file format and has to be measured
first.

## Reproduce

```bash
cd bench
ROUNDS=3 RESULTS=results/my-run WARMUP=1s DURATION=2s CONCURRENCY=16 ./run.sh all
```

Raw data: [`bench/results/2026-12-27-group-commit/`](../../bench/results/2026-12-27-group-commit/).
The scripts of the side-by-side and fixed-sync tests are not in the repository.
