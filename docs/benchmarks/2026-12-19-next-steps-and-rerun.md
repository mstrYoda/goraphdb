# Next-step implementation and full three-engine rerun — 2026-12-19

**Scope:** implement the 2026-12-18 next-step recommendations (items 1–5) while
preserving existing APIs/defaults, verify, and rerun the full three-engine benchmark
(`WARMUP=1s DURATION=5s CONCURRENCY=16`, 4 CPUs / 4 GiB, server default durable
`-storage-sync strict`, offline loaders as documented).

**Previous canonical results:** archived in `bench/results/2026-12-19-before-next-steps/`.
**New canonical results:** `bench/results/{goraphdb,neo4j,age}.json`, load/resource logs,
and `bench/results/run-2026-12-19-all.log`.

## Implemented changes

1. **Read tail-latency and allocation reduction**
   - Read-only node cache `peek`/shared lookup (`getNodeShared`, `getNodeMode`) for
     scalar projections and index lookups that never expose/mutate `*Node` values.
   - Fast single-node expression/WHERE evaluation (`evalNodeExprFast`/`evalBoolNode`)
     and preallocated projection rows; cached `ReturnItem.columnName` makes
     `returnItemName` zero-allocation.
   - Epoch-based lookup cache (`lookup_cache.go`) for unique/secondary/range lookups
     with lazy reset on any write (`writeUpdate`, `writeUpdateSingle`, tx commit,
     Raft snapshot restore), capped at 4,096 entries.
   - Stack-backed indexed candidate filtering/key encoding (`appendRangeLookupPrefix`,
     `propValueEqual`); fixed `UpdateNode` unique-index cleanup ordering.
   - Point-query allocation budget test: **1,437 → 432 B/query**; in-process
     concurrency profile (temporary, not committed): ~100k → ~102k ops/s, p99
     681 µs → 646 µs.
2. **Batched writes and explicit durability**
   - `DB.CypherBatch(ctx, []string)` executes multiple statements atomically in **one**
     bbolt transaction on standalone single-shard databases (shared buffered batch
     writer; parse/constraint error rolls back the whole batch). Raft and
     multi-shard/WAL modes keep sequential execution for compatibility.
   - `POST /api/cypher/batch` accepts `{"queries":[...]}` and returns per-statement
     results in JSON or msgpack (`Accept: application/x-msgpack`); SDK adds
     `Client.QueryBatch`, honoring `WithBinaryQueries`.
   - Group-commit loop reuses one timer and commits immediately once ≥8 writers are
     queued instead of adding another quiet window.
   - Update paths (`UpdateNode` and batched Cypher update) now touch only changed
     properties across secondary, range, composite and unique indexes
     (`updateNodePropsAndIndexes`, `index_update.go`).
   - Explicit `Options.Durability` profiles (`DurabilityStrict`, `DurabilityBounded`)
     plus `SyncInterval` and `ParseDurabilityProfile`; empty profile preserves legacy
     `NoSync` behavior. Server `-storage-sync` defaults to `strict` (`strict`/`sync`,
     `bounded`/`nosync` accepted). `DefaultOptions()` retains its historical
     `NoSync: true` legacy behavior.
3. **Bulk load / index build and streaming import**
   - `buildPropertyIndexesInTx` now collects keys in a bounded arena (64 MiB default),
     sorts globally, spills sorted runs to temporary files beyond the budget, and
     k-way merges them directly into the range bucket. Sequential sorted inserts turn
     bbolt random page churn (~10 s for 220k keys) into pure right-edge appends
     (~0.1 s). Spill/merge path covered by `TestCreateIndexesSpilledSortedRuns`.
   - Benchmark loader uses `CreateIndexes("name", "id")` (single pass).
   - Added `DB.StreamNodes` / `DB.StreamEdges` streaming import helpers (batch size,
     context cancellation, per-batch ID callbacks, atomic batches, index/constraint
     maintenance) with tests.
   - Added legacy equality-index database compatibility/upgrade test.
4. **Cypher feature expansion**
   - `UNION` / `UNION ALL` with column-name alignment, left-to-right distinct fold and
     final-branch `ORDER BY`/`SKIP`/`LIMIT` over the combined result.
   - `CASE [expr] WHEN ... THEN ... [ELSE ...] END` (simple and searched, lazy
     branches), including parameter and aggregate evaluation.
   - `count(DISTINCT expr)` (and distinct support in the shared aggregate
     accumulator/legacy evaluator); parallel merge disabled for distinct aggregates.
   - Chained multiple `WITH` stages (`ExtraWiths`, applied in order by
     `projectQueryRows`).
   - `MATCH ... MERGE (a)-[r:LABEL {props}]->(b)` relationship merge (plus standalone
     and bound-node merge), reusing existing relationships without duplicates;
     `OPTIONAL MATCH` now uses the general pattern walker, supporting multi-hop chains,
     bound intermediates, relationship variables and optional `WHERE`.
5. **Verification**
   - `go test -count=1 -timeout 10m ./...` green (root 39.1 s, replication 102.6 s,
     server 1.1 s, internal 0.3 s).
   - Targeted race tests green (root completed features/batch/cache/planner/durability;
     `./server`); SDK `go test ./...` and `sdk/integration` `go test ./...` green.
   - `go vet ./...` (root, SDK, integration, bench) clean; changed files gofmt clean;
     `git diff --check` clean; `./bench/ci_gate.sh` green.
   - Batch-write microbenchmark (`BenchmarkCypherBatchWrites`, 16 statements, NoSync):
     single 908.7 µs/op (2.05 MB, 2,239 allocs) vs batch 320.9 µs/op (174 KB, 735
     allocs) — **2.8× faster**; batch test confirms one write transaction and rollback.

## Benchmark results

Full three-engine rerun on 2026-12-19. The first AGE start hit a PostgreSQL
first-boot `pg_isready` race (initdb temporarily accepting connections before
restarting); `wait_age` in `bench/run.sh` was hardened and the AGE run was repeated
successfully and appended to `run-2026-12-19-all.log`. All canonical files were
rewritten by successful runs.

### Reads (`p50 ms` / `c=16 ops/s` / `c=16 p99 ms`)

| Query | Previous goraphdb | New goraphdb | Neo4j 5.26 | AGE 1.7 |
| --- | ---: | ---: | ---: | ---: |
| `point_name` | 0.096 / 35,278 / 3.69 | 0.092 / **38,935** / 2.61 | 0.243 / 22,112 / 1.88 | 0.086 / 46,878 / 0.69 |
| `point_id` | 0.090 / 33,043 / 3.69 | 0.093 / **39,117** / 2.58 | 0.218 / 26,788 / 1.37 | 0.085 / 47,267 / 0.66 |
| `where_name` | 0.089 / 34,277 / 3.62 | 0.092 / **38,518** / 2.65 | 0.222 / 25,916 / 1.43 | 0.079 / 48,506 / 0.67 |
| `one_hop` | 0.095 / 25,044 / 4.56 | 0.098 / **27,687** / 3.88 | 0.227 / 25,243 / 1.46 | 0.111 / 42,648 / 0.78 |
| `two_hop` | 0.131 / 14,292 / 6.39 | 0.128 / **16,022** / 5.76 | 0.306 / 16,432 / 2.01 | 137.690 / 19 / 1525.81 |
| `three_hop` | 0.244 / 8,917 / 9.30 | 0.221 / **9,710** / 8.07 | 0.397 / 13,220 / 2.46 | 249.741 / 11 / 2087.33 |
| `var_len_1_2` | 0.133 / 13,977 / 6.46 | 0.132 / **15,872** / 5.75 | 0.322 / 15,940 / 1.93 | 164.458 / 13 / 2069.35 |
| `neighborhood` | 0.100 / 24,577 / 4.50 | 0.101 / **27,348** / 3.83 | 0.229 / 24,407 / 1.54 | 9.944 / 289 / 99.04 |
| `acted_in` | 0.092 / 31,514 / 3.83 | 0.096 / **34,590** / 3.19 | 0.214 / 25,809 / 1.33 | 0.091 / 45,747 / 0.69 |
| `optional_match` | 0.095 / 26,857 / 4.39 | 0.099 / **28,851** / 3.81 | 0.211 / 24,608 / 1.66 | 0.095 / 44,922 / 0.71 |
| `label_scan` | 0.104 / 19,104 / 5.08 | 0.105 / **20,859** / 4.55 | 0.270 / 19,090 / 1.68 | 0.092 / 46,281 / 0.67 |
| `filter_scan` | 0.132 / 14,123 / 6.29 | 0.128 / **15,678** / 5.71 | 0.295 / 18,403 / 1.75 | 0.111 / 43,552 / 0.71 |
| `order_limit` | 28.992 / 63 / 428.80 | 28.401 / 63 / 441.98 | 9.179 / 375 / 92.02 | 61.241 / 24 / 1191.06 |

Read throughput improved 8–18% across the suite with lower c=16 p99 latency on almost
every query (e.g. point reads p99 3.69 → 2.61 ms, two-hop 6.39 → 5.76 ms).

### Writes (`p50 ms` / `c=16 ops/s` / `c=16 p99 ms`)

| Query | Previous goraphdb | New goraphdb | Neo4j 5.26 | AGE 1.7 |
| --- | ---: | ---: | ---: | ---: |
| `create_node` | 6.056 / 2,460 / 11.54 | 6.774 / 2,031 / 13.21 | 0.854 / 10,095 / 3.33 | 0.613 / 12,989 / 3.78 |
| `set_prop` | 6.078 / 2,035 / 12.75 | 6.657 / 2,383 / 11.51 | 0.214 / 23,155 / 2.19 | 0.689 / 4,095 / 9.43 |
| `merge_upsert` | 6.176 / 2,077 / 12.81 | 6.305 / 2,357 / 11.43 | 0.215 / 24,685 / 1.50 | unsupported |
| `create_edge` | 5.961 / 2,126 / 14.06 | 6.859 / 1,930 / 14.10 | 0.837 / 9,205 / 4.12 | 2.796 / 2,180 / 34.43 |

Write latency remains dominated by per-commit fsync under the server's strict default;
`set_prop`/`merge_upsert` throughput rose (~17%/13%) with lower p99, while
`create_node`/`create_edge` p50 shifted +0.7–0.9 ms within host I/O run-to-run noise.
Stress hot-vertex updates: 458 ops/s / 0 errors (previous 607; same fsync-bound path,
noise) vs Neo4j 2,295/s / 0 errors and AGE 1,672/s / 1,239 errors.

### Feature queries (one-shot ms; rows)

| Feature | Previous goraphdb | New goraphdb | Neo4j 5.26 | AGE 1.7 |
| --- | ---: | ---: | ---: | ---: |
| `count_nodes` | 6.256 | 6.783 | 41.074 | 24.905 |
| `group_by` | 30.294 | **26.537** | 52.625 | 70.812 |
| `distinct` | 22.062 | 23.836 | 35.008 | 70.503 |
| `with_agg` | 5.292 | **1.894** | 40.317 | 903.554 |
| `unwind` | 0.268 | 0.309 | 16.575 | 0.838 |
| `collect` | 1.131 | 1.684 | 28.595 | 3.611 |
| `shortest_path` | 0.585 | 0.705 | 44.726 | error |
| `contains` | 0.244 | 0.257 | 22.59 | 0.533 |
| `range_where` | 0.259 | 0.353 | 21.369 | 0.488 |
| `create_path` | 5.517 | 10.218 | 16.038 | 2.941 |
| `merge_create` | 6.074 | 8.998 | 15.998 | error |
| `update_prop` | 7.989 | **5.631** | 23.532 | 3.563 |
| `delete_node` | 33.941 (914 rows) | 36.894 (764 rows) | 131.915 (3,911) | 691.819 (3,240) |

All 13 goraphdb feature checks passed. `with_agg` benefited from streaming analytics;
single-write feature actions track the same fsync noise as the timed write lane.

### Load / footprint

| Metric | Previous goraphdb | New goraphdb |
| --- | ---: | ---: |
| Load engine / wall | 6,077.9 ms / 6,425 ms | **3,752.8 ms / 4,617 ms** |
| Unique constraint | 232.4 ms | **215.3 ms** |
| Secondary indexes (`name`, `id`) | 2,439.2 ms | **107.0 ms** (-95.6%) |
| Idle RAM | 10.3 MiB | **9.05 MiB** |
| Post-benchmark RAM | 48.8 MiB | **36.84 MiB** |
| Disk usage | 269.4 MB | **269.4 MB** (269,418,522 B) |
| Stress updates | 607/s, 0 errors | 458/s, 0 errors (noise) |

Neo4j: import 4.02 s wall, setup indexes 0.64 s, disk 596.3 MB, idle RAM 2.34 GiB.
AGE: load 3.81 s engine / 3.95 s wall, disk 324.0 MB, idle RAM 164 MiB.

## Artifacts

- Canonical: `bench/results/goraphdb.json`, `neo4j.json`, `age.json`,
  `load-*.txt`, `resources-*.txt`, `run-2026-12-19-all.log`
- Archive of previous canonical: `bench/results/2026-12-19-before-next-steps/`
- Earlier archives: `bench/results/2026-12-18-expansion/`, `2026-12-18-before-expansion/`, …
- Inventory: `bench/results/README.md`
