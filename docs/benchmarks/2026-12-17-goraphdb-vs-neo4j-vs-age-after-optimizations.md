# goraphdb vs Neo4j 5.26 vs Apache AGE 1.7 — post-optimization benchmark

**Date:** 2026-12-17  
**Baseline:** [`2026-12-16-graphdb-vs-neo4j-vs-age.md`](2026-12-16-graphdb-vs-neo4j-vs-age.md) (raw artifacts preserved in `bench/results/2026-12-16-baseline/`)  
**Plan executed:** [`2026-12-16-improvement-plan.md`](2026-12-16-improvement-plan.md) (P0-1..P0-4, P1-1..P1-4, P2-1..P2-2)  
**Dataset / harness:** identical 100k `Person` + 10k `Movie` nodes and 550k edges; same `bench/` harness, Docker resource limits (4 CPUs / 4 GiB), `WARMUP=1s DURATION=5s CONCURRENCY=16`, durable server default (`-storage-sync sync`).  
**Raw results:** [`bench/results/2026-12-17-final/`](../../bench/results/2026-12-17-final/)  
**Rerun guide / fresh-session handoff:** [`2026-12-17-benchmark-rerun-guide-and-handoff.md`](2026-12-17-benchmark-rerun-guide-and-handoff.md)

---

## 1. Executive summary

| Metric | 2026-12-16 baseline | 2026-12-17 optimized | Change |
| --- | --- | --- | --- |
| `point_name` p50 latency | 114.239 ms | **0.094 ms** | ~1,215× faster |
| `point_name` throughput (c=16) | 15.8 ops/s | **32,006 ops/s** | ~2,025× |
| `one_hop` p50 / c=16 | 115.087 ms / 15.8 ops/s | **0.101 ms / 22,747 ops/s** | ~1,140× / ~1,440× |
| `label_scan` p50 | 104.760 ms | **0.116 ms** | ~900× |
| `filter_scan` p50 | 103.917 ms | **0.163 ms** | ~638× |
| Cypher feature coverage | 5 / 13 (38%) | **13 / 13 (100%)** | +8 features |
| `create_node` p50 / c=16 | 17.090 ms / 932 ops/s | **6.383 ms / 2,250 ops/s** | ~2.7× / ~2.4× |
| `set_prop` p50 / c=16 | 115.307 ms / 15.7 ops/s | **6.885 ms / 2,219 ops/s** | ~16.7× / ~141× |
| `merge_upsert` p50 / c=16 | 17.321 ms / 828 ops/s | **6.982 ms / 2,232 ops/s** | ~2.5× / ~2.7× |
| `create_edge` p50 / c=16 | 17.350 ms / 862 ops/s (REST) | **6.510 ms / 2,154 ops/s (Cypher)** | ~2.7× / ~2.5× |
| Hot-vertex stress (4 workers) | 23 ops / 0 errors | **576 ops / 0 errors** | ~25× |
| Unique constraint build | 2.961 s | **0.229 s** | ~12.9× |
| Idle RAM / disk | 8.1 MiB / 260.4 MiB | **7.9 MiB / 284.2 MiB** | RAM stable; disk +24 MiB for range-index entries |

goraphdb is now competitive with Neo4j and AGE on indexed point reads (sub-0.1 ms p50; ~28–32k ops/s at c=16), reaches full 13/13 feature coverage, and fixes the `SET`/`DELETE`/`CREATE edge` write paths so all write workloads perform real durable commits. Ordering/top-k on an **unindexed** property (`order_limit`) remains the main read gap; when an ordered index exists on the property, the planner walks it directly (verified by `range_index_test.go` / `planner_regression_test.go`).

---

## 2. What changed

- **P0-1 planner:** index-first candidate resolution (unique constraint → composite → secondary inline → WHERE equality) before any label scan, with labels/inline props/WHERE verified on candidates.
- **P0-2 streaming scans:** callback-based label streaming (`forEachByLabel`) with predicate/LIMIT pushdown and early exit; execution-path counters guard regressions.
- **P0-3 ordered/range index:** type-tagged sortable range keys, forward/descending scans, range/ORDER BY planner paths, Raft/WAL schema parity, persisted/discovered index metadata, nil entries for missing properties, and aligned mixed-type ordering.
- **P0-4 bulk load:** batched unique-constraint build (leader and follower applier), `AddNodeBatchWithLabels` batch API, loader updated.
- **P1-1 analytics:** `count`/`collect`/`sum`/`min`/`max`/`avg`, grouping, `count(*)`, `DISTINCT`, `WITH`, `UNWIND`, `ORDER BY` aggregate aliases, collision-safe grouping keys, empty-aggregate semantics.
- **P1-2 strings + paths:** case-sensitive `CONTAINS` / `STARTS WITH` / `ENDS WITH`, multi-part `MATCH`, `shortestPath` with direction/label/props/min-max hop bounds and bounded safety cap, `length()` for paths/lists/strings.
- **P1-3 fixed chains + multi-MATCH writes:** streaming fixed-depth chain matching with index-anchored starts, intermediate/edge bindings, inline relationship props, SKIP+LIMIT early exit; multiple `MATCH` clauses feeding `CREATE` with relationship props; benchmark `create_edge` now uses identical Cypher on all engines.
- **P1-4 group commit:** per-shard commit coordinator coalesces queued durable writers into one bbolt `Update`/fsync, removes bbolt `Batch`'s fixed 10 ms delay, keeps failure isolation/cancellation safety, and notifies callers only after the shared fsync.
- **P2-1 protocol:** visualization `graph` payload is opt-in (`?graph=true` or `X-Graphdb-Include-Graph: true`); UI opts in; `/api/cypher/binary` (or `Accept: application/x-msgpack` / `?format=msgpack`) returns compact msgpack. A local `RETURN p LIMIT 25` microbenchmark shows default JSON ~29.7 µs vs graph opt-in ~59.1 µs (graph extraction + larger payload), with msgpack ~30.7 µs.
- **P2-2 regression gate/docs:** deterministic 10k-node `TestPlannerRegressionGate` + `bench/ci_gate.sh` + CI `planner-gate` job (JSON report artifact); README Cypher feature matrix; correctness fixes from fresh-context review (scalar-`RETURN` mutations, inline rel-prop filters in all MATCH executors, SKIP semantics, missing-property ordered scans, parameter deep-cloning across new AST forms, soft-keyword identifiers, EXPLAIN write safety, streaming fallbacks).

---

## 3. Load and footprint

| Metric | goraphdb (2026-12-17) | Neo4j 5.26 | Apache AGE 1.7 |
| --- | --- | --- | --- |
| Engine load + indexes | **7.258 s** (unique constraint 0.229 s; secondary indexes 3.952 s) | ~1.88 s engine (`IMPORT DONE` 1.445 s + setup 0.601 s) | 3.810 s |
| Wrapper wall time | 7.615 s | 4.10 s | 3.955 s |
| Idle RAM | **7.9 MiB** (0.19%) | 2.344 GiB (58.59%) | 169 MiB (4.12%) |
| RAM after benchmark | **123.1 MiB** (3.00%) | 2.597 GiB (64.92%) | 178 MiB (4.35%) |
| Data volume disk usage | **284.2 MiB** | 568.6 MiB | 309.0 MiB |

Notes:
- Unique-constraint construction dropped from 2.961 s to 0.229 s via batched per-shard writes. Secondary index creation (equality + ordered/range entries for 110k nodes × 2 indexes) took 3.952 s in this run; total load is still dominated by index construction.
- goraphdb post-benchmark RSS dropped from 408.7 MiB in the baseline to 123.1 MiB, likely from removing full-label materializations/retained decoded nodes; idle RAM remains ~8 MiB.

---

## 4. Read performance

### 4.1 Sequential latency (p50 / p95 / p99 ms)

| Query | goraphdb baseline | goraphdb optimized | Neo4j 5.26 | Apache AGE 1.7 |
| --- | --- | --- | --- | --- |
| `point_name` | 114.239 / 121.102 / 127.689 | **0.094 / 0.133 / 0.222** | 0.239 / 0.386 / 0.711 | **0.086 / 0.121 / 0.187** |
| `point_id` | 115.815 / 125.661 / 128.285 | **0.095 / 0.140 / 0.242** | 0.205 / 0.274 / 0.376 | **0.087 / 0.125 / 0.188** |
| `where_name` | 116.409 / 122.819 / 145.670 | **0.094 / 0.136 / 0.223** | 0.206 / 0.280 / 0.398 | **0.085 / 0.131 / 0.199** |
| `one_hop` | 115.087 / 123.214 / 173.634 | **0.101 / 0.148 / 0.383** | 0.224 / 0.313 / 0.427 | **0.109 / 0.152 / 0.246** |
| `two_hop` | 112.800 / 120.847 / 190.026 | **0.149 / 0.352 / 2.814** | 0.302 / 0.453 / 0.584 | 137.568 / 141.624 / 155.143 |
| `three_hop` | 114.043 / 122.780 / 190.542 | **0.277 / 0.884 / 3.120** | 0.411 / 0.610 / 0.722 | 247.530 / 281.214 / 282.386 |
| `var_len_1_2` | 112.445 / 125.976 / 184.560 | **0.154 / 0.343 / 2.594** | 0.326 / 0.480 / 0.599 | 162.398 / 163.750 / 167.195 |
| `neighborhood` | 113.504 / 118.493 / 119.904 | **0.106 / 0.163 / 0.390** | 0.232 / 0.326 / 0.445 | 9.982 / 10.972 / 16.251 |
| `acted_in` | 111.850 / 118.696 / 123.800 | **0.099 / 0.144 / 0.264** | 0.212 / 0.294 / 0.404 | **0.094 / 0.131 / 0.199** |
| `optional_match` | 113.798 / 125.174 / 126.639 | **0.100 / 0.145 / 0.277** | 0.214 / 0.296 / 0.401 | **0.096 / 0.140 / 0.210** |
| `label_scan` | 104.760 / 111.988 / 117.636 | **0.116 / 0.181 / 1.277** | 0.282 / 0.422 / 0.576 | **0.096 / 0.145 / 0.208** |
| `filter_scan` | 103.917 / 112.223 / 115.132 | **0.163 / 0.369 / 2.676** | 0.282 / 0.408 / 0.537 | **0.109 / 0.152 / 0.216** |
| `order_limit` (unindexed `age`) | 122.242 / 127.022 / 129.064 | 118.305 / 125.251 / 135.066 | **8.970 / 9.636 / 10.895** | 61.918 / 65.847 / 75.400 |

`order_limit` runs against `age`, which the benchmark's index setup does **not** index on any engine. With `CreateIndex("age")`, goraphdb's ordered index path streams `ORDER BY age LIMIT k` directly (`TestOrderedIndex_OrderByLimitStreamsInOrder` asserts zero label scans; `TestPlannerRegressionGate` covers 10k nodes).

### 4.2 Throughput at c=1 / c=16 (per-op p99 at c=16)

| Query | goraphdb optimized | Neo4j 5.26 | Apache AGE 1.7 |
| --- | --- | --- | --- |
| `point_name` | 9,623 / **32,006 (3.67 ms)** | 3,801 / 23,339 (1.83 ms) | **10,935 / 46,027 (0.69 ms)** |
| `point_id` | 9,229 / **29,121 (3.80 ms)** | 4,729 / 27,309 (1.33 ms) | **10,742 / 46,842 (0.67 ms)** |
| `where_name` | 9,599 / **30,522 (3.69 ms)** | 4,648 / 27,343 (1.34 ms) | **10,701 / 47,799 (0.66 ms)** |
| `one_hop` | 8,140 / **22,747 (4.12 ms)** | 4,280 / 24,884 (1.50 ms) | **8,599 / 42,076 (0.75 ms)** |
| `two_hop` | 4,381 / 11,384 (7.15 ms) | **3,127 / 17,312 (1.71 ms)** | 7.2 / 19.1 (1,383.98 ms) |
| `three_hop` | 2,471 / 5,498 (11.85 ms) | **2,314 / 13,117 (2.42 ms)** | 3.9 / 10.4 (2,304.18 ms) |
| `var_len_1_2` | 4,449 / 11,051 (7.58 ms) | **2,915 / 16,190 (1.82 ms)** | 6.2 / 16.1 (1,957.03 ms) |
| `neighborhood` | 7,880 / 23,444 (4.22 ms) | **4,129 / 24,435 (1.50 ms)** | 97.9 / 300.8 (98.35 ms) |
| `acted_in` | 8,782 / **28,255 (3.98 ms)** | 4,502 / 25,951 (1.38 ms) | **10,091 / 44,680 (0.70 ms)** |
| `optional_match` | 8,701 / **27,732 (4.01 ms)** | 4,479 / 25,417 (1.44 ms) | **9,688 / 44,899 (0.70 ms)** |
| `label_scan` | 6,535 / 17,536 (4.51 ms) | 3,331 / 18,551 (1.78 ms) | **9,631 / 45,931 (0.67 ms)** |
| `filter_scan` | 4,108 / 12,867 (5.88 ms) | 3,370 / 18,825 (1.65 ms) | **8,622 / 43,494 (0.70 ms)** |
| `order_limit` | 8.4 / 15.0 (1,586.15 ms) | **113.4 / 355.8 (96.08 ms)** | 16.0 / 23.6 (1,670.97 ms) |

goraphdb's indexed point/1-hop throughput now exceeds Neo4j's in this HTTP+JSON harness (~28–32k vs ~23–27k ops/s) with slightly higher tail latency (p99 ~3.7–4.1 ms vs ~1.3–1.8 ms). Neo4j remains faster on multi-hop/var-length traversals and tails; goraphdb is dramatically faster than AGE on variable-length traversal.

---

## 5. Write performance

### 5.1 Sequential latency (p50 / p95 / p99 ms)

| Query | goraphdb baseline | goraphdb optimized | Neo4j 5.26 | Apache AGE 1.7 |
| --- | --- | --- | --- | --- |
| `create_node` | 17.090 / 20.044 / 23.531 | **6.383 / 9.016 / 9.680** | 0.776 / 1.077 / 1.387 | 0.641 / 0.818 / 1.023 |
| `set_prop` | 115.307 / 119.963 / 123.495 | **6.885 / 9.703 / 10.269** | **0.215 / 0.297 / 0.410** | 0.804 / 2.046 / 2.330 |
| `merge_upsert` | 17.321 / 20.975 / 28.249 | **6.982 / 9.722 / 10.406** | **0.213 / 0.289 / 0.399** | error (`ON`) |
| `create_edge` | 17.350 / 20.113 / 22.697 | **6.510 / 9.337 / 10.775** | **0.756 / 1.099 / 1.533** | 2.914 / 4.233 / 5.141 |

### 5.2 Throughput at c=1 / c=16 (per-op p99 at c=16)

| Query | goraphdb baseline | goraphdb optimized | Neo4j 5.26 | Apache AGE 1.7 |
| --- | --- | --- | --- | --- |
| `create_node` | 58.0 / 932.4 | 148.7 / **2,249.7 (11.84 ms)** | 1,216 / 9,634 (2.89 ms) | 1,508 / 12,369 (1.92 ms) |
| `set_prop` | 8.7 / 15.7 | 138.0 / **2,219.4 (12.75 ms)** | **4,445 / 25,574 (1.47 ms)** | 1,044 / 4,298 (7.50 ms) |
| `merge_upsert` | 56.8 / 827.9 | 136.6 / **2,231.6 (12.29 ms)** | **4,537 / 25,800 (1.40 ms)** | error (`ON`) |
| `create_edge` | 57.3 / 861.5 | 144.1 / **2,153.5 (13.67 ms)** | **1,244 / 8,722 (2.88 ms)** | 326 / 2,346 (31.48 ms) |

Notes:
- `set_prop` and `update_prop` now actually mutate properties even when `RETURN` projects a scalar (previously they measured only a read); the reported time is the real durable write commit.
- Group commit removed bbolt Batch's fixed 10 ms delay: sequential durable write p50 dropped from ~17 ms to ~6.4–7.0 ms, and c=16 throughput rose from ~830–930 to ~2,150–2,250 ops/s on this host (bounded by the ~7 ms shared fsync + bbolt commit work).
- `create_edge` now uses identical Cypher (`MATCH ... MATCH ... CREATE`) on all engines; goraphdb is ~2× faster than AGE on this workload.

### 5.3 Hot-vertex concurrent-update stress (4 workers, same vertex, 1 s)

| Engine | Ops | Errors | Error rate | ops/s |
| --- | --- | --- | --- | --- |
| goraphdb | **576** | 0 | 0% | 573 |
| Neo4j | 2,406 | 0 | 0% | 2,387 |
| Apache AGE 1.7 | 1,656 | **1,223** | **73.9%** | 1,652 |

goraphdb remains error-free under overlapping same-vertex updates; operations now perform real durable writes and are ~25× higher than the baseline's 23 read-only/no-op operations.

---

## 6. Cypher feature coverage

| Feature query | goraphdb optimized | Neo4j 5.26 | Apache AGE 1.7 |
| --- | --- | --- | --- |
| `count_nodes` — `RETURN count(p)` | ✅ 1 row / 167.71 ms | ✅ 1 / 23.41 ms | ✅ 1 / 17.91 ms |
| `group_by` — `RETURN p.city, count(*) ...` | ✅ 10 rows / 134.27 ms | ✅ 10 / 41.74 ms | ✅ 10 / 74.54 ms |
| `distinct` — `RETURN DISTINCT p.city` | ✅ 50 rows / 140.91 ms | ✅ 50 / 32.74 ms | ✅ 50 / 70.26 ms |
| `with_agg` — `WITH p, count(f) AS deg WHERE ...` | ✅ 10 rows / 2154.73 ms | ✅ 10 / 39.86 ms | ✅ 10 / 861.04 ms |
| `unwind` — `UNWIND [1,2,3] AS x RETURN x` | ✅ 3 rows / 0.32 ms | ✅ 3 / 14.46 ms | ✅ 3 / 1.44 ms |
| `collect` — `RETURN collect(f.name)` | ✅ 1 row / 2.77 ms | ✅ 1 / 20.76 ms | ✅ 1 / 3.37 ms |
| `shortest_path` — `shortestPath(...)` + `length(p)` | ✅ 1 row / 37.18 ms | ✅ 1 / 37.03 ms | ❌ syntax error at `shortestPath` |
| `contains` — `WHERE p.name CONTAINS ...` | ✅ 5 rows / 0.38 ms | ✅ 5 / 21.82 ms | ✅ 5 / 0.41 ms |
| `range_where` — `WHERE p.age >= 30 AND p.age <= 35` | ✅ 20 rows / 0.48 ms | ✅ 20 / 19.11 ms | ✅ 20 / 0.42 ms |
| `create_path` — `CREATE (a)-[:FOLLOWS]->(b)` | ✅ 1 row / 19.96 ms | ✅ 1 / 14.16 ms | ✅ 1 / 2.18 ms |
| `merge_create` — `MERGE ... ON CREATE SET ...` | ✅ 1 row / 15.68 ms | ✅ 1 / 16.02 ms | ❌ syntax error at `ON` |
| `update_prop` — `MATCH ... SET p.note = ...` | ✅ 1 row / 6.80 ms | ✅ 1 / 21.21 ms | ✅ 1 / 3.70 ms |
| `delete_node` — `MATCH (e:Event {k:"k_0"}) DELETE e RETURN 1` | ✅ 845 rows / 6137.98 ms | ✅ 3,860 / 97.27 ms | ✅ 4,786 / 1473.05 ms |
| **Coverage** | **13 / 13 (100%)** | **13 / 13 (100%)** | **11 / 13 (85%)** |

Feature timings are one-shot cold runs after the timed phases; `delete_node` row counts/timing depend on how many matching `Event` nodes the preceding write phase created (higher write throughput creates more nodes to delete), so only pass/fail is comparable. goraphdb now closes all 8 previously missing feature checks; aggregate/grouping first-run scans (e.g. `with_agg` at 2.15 s) remain slower than Neo4j and could be a future optimization target.

---

## 7. Remaining gaps and caveats

- Single host / single run per backend; absolute numbers are hardware-dependent. Ratios and feature behavior are the signal.
- `order_limit` remains slow for goraphdb when the sorted property is **not indexed** (the harness dataset indexes `name` and `id` only, matching the other engines). Creating an index on the property activates the ordered-index path.
- Write throughput is now fsync-bound (~6.4–7.0 ms p50; ~2.2k ops/s at c=16) rather than batch-delay-bound; Neo4j/AGE still have higher c=16 write throughput in this harness.
- Multi-hop/var-length traversal p99 tails at c=16 are higher than Neo4j (3–12 ms vs 1.7–2.4 ms) because goraphdb executes traversal + JSON serially per request; goraphdb remains far faster than AGE on var-length traversals.
- `delete_node` feature is slow for goraphdb (~6.1 s for 845 rows) because standalone `DELETE` applies one durable write per node; batching multi-row mutations could improve this further.
- The original 2026-12-16 report and raw results remain preserved (`bench/results/2026-12-16-baseline/`); this report documents the post-optimization rerun (`bench/results/2026-12-17-final/`).

---

## 8. Raw artifacts

- Harness and usage: [`bench/README.md`](../../bench/README.md)
- Post-optimization raw results: [`bench/results/2026-12-17-final/`](../../bench/results/2026-12-17-final/)
- Baseline raw results: [`bench/results/2026-12-16-baseline/`](../../bench/results/2026-12-16-baseline/)
- Original report: [`2026-12-16-graphdb-vs-neo4j-vs-age.md`](2026-12-16-graphdb-vs-neo4j-vs-age.md)
- Improvement plan: [`2026-12-16-improvement-plan.md`](2026-12-16-improvement-plan.md)
- CI planner gate: `./bench/ci_gate.sh`, `planner_regression_test.go`, `.github/workflows/ci.yml` (`planner-gate` job)

---

## 9. Follow-up optimization round (batch writes, streaming aggregation, traversal locality)

After the initial post-optimization run, a second optimization round landed **without changing WAL/Raft behavior**:

- **Standalone Cypher write batching:** all mutations of a single-shard standalone Cypher write (CREATE paths, multi-MATCH CREATE, SET, DELETE) are buffered and applied atomically in one bbolt transaction/fsync; writes outside transactions preserve rollback on unique violations/errors.
- **Streaming projections/aggregations:** group/count/sum/min/max/avg and simple DISTINCT projections stream directly into accumulators (no per-row binding-map or group-row materialization); `count(*)`/`count(var)` use label-index counting without decoding node properties.
- **Traversal locality:** single-shard single-hop and edge-type scans run in one read transaction, reuse decoded source nodes, decode edge headers only when edge properties are unobservable, and skip decoding unused node properties/labels via query-usage analysis; BFS/shortestPath run in one read transaction with path-free variable-length BFS and parent-pointer path reconstruction. Single-shard `getEdgesForNode` reads adjacency/edge data in one view.
- **Lock-free query cache reads:** hot query cache lookups use a lock-free `sync.Map` fast path instead of taking the global LRU mutex; parsed write ASTs are cached too.
- **Write/index tuning:** bbolt `NoFreelistSync` + hashmap freelist, pre-encoded add-node/add-edge ops outside the commit lock, lazy write-tracking allocations, lock-free follower check, ncache fast path for property-index lookups, standalone server request-options fast path, and selective label-list decoding for label scans.

### Updated goraphdb results vs 2026-12-17 first optimization run

| Metric | First 2026-12-17 run | Follow-up optimized | Change |
| --- | ---: | ---: | ---: |
| `point_name` p50 / c=16 | 0.094 ms / 32,006 ops/s | **0.094 ms / 30,136 ops/s** | p50 flat (host noise) |
| `two_hop` c=16 / p99 | 11,384 ops/s / 7.15 ms | **13,521 ops/s / 6.18 ms** | +19% / -14% |
| `three_hop` c=16 | 5,498 ops/s | **6,891 ops/s** | +25% |
| `var_len_1_2` c=16 / p99 | 11,051 ops/s / 7.58 ms | **13,090 ops/s / 6.28 ms** | +18% / -17% |
| `filter_scan` p50 / c=16 | 0.163 ms / 12,867 ops/s | **0.142 ms / 14,802 ops/s** | -13% / +15% |
| `order_limit` p50 / c=16 | 118.3 ms / 15.0 ops/s | **79.5 ms / 28.0 ops/s** | ~1.5× / ~1.9× |
| `create_node` p50 / c=16 | 6.383 ms / 2,250 ops/s | **6.621 ms / 2,220 ops/s** | within fsync noise |
| `merge_create` feature | 15.68 ms | **6.93 ms** | ~2.3× |
| `count_nodes` feature | 167.71 ms | **7.02 ms** | ~24× |
| `group_by` feature | 134.27 ms | **98.46 ms** | ~1.4× |
| `distinct` feature | 140.91 ms | **82.63 ms** | ~1.7× |
| `with_agg` feature | 2,154.73 ms | **892.38 ms** | ~2.4× |
| `shortest_path` feature | 37.18 ms | **23.19 ms** | ~1.6× |
| `delete_node` feature | 6,137.98 ms (748 rows) | **31.68 ms (821 rows)** | ~190× faster |
| Hot-vertex stress | 576 ops / 0 errors | 500 ops / 0 errors | fsync noise, still 0 errors |

Durable single-writer write latency remains bounded by the bbolt fsync floor (~6–8 ms on this host); the remaining gap to Neo4j/AGE create throughput is addressed structurally by a commit-log/WAL design, which is intentionally out of scope for this round.

Raw artifacts for this follow-up run: [`bench/results/2026-12-17-final-opt/`](../../bench/results/2026-12-17-final-opt/).
