# goraphdb vs Neo4j 5.26 vs Apache AGE 1.7 — 100k-node / 550k-edge benchmark

**Date:** 2026-12-16  
**Dataset:** 100,000 `Person` + 10,000 `Movie` nodes; 500,000 `FOLLOWS` + 50,000 `ACTED_IN` edges  
**Engines:** goraphdb at the repository working tree (`github.com/mstrYoda/goraphdb`), Neo4j 5.26 Community (Bolt), Apache AGE 1.7 on PostgreSQL 17  
**Harness:** [`bench/`](../../bench/README.md) — raw results in [`bench/results/`](../../bench/results/)

---

## 1. Executive summary

| Question | Answer |
| --- | --- |
| Where is goraphdb best? | Smallest on-disk footprint (**260 MiB** vs AGE 309 MiB and Neo4j 569 MiB), smallest idle RAM (**8 MiB** vs AGE 164 MiB and Neo4j 2.34 GiB), single embeddable Go binary with no external runtime, and working Cypher `MERGE ... ON CREATE/ON MATCH` + path `CREATE` + `OPTIONAL MATCH` + `DELETE` that AGE partially lacks. Its concurrent overlapping writes are also error-free (20 ops/s), unlike AGE's `Entity failed to be updated` failures. |
| Where is goraphdb worst? | **Every labeled read query is ~104–122 ms p50**, ~400–1300× slower than Neo4j/AGE on indexed reads, because the planner materializes all 100k label members before applying property-index lookups and `LIMIT`. At 16 concurrent clients throughput collapses to **~15–17 ops/s** with **1.4–1.7 s p99 latency**. It also has the lowest Cypher feature coverage (**5/13**, 38%) and lower write throughput (**828–932 ops/s** for create/MERGE/edge vs Neo4j 8.5k–26k/s and AGE 2.3k–3.1k/s), plus the slowest bulk load (**7.87 s** vs AGE 3.86 s and Neo4j ~1.9 s import+index). |
| Best overall in this workload | **Neo4j** — full 13/13 Cypher coverage, 0.20–0.39 ms p50 indexed/1–3-hop reads, 13.5k–28k ops/s, 8.5k–26.7k ops/s writes, no write-concurrency errors, fastest import — at the cost of the highest RAM (2.34–2.58 GiB) and largest disk (569 MiB). |
| Biggest hidden risk in goraphdb | The read pathology is a **planner ordering bug**, not a fundamental storage limit: the same node lookup without a label was previously observed at ~0.6 ms server execution time. Fixing planner/index selection + streaming label scans is the single highest-leverage change (see [improvement plan](2026-12-16-improvement-plan.md)). |

---

## 2. Environment and methodology

- **Host:** Apple Silicon macOS (arm64), Docker 29.8.2, 12 CPUs, ~12.6 GB RAM.
- **Isolation:** one backend at a time, each on a fresh named volume, each container limited to `--cpus=4 --memory=4g`.
- **Protocols:** goraphdb HTTP `POST /api/cypher` (JSON), Neo4j official Go Bolt driver (`bolt://127.0.0.1:7476`), AGE via `pgx/v5` PostgreSQL protocol wrapped in `ag_catalog.cypher(...)`.
- **Timing methodology:** 1 s global prewarm + 1 s per-phase warmup; 5 s measurement window per query; latency phase at concurrency 1; throughput phase at concurrency 16 with each worker cycling a disjoint slice of the 16-literal variant pool. Percentiles are nearest-rank over client-observed wall time per operation (network + protocol + execution + result transfer). Sample counts (`ops`) are stored in each JSON stats object.
- **Writes:** concurrent workers use disjoint query variants to avoid artificial same-row contention; a separate 1 s `stress.overlapping_set` probe deliberately updates the same vertex from 4 workers to measure concurrency-control behavior.
- **Load paths:** goraphdb public Go API (`Tx.AddNodeWithLabels` + `AddEdgeBatch`, `NoSync=true` offline) + post-load indexes; Neo4j `neo4j-admin database import full` + online constraint/index setup; AGE direct PostgreSQL `COPY` + sequence advancement + indexes. The server always runs with goraphdb's durable default (`-storage-sync sync`).
- Full query definitions, index schemas, and fairness notes are in [`bench/README.md`](../../bench/README.md).

---

## 3. Bulk load and resource footprint

### Bulk load (100k nodes, 550k edges, indexes included where noted)

| Metric | goraphdb | Neo4j 5.26 | Apache AGE 1.7 |
| --- | --- | --- | --- |
| Import/COPY engine time | 7.867 s total (nodes+edges ~3.3 s, unique index 2.961 s, secondary indexes 1.550 s) | 1.318 s `IMPORT DONE` (nodes 336 ms, rels 295 ms, linking 198 ms, post 301 ms) | 3.861 s total (COPY 3.080 s, sequence `setval` 48 ms, indexes 696 ms) |
| Post-load online index setup | included above | +0.560 s (unique constraint + 3 indexes, `db.awaitIndexes`) | included above |
| Engine-reported load + indexes | **7.87 s** | **~1.88 s** (1.318 + 0.560) | **3.86 s** |
| Wrapper wall time (incl. container/CLI overhead) | 8.23 s | 3.66 s (import wall 3.10 s + setup 0.56 s) | 4.01 s |
| Relative to fastest | 4.2× slower than Neo4j (engine), 2.0× slower than AGE | Fastest | 2.05× slower than Neo4j |

Notes:
- Neo4j `import_wall_ms=3103` includes `docker compose run` container startup; the engine itself reports `IMPORT DONE in 1s 318ms`, with peak import memory 1.004 GiB. The separate online setup took 560 ms after the server started.
- goraphdb's load time is dominated by post-load index construction: `CreateUniqueConstraint` took 2.96 s and two secondary indexes took 1.55 s. Node/edge insertion itself is ~3.3 s. The loader has no labeled `AddNodeBatch` API (it uses per-batch `Tx.AddNodeWithLabels`), and the benchmark's unique-constraint builder performs one bbolt write transaction per index entry.
- AGE's COPY path is fast (3.86 s including indexes), but required manual sequence advancement after raw COPY so later `CREATE` statements would not collide with imported graphids.

### Resource footprint (Docker cgroup limit 4 CPUs / 4 GiB)

| Resource | goraphdb | Neo4j 5.26 | Apache AGE 1.7 |
| --- | --- | --- | --- |
| Idle RAM after load/startup | **8.1 MiB** (0.20%) | **2.343 GiB** (58.56%) | **163.9 MiB** (4.00%) |
| RAM after full benchmark | 408.7 MiB (9.98%) | 2.584 GiB (64.61%) | **182.0 MiB** (4.44%) |
| Data volume disk usage | **273,018,906 B ≈ 260.4 MiB** | 596,254,887 B ≈ 568.6 MiB | 324,004,559 B ≈ 309.0 MiB |
| Container block I/O (post-bench, read/write) | 274 MB / 252 MB | 140 MB / 360 MB | 86.9 MB / 705 MB |
| Internal memory config | Go runtime, cache budget 128 MB, mmap initial 256 MB | JVM heap 2 g + page cache 1 g | `shared_buffers=1GB`, `work_mem=64MB`, `maintenance_work_mem=1GB`, `effective_cache_size=3GB` |

Observations:
- goraphdb is the clear winner on idle memory and disk size (smallest data volume, ~46% of Neo4j's).
- After the benchmark goraphdb's RSS rises from 8 MiB to ~409 MiB (Go heap/GC retention and caches) — still ~6× below Neo4j, but **higher than AGE's ~182 MiB**. AGE's memory footprint is conservative and stable.
- Neo4j's 2g heap + 1g page cache configuration pre-allocates/commits most of its 4 GiB budget; its memory is predictable but by far the highest.

---

## 4. Read performance

### 4.1 Sequential latency (concurrency 1), p50 / p95 / p99 in ms

| Query | goraphdb p50 / p95 / p99 | Neo4j p50 / p95 / p99 | AGE p50 / p95 / p99 |
| --- | --- | --- | --- |
| `point_name` | 114.239 / 121.102 / 127.689 | 0.226 / 0.354 / 0.927 | **0.089 / 0.113 / 0.171** |
| `point_id` | 115.815 / 125.661 / 128.285 | 0.212 / 0.259 / 0.336 | **0.089 / 0.125 / 0.181** |
| `where_name` | 116.409 / 122.819 / 145.670 | 0.213 / 0.261 / 0.339 | **0.086 / 0.119 / 0.175** |
| `one_hop` | 115.087 / 123.214 / 173.634 | 0.230 / 0.288 / 0.388 | **0.107 / 0.138 / 0.206** |
| `two_hop` | 112.800 / 120.847 / 190.026 | **0.293 / 0.382 / 0.514** | 136.041 / 138.763 / 141.427 |
| `three_hop` | 114.043 / 122.780 / 190.542 | **0.388 / 0.537 / 0.637** | 246.484 / 253.186 / 256.406 |
| `var_len_1_2` | 112.445 / 125.976 / 184.560 | **0.307 / 0.404 / 0.528** | 161.248 / 162.268 / 163.185 |
| `neighborhood` | 113.504 / 118.493 / 119.904 | **0.221 / 0.287 / 0.375** | 9.826 / 10.135 / 10.399 |
| `acted_in` | 111.850 / 118.696 / 123.800 | 0.203 / 0.262 / 0.331 | **0.096 / 0.123 / 0.184** |
| `optional_match` | 113.798 / 125.174 / 126.639 | 0.201 / 0.255 / 0.336 | **0.095 / 0.122 / 0.185** |
| `label_scan` | 104.760 / 111.988 / 117.636 | 0.265 / 0.344 / 0.470 | **0.092 / 0.122 / 0.171** |
| `filter_scan` | 103.917 / 112.223 / 115.132 | 0.266 / 0.342 / 0.459 | **0.106 / 0.135 / 0.191** |
| `order_limit` | 122.242 / 127.022 / 129.064 | **8.958 / 9.485 / 10.191** | 60.802 / 62.766 / 63.463 |

**Main finding:** goraphdb's latency is almost flat at ~112–116 ms across every labeled query type, regardless of whether the query is a unique point lookup, a 1-hop traversal, or a 3-hop traversal. This is the signature of a fixed per-query label materialization cost rather than traversal cost.

**Root cause (confirmed by code inspection):**
1. `cypher_exec.go:458` `execNodeMatch` runs **Optimization 0** (`cypher_exec.go:469-520`) whenever the pattern has a label: it calls `db.FindByLabel(nodePat.Labels[0])` and filters inline props/`WHERE` afterwards. Property-index lookups (`Optimization 1a/1b/2` at `cypher_exec.go:536-560`) are never reached for labeled patterns.
2. `label.go:277-323` `FindByLabel` scans the entire label index and decodes every node's msgpack properties and labels into a slice — for `Person`, all 100,000 nodes — **before** any filter or `LIMIT` is applied.
3. `cypher_exec.go:1082-1105` `findCandidates` repeats the same label-first ordering, so `one_hop`, `two_hop`, `three_hop`, `var_len_1_2`, `neighborhood`, `acted_in`, and `optional_match` all pay the same 100k-node materialization cost on their starting node.
4. `label_scan` and `filter_scan` are also ~104 ms because even `LIMIT 20` cannot stop the `FindByLabel` materialization; `filter_scan` (no index on `age`) still loads all 100k nodes before evaluating the filter.
5. `order_limit` (unsorted `age` top-k) is 122 ms because there is no ordered/range index and it also pays the label materialization.

**Comparison:**
- Neo4j: 0.20–0.39 ms p50 for all indexed/1–3-hop queries; `order_limit` 8.96 ms (the only >1 ms read).
- AGE: 0.086–0.107 ms p50 for indexed/1-hop queries (fastest), but its variable-length traversals are poorly optimized in this setup: `two_hop` 136 ms, `three_hop` 246 ms, `var_len_1_2` 161 ms, `neighborhood` 9.8 ms, `order_limit` 60.8 ms.
- goraphdb is **~500× slower than Neo4j and ~1,300× slower than AGE** on `point_name` p50 (114 ms vs 0.226 ms vs 0.089 ms), and ~395–1,140× slower on `label_scan`.

### 4.2 Throughput at concurrency 1 and 16

Cell format: **c=1 ops/s / c=16 ops/s (per-op p99 latency at c=16)**. The c=1 ops/s is computed from the same sequential latency window; c=16 is the concurrent throughput phase.

| Query | goraphdb c=1 / c=16 (p99) | Neo4j c=1 / c=16 (p99) | AGE c=1 / c=16 (p99) |
| --- | --- | --- | --- |
| `point_name` | 8.7 / 15.8 (1602.15 ms) | 4,001 / 23,331 (1.75 ms) | **10,828 / 47,351 (0.67 ms)** |
| `point_id` | 8.6 / 15.9 (1676.18 ms) | 4,623 / 28,117 (1.29 ms) | **10,547 / 48,304 (0.64 ms)** |
| `where_name` | 8.5 / 15.8 (1681.59 ms) | 4,616 / 27,910 (1.24 ms) | **10,878 / 49,567 (0.65 ms)** |
| `one_hop` | 8.6 / 15.8 (1658.40 ms) | 4,232 / 26,014 (1.39 ms) | **8,973 / 43,476 (0.71 ms)** |
| `two_hop` | 8.7 / 15.8 (1592.57 ms) | **3,301 / 17,506 (1.70 ms)** | 7.3 / 18.5 (1790.16 ms) |
| `three_hop` | 8.6 / 15.7 (1489.83 ms) | **2,497 / 13,534 (2.36 ms)** | 4.0 / 10.4 (3844.66 ms) |
| `var_len_1_2` | 8.7 / 15.5 (1520.01 ms) | **3,162 / 16,434 (1.78 ms)** | 6.2 / 16.3 (1491.83 ms) |
| `neighborhood` | 8.8 / 15.6 (1707.44 ms) | **4,394 / 24,982 (1.44 ms)** | 101.6 / 297.0 (98.79 ms) |
| `acted_in` | 8.9 / 15.9 (1413.71 ms) | 4,773 / 26,919 (1.27 ms) | **9,998 / 46,594 (0.66 ms)** |
| `optional_match` | 8.8 / 15.5 (1592.99 ms) | 4,875 / 26,410 (1.30 ms) | **10,018 / 46,124 (0.67 ms)** |
| `label_scan` | 9.5 / 16.7 (1502.67 ms) | 3,651 / 19,600 (1.54 ms) | **10,361 / 47,543 (0.65 ms)** |
| `filter_scan` | 9.5 / 16.5 (1522.14 ms) | 3,652 / 19,543 (1.55 ms) | **9,012 / 44,747 (0.69 ms)** |
| `order_limit` | 8.2 / 14.8 (1648.09 ms) | **115.2 / 378.1 (92.85 ms)** | 16.4 / 24.6 (1382.95 ms) |

**goraphdb concurrency collapse:** 16 workers on a 4-CPU container only improve throughput from ~8.7 ops/s (sequential 114 ms) to **~15.8 ops/s** (~1.8×) and blow up per-op p99 to **1.4–1.7 s**. Each worker spends ~100 ms of CPU decoding 100k nodes; 16 concurrent streams saturate the 4 CPUs and Go's scheduler/GC, producing queueing latency 10–15× the sequential latency. This is a direct consequence of the full-label materialization on every query, not an inherent limitation of the dataset size.

**AGE's own weaknesses visible here:** variable-length 2/3-hop and `var_len_1_2` collapse to 10–18 ops/s with 1.5–3.8 s p99, and `neighborhood` is only 297 ops/s (98.8 ms p99); `order_limit` is 24.6 ops/s (1.38 s p99). Neo4j handles all traversal/sort queries at thousands to tens of thousands ops/s.

---

## 5. Write performance

### 5.1 Sequential latency (concurrency 1), p50 / p95 / p99 in ms

| Query | goraphdb p50 / p95 / p99 | Neo4j p50 / p95 / p99 | AGE p50 / p95 / p99 |
| --- | --- | --- | --- |
| `create_node` | 17.090 / 20.044 / 23.531 | **0.811 / 1.141 / 2.021** | 1.024 / 4.123 / 5.628 |
| `set_prop` | 115.307 / 119.963 / 123.495 | **0.205 / 0.261 / 0.329** | 2.023 / 4.804 / 6.980 |
| `merge_upsert` | 17.321 / 20.975 / 28.249 | **0.204 / 0.257 / 0.336** | error (syntax at `ON`) |
| `create_edge` | 17.350 / 20.113 / 22.697 | **0.813 / 1.229 / 3.604** | 2.532 / 3.750 / 4.286 |

`set_prop` in goraphdb is 115 ms because it is a labeled `MATCH (p:Person {name: ...}) SET ...` and hit the same label-scan planner bug; `update_prop` in the feature suite is likewise 116.8 ms. The pure write operations (`create_node`, `merge_upsert`, `create_edge` REST) are ~17 ms p50.

### 5.2 Throughput at concurrency 1 and 16

Cell format: **c=1 ops/s / c=16 ops/s (per-op p99 latency at c=16)**.

| Query | goraphdb c=1 / c=16 (p99) | Neo4j c=1 / c=16 (p99) | AGE c=1 / c=16 (p99) |
| --- | --- | --- | --- |
| `create_node` | 58.0 / 932.4 (23.97 ms) | **1,157 / 8,476 (5.76 ms)** | 536.7 / 2,912 (16.71 ms) |
| `set_prop` | 8.7 / 15.7 (1609.15 ms) | **4,759 / 26,667 (1.29 ms)** | 362.2 / 3,146 (11.08 ms) |
| `merge_upsert` | 56.8 / 827.9 (24.61 ms) | **4,780 / 26,050 (1.38 ms)** | error (syntax at `ON`) |
| `create_edge` | 57.3 / 861.5 (24.26 ms) | **1,093 / 9,646 (3.74 ms)** | 363.1 / 2,258 (32.30 ms) |

Observations:
- Neo4j is fastest on every write (8.5k–26.7k ops/s), with sub-millisecond p50 for property updates/MERGE.
- goraphdb's durable single-writer path delivers ~830–930 ops/s for node/MERGE/edge creation — functional and stable (no errors), but 2.4–3.3× slower than AGE and 9–31× slower than Neo4j. `set_prop` collapses to 15.7 ops/s purely due to the planner scan bug.
- AGE is ~2.3k–3.1k ops/s on the writes it supports, but **does not support `MERGE ... ON MATCH SET` syntax** (feature error `syntax error at or near "ON"`).
- goraphdb's `create_edge` is measured through its REST `/api/edges` endpoint because its Cypher parser does not support two `MATCH` clauses followed by `CREATE` on existing nodes. It returns 0 rows by design in this path, whereas Cypher engines return row count 1.

### 5.3 Hot-vertex concurrent-update stress (4 workers, same `Person_0`, 1 s)

| Engine | Ops | Errors | Error rate | ops/s | Notes |
| --- | --- | --- | --- | --- | --- |
| goraphdb | 23 | 0 | 0% | 20.0 | Correct, but serialized behind the slow labeled MATCH (~115 ms) |
| Neo4j | 2,266 | 0 | 0% | 2,249.3 | Correct and fast |
| Apache AGE 1.7 | 1,710 | **1,274** | **74.5%** | 1,709.2 | `ERROR: Entity failed to be updated: 3` (SQLSTATE XX000) |

This probe intentionally targets the same vertex from all workers (the timed `set_prop` phase uses disjoint variants across workers). AGE 1.7's failure is a real concurrency limitation exposed by overlapping updates; goraphdb has no such correctness issue, though its current latency limits throughput.

---

## 6. Cypher feature coverage

| Feature query | goraphdb | Neo4j 5.26 | Apache AGE 1.7 |
| --- | --- | --- | --- |
| `count_nodes` — `RETURN count(p)` | ❌ exec: unknown function `count` | ✅ ok (19.24 ms) | ✅ ok (19.81 ms) |
| `group_by` — `RETURN p.city, count(*) ... ORDER BY count(*) DESC` | ❌ parser: unexpected token `*` | ✅ ok (38.52 ms) | ✅ ok (73.57 ms) |
| `distinct` — `RETURN DISTINCT p.city` | ❌ parser: unexpected token `IDENT` | ✅ ok (31.45 ms) | ✅ ok (81.33 ms) |
| `with_agg` — `WITH p, count(f) AS deg WHERE deg >= 5 ...` | ❌ parser: expected `RETURN` got `IDENT` | ✅ ok (38.91 ms) | ✅ ok (920.13 ms) |
| `unwind` — `UNWIND [1,2,3] AS x RETURN x` | ❌ parser: expected `MATCH` got `IDENT` | ✅ ok (15.38 ms) | ✅ ok (0.72 ms) |
| `collect` — `RETURN collect(f.name)` | ❌ exec: unknown function `collect` | ✅ ok (19.36 ms) | ✅ ok (3.65 ms) |
| `shortest_path` — `shortestPath((a)-[:FOLLOWS*..5]->(b))` + `length(p)` | ❌ parser error at `,`/`shortestPath` | ✅ ok (37.09 ms) | ❌ syntax error at `shortestPath` |
| `contains` — `WHERE p.name CONTAINS "Person_1"` | ❌ parser: expected `RETURN` got `IDENT` | ✅ ok (17.43 ms) | ✅ ok (0.62 ms) |
| `range_where` — `WHERE p.age >= 30 AND p.age <= 35` | ✅ ok (105.37 ms) | ✅ ok (21.70 ms) | ✅ ok (0.48 ms) |
| `create_path` — `CREATE (a)-[:FOLLOWS]->(b)` | ✅ ok (51.47 ms) | ✅ ok (15.99 ms) | ✅ ok (3.18 ms) |
| `merge_create` — `MERGE ... ON CREATE SET ...` | ✅ ok (158.19 ms) | ✅ ok (14.90 ms) | ❌ syntax error at `ON` |
| `update_prop` — `MATCH ... SET p.note = ...` | ✅ ok (116.78 ms) | ✅ ok (19.42 ms) | ✅ ok (4.91 ms) |
| `delete_node` — `MATCH (e:Event {k:"k_0"}) DELETE e RETURN 1` | ✅ ok (6.73 ms, 339 rows) | ✅ ok (104.23 ms, 3,439 rows) | ✅ ok (146.69 ms, 1,495 rows) |
| **Coverage** | **5 / 13 (38%)** | **13 / 13 (100%)** | **11 / 13 (85%)** |

Additional observed gaps / notes:
- **goraphdb missing (8):** aggregations (`count`, `collect`), `count(*)` parsing, `DISTINCT`, `WITH`, `UNWIND`, `CONTAINS`, `shortestPath`, fixed multi-node/multi-rel pattern chains (e.g. `(a)-[:FOLLOWS]->(b)-[:FOLLOWS]->(c)` returns `unsupported pattern with 3 nodes and 2 relationships`), and two-`MATCH` + `CREATE` edge statements in Cypher (hence the REST fallback for `create_edge`).
- **goraphdb working but slow:** `range_where` (105 ms), `update_prop` (117 ms), `merge_create` (158 ms), `create_path` (51 ms) all still depend on the planner full-scan bug. The functional coverage is real: `MERGE ... ON CREATE SET` / `ON MATCH SET`, `OPTIONAL MATCH`, `CREATE` paths, `SET`, `DELETE`, `SKIP`, `ORDER BY ... LIMIT` work.
- **AGE missing:** `shortestPath()` and `MERGE ... ON CREATE/ON MATCH SET` (also fails the write-phase `merge_upsert`). AGE does support `OPTIONAL MATCH`, aggregations, `DISTINCT`, `WITH`, `UNWIND`, `collect`, `CONTAINS`, range predicates, paths, and `DELETE`.
- `delete_node` row counts differ because the write phases created different numbers of `Event {k:"k_0"}` nodes per engine (higher throughput → more nodes to delete); the ms timing is therefore not directly comparable across engines — only pass/fail is.

---

## 7. Where goraphdb is better vs worse

### Better than Neo4j and/or AGE
1. **Resource efficiency (idle & disk):** 8 MiB idle RSS and 260 MiB disk are best-in-class; ~291× less idle RAM than Neo4j and ~2.2× less disk than Neo4j. Post-benchmark RSS rises to 409 MiB but stays far below Neo4j; AGE remains lower post-benchmark (182 MiB).
2. **Operational simplicity:** single static Go binary (distroless image) with embedded storage — no JVM, no PostgreSQL server, no Bolt/pgx client dependency for embedders.
3. **Real Cypher write features where AGE falls short:** `MERGE ... ON CREATE SET` and `ON MATCH SET` work (feature + write phase) while AGE 1.7 rejects the syntax; `OPTIONAL MATCH`, `CREATE` paths, `SET`, `DELETE` work too.
4. **Write concurrency correctness:** overlapping same-vertex `SET` had 0/23 errors on goraphdb and 0/2,266 on Neo4j, while AGE failed 1,274/1,710 operations with `Entity failed to be updated: 3`.
5. **Predictable small-data footprint for embedded/edge use:** the dataset loads into 260 MiB and the server runs in 8 MiB idle, which is attractive for local/embedded deployments where Neo4j's JVM floor is prohibitive.

### Worse than Neo4j and/or AGE
1. **All indexed read patterns are ~100 ms** — `point_name`, `point_id`, `where_name`, `acted_in`, `optional_match`, scans, 1/2/3-hop, var-length, neighborhood. Root cause is the planner Optimization 0 / `findCandidates` label-first ordering + `FindByLabel` full materialization (`cypher_exec.go:458-560`, `cypher_exec.go:1082-1105`, `label.go:277-323`). This also poisons `set_prop`, `update_prop`, `range_where`, and `merge_create`.
2. **Concurrency tail latency collapses:** 16-client throughput ~15–17 ops/s, 1.4–1.7 s p99, only ~1.8× sequential improvement; Neo4j 13.5k–28k ops/s (1–2.4 ms p99) and AGE 43k–49.6k ops/s (0.65–0.71 ms p99) on indexed reads.
3. **Cypher coverage 5/13 (38%)** vs Neo4j 13/13 and AGE 11/13; missing core analytics (`count`, `count(*)`, `collect`, `DISTINCT`, `WITH`, `UNWIND`), string predicates (`CONTAINS`), `shortestPath`, fixed multi-hop chains, and multi-`MATCH` edge creation in Cypher.
4. **Write throughput 2.4–3.3× lower than AGE and 9–31× lower than Neo4j** (828–932 ops/s vs Neo4j 8.5k–26.7k/s); sequential create/MERGE/edge p50 ~17 ms. `set_prop` is 115 ms / 15.7 ops/s due to the planner bug.
5. **Slowest bulk load** (7.87 s vs Neo4j ~1.88 s, AGE 3.86 s), with 2.96 s spent in `CreateUniqueConstraint` alone and no labeled batch node insert API.
6. **Unindexed sort/range weakness:** `order_limit` 122 ms vs Neo4j 8.96 ms and AGE 60.8 ms; no ordered/range index support; `filter_scan` and `range_where` scan all 100k Person nodes.
7. **HTTP/JSON-only protocol + graph payload cost:** every `/api/cypher` response runs `extractGraphData` (`server/server.go:391-431`), which scans all result rows and, for returned node values, calls `db.OutEdges` per node to build a UI graph payload even for API clients that only need scalars. The benchmark's scalar queries understate this overhead for `RETURN n` workloads. No Bolt/binary protocol option.

### Comparative context (not goraphdb-specific)
- **Neo4j:** strongest overall (all features, fast indexed/traversal reads, highest write throughput, clean stress), but highest RAM (2.34–2.58 GiB) and disk (569 MiB); `order_limit` 8.96 ms is its slowest read.
- **Apache AGE:** fastest indexed point reads (~0.086–0.107 ms p50, ~47–50k ops/s) and low RAM/disk, fast COPY, but severe var-length traversal slowdown (136–246 ms p50, 10–18 ops/s at c=16), slow `order_limit` (60.8 ms) and `with_agg` (920 ms), no `ON CREATE/ON MATCH` or `shortestPath`, undirected untyped `-[r]-` hung (>2.5 min in pre-benchmark probes), and 74.5% errors under overlapping same-vertex updates.

---

## 8. Caveats

- Single host, single run per backend, 4 CPU/4 GB containers; absolute numbers are hardware-dependent. Engine ratios and feature behavior are the intended signal.
- Internal memory configuration differs by engine (Neo4j heap+pagecache, AGE PostgreSQL buffers, goraphdb Go runtime defaults); all were given the same cgroup limits and no per-engine micro-tuning beyond defaults documented in `bench/README.md`.
- Reads and writes are single-query autocommit requests; batched transaction throughput is not measured.
- `delete_node` feature timing and row count depend on how many Event nodes the preceding write phase created, so only success/failure is comparable.
- The goraphdb `set_prop`/`update_prop`/`range_where`/`merge_create` measurements are dominated by the same planner bug; they should be re-measured after the P0 planner fix.
- AGE's timed write phase uses disjoint variants across workers to avoid artificial same-row contention; its overlapping-update failure is quantified separately by the stress probe.

---

## 9. Raw artifacts

- Harness and usage: [`bench/README.md`](../../bench/README.md)
- Raw JSON: [`bench/results/goraphdb.json`](../../bench/results/goraphdb.json), [`bench/results/neo4j.json`](../../bench/results/neo4j.json), [`bench/results/age.json`](../../bench/results/age.json)
- Load logs: [`bench/results/load-goraphdb.txt`](../../bench/results/load-goraphdb.txt), [`bench/results/load-neo4j.txt`](../../bench/results/load-neo4j.txt), [`bench/results/load-age.txt`](../../bench/results/load-age.txt)
- Resource captures: [`bench/results/resources-goraphdb.txt`](../../bench/results/resources-goraphdb.txt), [`bench/results/resources-goraphdb-post.txt`](../../bench/results/resources-goraphdb-post.txt), [`bench/results/resources-neo4j.txt`](../../bench/results/resources-neo4j.txt), [`bench/results/resources-neo4j-post.txt`](../../bench/results/resources-neo4j-post.txt), [`bench/results/resources-age.txt`](../../bench/results/resources-age.txt), [`bench/results/resources-age-post.txt`](../../bench/results/resources-age-post.txt)
- Full orchestration log: [`bench/results/run.log`](../../bench/results/run.log)
- Prioritized improvement plan: [`docs/benchmarks/2026-12-16-improvement-plan.md`](2026-12-16-improvement-plan.md)
