# goraphdb improvement plan — prioritized

**Context:** Results from the 2026-12-16 benchmark against Neo4j 5.26 and Apache AGE 1.7
([comparison report](2026-12-16-graphdb-vs-neo4j-vs-age.md)). The goal is to close the
large performance and Cypher-coverage gaps **without sacrificing goraphdb's existing
strengths**:

- single static/embeddable Go binary, no JVM/PostgreSQL dependency;
- tiny idle footprint (8 MiB) and smallest disk usage (260 MiB);
- durable-by-default server behavior (`-storage-sync sync`);
- existing Cypher write support that AGE lacks (`MERGE ... ON CREATE SET` /
  `ON MATCH SET`, `OPTIONAL MATCH`, path `CREATE`, `SET`, `DELETE`);
- clean concurrency behavior (no overlapping-update errors).

---

## Priority summary

| Priority | Item | Expected impact | Effort |
| --- | --- | --- | --- |
| **P0-1** | Fix labeled-MATCH planner ordering (`execNodeMatch` + `findCandidates`) | ~100 ms → sub-ms/lower-ms reads; ~15 ops/s → hundreds/thousands ops/s; removes 1.5 s tail latency | S–M |
| **P0-2** | Stream label scans with predicate/LIMIT pushdown (no full materialization) | `label_scan`/`filter_scan`/unindexed LIMIT queries from ~104 ms to O(limit) | M |
| **P0-3** | Ordered/range property index + top-k `ORDER BY ... LIMIT` | `order_limit` 122 ms → single-digit ms; `range_where`/`filter_scan` index-backed | M–L |
| **P0-4** | Batch bulk load + unique-constraint build | Load 7.87 s → ~2–3 s (parity with AGE/Neo4j) | S–M |
| **P1-1** | Aggregations, grouping, `DISTINCT`, `WITH`, `UNWIND` | Closes 6/8 missing feature checks; unlocks analytics | L |
| **P1-2** | String predicates (`CONTAINS`, `STARTS WITH`, `ENDS WITH`) + `shortestPath` | Closes remaining 2 feature gaps; matches Neo4j/AGE coverage | M |
| **P1-3** | Fixed multi-hop patterns + multi-`MATCH` `CREATE` edges | Removes REST fallback for `create_edge`; natural Cypher expressiveness | M |
| **P1-4** | Write-path concurrency/commit optimization (group commit) | 830–930 ops/s → several k ops/s while keeping durability default | M–L |
| **P2-1** | Make graph-visualization payload opt-in; add binary/high-throughput protocol | Removes hidden per-row edge lookups; improves client latency/throughput | M–L |
| **P2-2** | Planner regression tests + CI benchmark gate | Prevents silent regressions of P0 fixes | S |

---

## P0 — Correctness and performance blockers

### P0-1. Fix labeled-MATCH planner ordering in `execNodeMatch` and `findCandidates`

**Evidence**
- `point_name`, `point_id`, `where_name`, `one_hop`, `acted_in`, `optional_match` all sit at
  **114–116 ms p50** on goraphdb vs 0.089–0.230 ms on Neo4j/AGE. The flat latency across
  point lookups and traversals shows a fixed per-query scan cost.
- At 16 concurrent clients goraphdb delivers only **15.5–16.7 ops/s** with **1.4–1.7 s
  p99**, because every request performs a CPU-heavy full-label decode on a 4-CPU container.
- Code path: `cypher_exec.go:458` `execNodeMatch` runs **Optimization 0**
  (`cypher_exec.go:469-520`) before property-index checks (`cypher_exec.go:536-560`).
  Optimization 0 calls `db.FindByLabel` (`label.go:277-323`), which loads and decodes all
  100,000 `Person` nodes (props + labels) into a slice before checking inline props,
  `WHERE`, or `LIMIT`.
- `findCandidates` (`cypher_exec.go:1082-1135`) has the same
  label-first ordering, so `one_hop`, `two_hop`, `three_hop`, `var_len_1_2`,
  `neighborhood`, `acted_in`, and `optional_match` also materialize the whole label before
  applying property indexes.
- Diagnostic basis: unlabeled `MATCH (p {name:"Person_0"})` was observed at ~0.6 ms server
  execution during harness construction, confirming the storage/index lookup is fast when
  not gated behind the label scan.

**Change**
1. In `execNodeMatch`, reorder planning:
   - If inline `nodePat.Props` or a simple `WHERE var.prop = literal` has an indexed
     property (`db.HasIndex`/unique constraint), use the index first
     (`execNodeMatchWithIndex` / `execNodeMatchWhereIndexed`), then verify labels on the
     small candidate set.
   - Prefer unique-constraint lookup when a unique `(label, property)` matches the inline
     equality; fall back to the generic secondary index.
   - Only fall back to label scan when no indexed equality applies.
2. In `findCandidates`, apply the same ordering: inline property index lookup before
   `FindByLabel`; filter returned candidates by all labels/inline props. Use unique
   constraint/index for traversal anchor nodes too.
3. Make the index lookup functions verify all required labels (avoid returning a node that
   has the property value but a different label).
4. Add a regression guard that proves the index path is chosen; e.g. unit test on a
   10k-node labeled graph asserts a query plan uses index lookup and does not call
   `FindByLabel`, or assert empirical latency/allocations (see P2-2).

**Expected impact**
- `point_name`/`point_id`/`where_name`/`acted_in`: ~114 ms → **<1 ms** (index lookup).
- `one_hop`/`neighborhood`/`optional_match`: ~114 ms → roughly a few ms or less depending
  on traversal (once start node lookup is O(1)).
- `two_hop`/`three_hop`/`var_len_1_2`: starting-node scan removed; remaining cost is BFS.
- `set_prop`/`update_prop`/`merge_create`: ~115–158 ms → write-commit cost (~17 ms or
  better after P1-4).
- 16-client read throughput should rise by orders of magnitude, with p99 dropping from
  ~1.5 s toward single-digit ms.

**Risks/constraints**
- Preserve exact result semantics for label+property queries and `OPTIONAL MATCH`.
- Compose indexes: pick index candidates sensibly when multiple indexed props exist, and
  composite index (`HasCompositeIndex`) should take precedence for multi-prop inline
  filters.

---

### P0-2. Stream label scans with predicate and LIMIT pushdown

**Evidence**
- `label_scan` (`MATCH (p:Person) RETURN p.name LIMIT 20`) is **104.8 ms p50**; `filter_scan`
  (`WHERE p.age > 50 ... LIMIT 20`) is **103.9 ms p50**. Both should stop after finding the
  requested rows.
- `FindByLabel` (`label.go:277-323`) always builds a full slice; the existing early-exit
  check in `execNodeMatch`'s fallback loop (`cypher_exec.go:562+`) cannot help because the
  full label is already materialized.
- Even without an `age` index, `age > 50` matches roughly one third of the uniform 18–65
  population, so a streaming scan would need ~60 nodes to return 20 rows instead of
  100,000.

**Change**
1. Add an iterator/callback API for label scans (e.g. `ForEachByLabel(label, ctx, fn)` or
   `LabelCursor`) that yields decoded `*Node` lazily and stops on `false`/context
   cancellation.
2. Use it in `execNodeMatch` fallback path and other scan loops so `LIMIT` (without
   `ORDER BY`) stops at the storage cursor level.
3. Apply inline-property/`WHERE` predicates inside the streaming loop; for non-indexed
   predicates this still gives O(matches) instead of O(label size).
4. Keep `FindByLabel` for API compatibility; optionally add `CountByLabel`/projection-only
   streaming if needed.

**Expected impact**
- `label_scan`/`filter_scan` from ~104 ms to **sub-millisecond/few-ms**.
- Removes unnecessary allocations and GC pressure; reduces post-benchmark RSS growth and
  improves concurrent tail latency.

**Risks**
- Ensure bbolt read transaction lifetime is respected by the iterator (callback executed
  inside `View` or explicit close).
- Preserve deterministic result order (label index order) and `ORDER BY` behavior
  (`LIMIT` pushdown must remain disabled when sort is present).

---

### P0-3. Add ordered/range index support and top-k `ORDER BY ... LIMIT`

**Evidence**
- `order_limit` (`MATCH (p:Person) RETURN p.name, p.age ORDER BY p.age DESC LIMIT 10`):
  goraphdb **122.2 ms p50**, Neo4j 8.96 ms, AGE 60.8 ms. goraphdb currently scans/materializes
  all 100k nodes and sorts.
- `range_where` (`WHERE p.age >= 30 AND p.age <= 35`) takes **105.4 ms** on goraphdb vs
  0.48 ms on AGE (AGE has a property GIN/expression index) and 21.7 ms on Neo4j.
- Current secondary index (`index.go:15-58`) uses string keys
  `"propName:value" + nodeID`, suitable for equality prefix lookup but not numeric range
  scans or ordered traversal.

**Change**
1. Add an ordered secondary index for numeric/string scalar properties: encode
   order-preservingly (e.g. bbolt bucket keyed by property type + IEEE-754 sortable encoding
   / lexicographic string prefix + nodeID) so range scans and ordered iteration are O(log N
   + K).
2. Register index metadata with type/order capability; keep existing equality index
   compatible.
3. Planner:
   - Recognize `>` `>=` `<` `<=` predicates on indexed properties and use a range scan.
   - For `ORDER BY prop [ASC|DESC] LIMIT k`, either walk the ordered index and fetch node
     properties for the first k (when all needed properties are available/retrievable), or
     maintain a bounded top-k heap while streaming; at minimum remove the full result
     materialization path.
   - Consider composite/covering index for `(age, name)` later if needed.
4. Add index type support in `CreateIndex` (or a new `CreateOrderedIndex(prop)` API) while
   keeping existing `CreateIndex` behavior backward-compatible.

**Expected impact**
- `order_limit` 122 ms → **<10 ms** (goal: comparable to Neo4j ~9 ms, better than AGE 61 ms).
- `range_where` 105 ms → **<1–5 ms** when an ordered index exists on `age`.
- `filter_scan` with indexed predicates fast; unindexed still benefits from P0-2 streaming.
- Improves 16-client throughput for `order_limit` from 14.8 ops/s to hundreds/thousands.

**Risks**
- Index maintenance cost on writes must be measured; keep ordered index opt-in per property
  if needed to preserve current write throughput and disk footprint.
- Type/order semantics across mixed JSON types should be defined and tested.

---

### P0-4. Batch bulk load and unique-constraint construction

**Evidence**
- Bulk load is the slowest of the three: **7.87 s** engine time (8.23 s wall) vs Neo4j
  ~1.88 s import+index (3.66 s wall including container overhead) and AGE 3.86 s (4.01 s
  wall).
- `CreateUniqueConstraint` alone takes **2.96 s** (37.6% of load), and two secondary indexes
  take **1.55 s**.
- Code: `constraint.go:92-180` Phase 2 writes each unique entry in its own
  `target.writeUpdate(...)` transaction (one bbolt commit per index entry) even though the
  loader runs with `NoSync=true`. `index.go` similarly scans per index.
- Loader comment (`bench/loaders/goraphdb/main.go:3-5`) notes there is no labeled
  `AddNodeBatch` API; the loader wraps `Tx.AddNodeWithLabels` in batches of 5,000, but each
  node still goes through per-node handling.

**Change**
1. `CreateUniqueConstraint`:
   - Build unique entries shard-by-shard inside a **single bbolt write transaction per
     shard** per phase (or bounded batches with one commit per batch), instead of one
     transaction per value.
   - Optionally build index buckets offline before opening for read/write or expose a
     `BulkIndex` helper.
2. Add `Tx.AddNodeBatchWithLabels(labels, []Props) ([]NodeID, error)` (and
   `DB.AddNodeBatchWithLabels` convenience) that writes nodes, labels, and all indexes in
   one shard transaction/batch, respecting unique constraints in bulk.
3. Use it in the benchmark loader (and document as the canonical restore/bulk-import path).
4. Keep server write path durable defaults unchanged; these are offline/API batching
   improvements.

**Expected impact**
- Unique index 2.96 s → likely **sub-second** (one commit per shard vs 100k commits).
- Loader nodes+edges + indexes from 7.87 s → **~2–3 s**, in the same range as AGE/Neo4j.
- Also helps users restoring backups or embedding goraphdb with large datasets.

**Risks**
- Large single transaction memory usage; use bounded batched commits (e.g., 5k–50k entries)
  and benchmark memory. Keep atomicity expectations clear for constraint creation.

---

## P1 — Cypher coverage and write throughput

### P1-1. Aggregations, grouping, `DISTINCT`, `WITH`, `UNWIND`

**Evidence**
- goraphdb fails `count_nodes` (`unknown function "count"`), `group_by`
  (`count(*)` parse error), `collect` (`unknown function "collect"`), `distinct`
  (`DISTINCT` parse error), `with_agg` (`WITH` parse error), `unwind` (`UNWIND` parse error).
- That is 6 of the 8 failed feature checks; feature coverage is 5/13 vs Neo4j 13/13 and
  AGE 11/13.

**Change (incremental order)**
1. **Aggregation expressions in `RETURN`:** parse `count(*)`, `count(expr)`, `collect(expr)`,
   `sum/min/max/avg`; execute grouped projections by grouping on non-aggregate return
   items; support aliases and `ORDER BY` referencing aggregate/alias (e.g. `ORDER BY
   count(*) DESC`).
2. **`DISTINCT`:** parser + dedup in projection; optimize single-column distinct by leveraging
   sorted/ordered index when available (after P0-3) or hash set.
3. **`WITH`:** parse `WITH` clause between `MATCH` and `RETURN` (including aliases,
   aggregation, optional `WHERE`, `ORDER BY`, `LIMIT`), materialize a pipeline row set,
   then feed the next clause. Start with one `WITH`; generalize later.
4. **`UNWIND`:** parse `UNWIND expr AS var` as a row source; support lists from literals and
   collected values.
5. Add feature tests mirroring the benchmark's 6 queries plus edge cases (empty results,
   null handling, grouping keys, alias precedence).

**Expected impact**
- Feature coverage increases from 5/13 to **11/13**; unlocks standard analytics queries
  that users expect from Cypher.
- Query shapes become composable; `with_agg` becomes possible.

**Risks**
- Significant parser/AST/executor work; keep semantics explicit (null grouping, count(*)
  vs count(expr)). Avoid loading full label scans by ensuring P0-1/P0-2 land first.

---

### P1-2. String predicates and `shortestPath`

**Evidence**
- `CONTAINS` fails parse (`cypher_parser.go` only supports basic comparisons; no
  `CONTAINS`/`STARTS WITH`/`ENDS WITH`).
- `shortestPath(...)` fails parse in goraphdb and syntax error in AGE; Neo4j supports it
  in 37 ms (cold feature run).
- `length(p)` also needs support for path values.

**Change**
1. Extend lexer/parser/evaluator with `CONTAINS`, `STARTS WITH`, `ENDS WITH` (case-sensitive
   string semantics matching Cypher defaults) and tests.
2. Add path value representation (`Path` nodes/rels) and `shortestPath((a)-[:TYPE*..N]->(b))`
   (and optionally `allShortestPaths`) over existing BFS primitives; support `length(path)`.
   Use bidirectional BFS for performance; enforce safety bounds like existing max hops.
3. Ensure shortestPath can anchor on indexed endpoints using P0-1 fixes.

**Expected impact**
- Closes the last 2 feature gaps (13/13 coverage on suite, with AGE missing shortestPath).
- Enables path-finding workloads without client-side BFS.

**Risks**
- Path semantics (relationship uniqueness, directed/undirected variants, zero-length paths)
  need careful tests; keep bounded default to avoid runaway traversal.

---

### P1-3. Fixed multi-hop patterns and multi-`MATCH` `CREATE` edges

**Evidence**
- `two_hop`/`three_hop` had to use variable-length syntax because fixed chains return
  `unsupported pattern with 3 nodes and 2 relationships` (`cypher_exec.go:433-436`).
- `create_edge` write benchmark requires REST `/api/edges` on goraphdb because Cypher
  parser/executor cannot handle `MATCH (a:Person ...) MATCH (b:Person ...) CREATE
  (a)-[:FOLLOWS]->(b)`.

**Change**
1. Generalize pattern matching to chains of N nodes / N-1 relationships: nested-loop join
   with index-anchored start nodes, edge adjacency expansion, intermediate binding, and
   LIMIT pushdown; reuse existing single-hop/var-length helpers.
2. Support multiple comma/newline-separated `MATCH` clauses with shared variables, then
   `CREATE` relationships between bound endpoints in `cypher_write.go` (follow the existing
   `executeCreatePattern`/`executeMerge` structure).
3. Update benchmark `create_edge` special case to use identical Cypher on all engines once
   supported.

**Expected impact**
- Natural multi-hop queries become fast (especially after P0-1 anchor fix).
- Removes protocol asymmetry in edge-creation workloads; improves Cypher compatibility.

**Risks**
- Pattern execution/planner complexity; bound intermediate cardinalities and respect
  governor/timeout.

---

### P1-4. Write-path concurrency and commit optimization

**Evidence**
- `create_node`: 17.1 ms p50 sequential, **932 ops/s** at c=16 vs Neo4j 8,476 ops/s and AGE
  2,912 ops/s.
- `merge_upsert`: 827.9 ops/s vs Neo4j 26,050 ops/s; AGE unsupported.
- `create_edge`: 861.5 ops/s vs Neo4j 9,646 ops/s and AGE 2,258 ops/s.
- `set_prop`: 15.7 ops/s only because of the P0-1 planner bug; after fixing that it should
  approach the same durable commit floor as other writes.
- Server default is `-storage-sync sync` (`cmd/graphdb-ui/main.go:84-90` sets
  `opts.NoSync=false` despite `DefaultOptions()` having `NoSync=true` at
  `types.go:189-207`). Durability must stay the default.

**Change**
1. Profile the single-node write path (HTTP handler → `db.Cypher` → bbolt `Tx.Commit`) to
   separate fsync latency from lock/queue wait and serialization overhead.
2. Implement **group commit** for concurrent writers: batch queued commits into one bbolt
   transaction / one fsync while preserving one acknowledged durability guarantee per
   request after the shared fsync; keep the existing synchronous API semantics.
3. Reduce per-write WAL/index overhead when replication is disabled (standalone defaults);
   ensure unique/index updates are written in the same transaction (already mostly so) and
   avoid redundant encoding/locking.
4. Keep `-storage-sync nosync` available as an explicit opt-in; document durability
   trade-off. Never lower benchmark/server defaults to nosync to "win" numbers.
5. Re-benchmark writes after P0-1; target several thousand durable writes/s at c=16, closing
   the gap to AGE and reducing the Neo4j gap.

**Expected impact**
- 16-client create/MERGE/edge throughput from ~0.8–0.9k to several k ops/s; sequential p50
  reduced if fsync grouping applies to queued requests (single-client latency remains
  bounded by fsync, which is expected for durable mode).
- `set_prop` after P0-1: ~15.7 ops/s → write-floor throughput.

**Risks**
- Group commit correctness under cancellation/errors; must not acknowledge before fsync in
  durable mode. Keep full test suite and crash/durability tests green.

---

## P2 — Protocol, API, and regression prevention

### P2-1. Make graph visualization payload opt-in; add high-throughput protocol

**Evidence**
- `handleCypher` (`server/server.go:340-389`) calls `extractGraphData`
  (`server/server.go:391-431`) on **every** non-streaming response. That scans all rows and,
  for any returned `*Node`, calls `db.OutEdges` for each node to build a subgraph payload.
  The benchmark suite returns scalar values so this cost is hidden, but `RETURN n` workloads
  would pay O(rows × degree) extra reads and larger JSON responses.
- goraphdb clients are limited to HTTP/JSON (`/api/cypher`, streaming `/api/cypher/stream`),
  while Neo4j/AGE benchmarks use native binary protocols (Bolt / PostgreSQL wire). Even with
  scalar rows, JSON encode/decode adds overhead vs binary protocols.

**Change**
1. Make `graph` generation opt-in: e.g. only compute when `?graph=true` or an
   `X-Graphdb-Include-Graph: true` header is set; leave the field empty/omitted otherwise.
   Keep UI requests opting in; preserve backward-compatible JSON shape for existing UI or
   version it.
2. Reuse `handleCypherStream`/prepared endpoints where appropriate; consider a compact
   binary protocol (gRPC/protobuf) or a minimal binary response mode for high-throughput
   clients while keeping HTTP/JSON as the simple default.
3. Benchmark `RETURN p` queries with and without graph payload to quantify.

**Expected impact**
- Removes hidden edge-lookup latency and bandwidth for API clients; benefits any query
  returning nodes.
- Binary protocol can reduce client-side overhead for already-fast queries, though P0 fixes
  dominate goraphdb's current gap.

**Risks**
- UI compatibility; make opt-in transition smooth and document in README/OpenAPI if any.

---

### P2-2. Planner regression tests and CI benchmark gate

**Evidence**
- The 100 ms read pathology exists despite `EXPLAIN`/`PROFILE` support and existing tests;
  it is an ordering bug in the hot path.
- Benchmark harness is now in `bench/` with deterministic dataset and per-query validation.

**Change**
1. Add unit tests in root package for `execNodeMatch`/`findCandidates`:
   - 10k+ labeled nodes with an indexed property; assert query latency/allocations or
     explicit execution path (instrument counters or plan field) does not materialize the
     label.
   - Regression tests for `label_scan`/`filter_scan` LIMIT pushdown; `ORDER BY ... LIMIT`
     with ordered index; result correctness for all combinations of label+index+WHERE.
2. Add a lightweight benchmark/CI job using `bench/` with a small/medium dataset to catch
   order-of-magnitude regressions (without overfitting to host noise). Store JSON reports
   and compare p50/ops thresholds or relative baseline ratios.
3. Document supported vs unsupported Cypher in README with a feature matrix generated/checked
   by the feature suite.

**Expected impact**
- Protects P0-1/P0-2/P0-3 wins from regression; makes performance part of the development
  loop.

---

## Suggested execution order

1. **P0-1** (planner ordering) + tests; re-run `./run.sh goraphdb` to verify read latency and
   throughput.
2. **P0-2** (streaming label scans) + tests.
3. **P0-4** (bulk load/unique index batching) — improves iteration speed for later work too.
4. **P0-3** (ordered/range index + top-k) — fixes `order_limit`, `range_where`, `filter_scan`.
5. **P1-1** (aggregations/WITH/UNWIND/DISTINCT) and **P1-2** (string predicates + shortestPath)
   to reach feature parity.
6. **P1-3** (fixed chains + multi-MATCH CREATE) and **P1-4** (group commit writes).
7. **P2-1/P2-2** protocol cleanup and regression gates.

After P0-1/P0-2/P0-3/P1-4, re-run the full three-engine benchmark with the same harness and
update the report. Do not change the harness's resource limits or durability defaults just
to improve goraphdb's numbers.
