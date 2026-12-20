# Competitive performance expansion and local goraphdb rerun — 2026-12-18

**Scope:** implement backward-compatible items 1–5 from the competitive strategy analysis (skipping item 6, Cypher feature expansion), verify, and rerun the goraphdb benchmark locally with `WARMUP=1s DURATION=5s CONCURRENCY=16`, 4 CPUs / 4 GiB, durable `-storage-sync sync`.

**Previous canonical goraphdb run:** `bench/results/2026-12-18-before-expansion/goraphdb.json` (P0 fixes run).
**New canonical goraphdb run:** `bench/results/goraphdb.json`; archived at `bench/results/2026-12-18-expansion/`.
**Neo4j / AGE:** unchanged from the 2026-12-17 full three-engine run.

## Implemented changes

1. **Concurrency / tail-latency hot path**
   - Fast JSON response encoder (`server/fastjson.go`) writing rows column-by-column without per-row map reflection/sorting, with pooled byte buffers; pooled JSON request body decoding; optimized query/header checks; HTTP header/idle timeouts in `cmd/graphdb-ui`.
   - Single-hop adjacency callback fast path: no per-edge `[]*Edge` slice, `Edge` struct or label-string allocation when edge vars/properties are not observed.
   - Scalar top-K heap with deterministic node-ID tie-break and parallel partitioned label scan (`parallel_scan.go`, `cypher_parallel_scan.go`), used for unindexed single-property `ORDER BY ... LIMIT`.
   - Reusable scan `Node`/`Props` buffers via `decodePropsSelectiveInto`, plus parallel streaming aggregation/DISTINCT scans with mergeable builders/projectors. Guarded by shape checks so node pointers are never retained when buffers are reused.
2. **Real-time traversal**
   - Single-shard fixed-chain traversal runs adjacency/node reads in one read transaction (`walkChainAtTx`).
   - Bidirectional `shortestPath` for `minHops <= 1` using reverse adjacency, preserving label/property filters, max-hop caps, full/light path materialization; single-sided BFS fallback for `minHops > 1`.
   - Fixed numeric conversion (`toFloat64`/`numericAsInt`) for all Go int/uint widths decoded from compact MessagePack values.
3. **Streaming analytics**
   - Parallel label scans for grouped/DISTINCT projections merge group keys and accumulators while preserving deterministic first-seen/collect order.
   - Fast scalar top-K, reusable projection buffers, and existing early-LIMIT/with_agg specializations verified together.
4. **Bulk load / index build**
   - Range index now serves equality lookups; `CreateIndex` writes only range entries (no duplicate equality entries in `bucketIdxProp`), cutting index entries roughly in half and reducing disk usage. Equality results are re-verified against decoded properties to guard float64 range-key precision collisions.
   - Added public `DB.CreateIndexes(propNames ...string)` building multiple indexes in one node-bucket pass (deduplicated, order-preserving); standalone, WAL applier and Raft FSM share the same index-build helper.
   - Index maintenance skips redundant equality-bucket writes when a range index exists for the property.
5. **Embedded/product surface**
   - SDK supports msgpack queries: `QueryBinary`, `WithBinaryQueries` option, msgpack struct tags, and `go.sum`/dependency.
   - README updated for `CreateIndexes`, range equality lookups, and SDK binary queries.

## Verification

- `go test -count=1 -timeout 5m ./...` green (root 31.1 s, replication 100.3 s, server 0.48 s, internal 0.36 s)
- Targeted race tests green (P0/P1 tests, parallel scans, range-backed indexes, bidirectional shortestPath, server)
- SDK `go test ./...` and SDK integration tests green
- `go vet ./...`, changed-file `gofmt`, `git diff --check` clean
- `./bench/ci_gate.sh` green

## Benchmark results (latest vs previous P0 canonical)

### Reads (`p50 ms` / `c=16 ops/s` / `c=16 p99 ms`)

| Query | Previous P0 | New | Change |
| --- | ---: | ---: | --- |
| `point_name` | 0.095 / 34,328 / 3.20 | 0.096 / **35,278** / 3.69 | +2.8% thr |
| `point_id` | 0.096 / 32,347 / 3.45 | **0.090** / **33,043** / 3.69 | -6.3% p50, +2.1% thr |
| `where_name` | 0.096 / 34,042 / 3.11 | **0.089** / 34,277 / 3.62 | -7.3% p50 |
| `one_hop` | 0.101 / 25,300 / 4.09 | **0.095** / 25,044 / 4.56 | -5.9% p50 |
| `two_hop` | 0.136 / 14,632 / 6.11 | **0.131** / 14,292 / 6.39 | -3.7% p50 |
| `three_hop` | 0.236 / 9,288 / 8.61 | 0.244 / 8,917 / 9.30 | within noise |
| `var_len_1_2` | 0.139 / 14,593 / 6.36 | **0.133** / 13,977 / 6.46 | -4.3% p50 |
| `neighborhood` | 0.104 / 25,469 / 3.98 | **0.100** / 24,577 / 4.50 | -3.8% p50 |
| `acted_in` | 0.097 / 31,387 / 3.54 | **0.092** / 31,514 / 3.84 | -5.2% p50 |
| `optional_match` | 0.099 / 28,054 / 3.87 | **0.095** / 26,857 / 4.39 | -4.0% p50 |
| `label_scan` | 0.109 / 19,673 / 4.79 | **0.104** / 19,104 / 5.08 | -4.6% p50 |
| `filter_scan` | 0.136 / 14,682 / 5.86 | **0.132** / 14,123 / 6.29 | -2.9% p50 |
| `order_limit` | 78.808 / 34.7 / 670.67 | **28.992 / 62.8 / 428.80** | **-63% p50, +81% thr** |

### Writes (`p50 ms` / `c=16 ops/s` / `c=16 p99 ms`)

| Query | Previous P0 | New | Change |
| --- | ---: | ---: | --- |
| `create_node` | 6.872 / 2,307 / 11.49 | **6.056 / 2,460** / 11.54 | -12% p50, +6.6% thr |
| `set_prop` | 7.004 / 1,743 / 15.04 | **6.078 / 2,035** / 12.75 | -13% p50, +17% thr |
| `merge_upsert` | 7.043 / 1,759 / 14.24 | **6.176 / 2,077** / 12.81 | -12% p50, +18% thr |
| `create_edge` | 6.702 / 2,125 / 13.27 | **5.961** / 2,126 / 14.06 | -11% p50 |

### Features (one-shot ms)

| Feature | Previous P0 | New |
| --- | ---: | ---: |
| `count_nodes` | 9.09 | **6.26** |
| `group_by` | 78.90 | **30.29** |
| `distinct` | 61.32 | **22.06** |
| `with_agg` | 1.92 | 5.29 |
| `unwind` | 0.24 | 0.27 |
| `collect` | 1.26 | 1.13 |
| `shortest_path` | 9.33 | **0.58** |
| `contains` | 0.26 | 0.24 |
| `range_where` | 0.24 | 0.26 |
| `create_path` | 9.33 | **5.52** |
| `merge_create` | 9.05 | **6.07** |
| `update_prop` | 5.89 | 7.99 |
| `delete_node` | 36.38 (848 rows) | 33.94 (914 rows) |

### Load / footprint

| Metric | Previous P0 | New |
| --- | ---: | ---: |
| Load total (engine / wall) | 7.27 s / 7.61 s | **6.08 s / 6.43 s** |
| Unique constraint | 222 ms | 232 ms |
| Secondary indexes (`name`, `id`) | 3.85 s | **2.44 s** |
| Idle RAM | 9.57 MiB | 10.3 MiB |
| Post-benchmark RAM | 32.9 MiB | 48.8 MiB |
| Disk usage | 298.0 MB | **269.4 MB** (~257 MiB) |
| Stress hot-vertex updates | 584 ops/s, 0 errors | **607 ops/s, 0 errors** |

## Artifacts

- Canonical: `bench/results/goraphdb.json`, `load-goraphdb.txt`, `resources-goraphdb*.txt`
- Final log: `bench/results/run-2026-12-18-expansion.log`
- Archive of previous P0: `bench/results/2026-12-18-before-expansion/`
- Archive of latest run: `bench/results/2026-12-18-expansion/`
