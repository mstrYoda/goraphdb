# P0 fixes implementation and local goraphdb rerun — 2026-12-18

**Scope:** implement P0 fixes identified in the 2026-12-17 analysis and rerun the goraphdb benchmark locally with the canonical configuration (`WARMUP=1s DURATION=5s CONCURRENCY=16`, 4 CPUs / 4 GiB, durable `-storage-sync sync`).
**Previous canonical goraphdb run:** `bench/results/2026-12-18-before-p0/goraphdb.json` (the 2026-12-17 final-opt run).
**New canonical goraphdb run:** `bench/results/goraphdb.json`; archived at `bench/results/2026-12-18-p0/`.
**Neo4j / AGE:** unchanged from the 2026-12-17 full three-engine run (`bench/results/neo4j.json`, `bench/results/age.json`); this was a goraphdb-only rerun.

## Implemented P0 changes

1. **Container-aware `GOMAXPROCS`** (`internal/runtimeutil`, `cmd/graphdb-ui/main.go`): detects Linux cgroup v2 `cpu.max` / cgroup v1 quota and sets `GOMAXPROCS` to the quota when lower than host visible CPUs, respecting an explicit `GOMAXPROCS` env var. Verified Go 1.24 sees 12 CPUs under the 4-CPU container quota; server now applies `GOMAXPROCS=4`.
2. **Scan/aggregation hot paths**: zero-allocation `matchLabels`; reusable node-ID/edge-ID key buffers; batched `labelNodesVisited` atomic updates; periodic rather than per-row `ctx.Err()` checks; allocation-free comparable group keys for single node/edge/string/scalar group expressions; skipped per-group binding copies when not observable; input trimming for non-filtering `LIMIT` projection; fast DISTINCT key path.
3. **Traversal locality + property projection**: selective property decoding (`decodePropsSelective`, with scalar MessagePack fast path and canonical key strings) used by label scans, edge-type scans, variable-length BFS, shortestPath and index/unique builds; adjacency-only edge iteration for traversals that do not observe edge properties; single-transaction shortestPath with adjacency walking and lazy final path materialization (lightweight stubs when only `length(path)` is used).
4. **Grouped single-hop early LIMIT** (`cypher_group_stream.go`): specialized execution of `MATCH (p:Label)-[:REL]->(f) WITH p, count(f) AS deg WHERE ... RETURN ... LIMIT n` by iterating start nodes through the label index and adjacency directly, finalizing each start node's group immediately and stopping after `SKIP+LIMIT` qualifying groups when there is no ORDER BY. Falls back to the generic path for other shapes/edge property filters.
5. **Load/encoding/index build**: pooled deterministic MessagePack property encoder, shared empty-props encoding, append-only arena buffers for batch node/edge values (bbolt retains value slices), key buffer reuse for batch edges/labels, skipped WAL payload construction when WAL is disabled, selective property decoding and scratch key buffers in `CreateIndex` / `CreateUniqueConstraint`, cached canonical key strings and fast scalar value formatting.

Not done in this pass: fixed-chain single-transaction rewrite, server JSON/node-cache micro-optimizations, sorted bulk index insertion strategy, and top-K scalar heap/reusable scan-node buffers (next priority).

## Verification

- `go test -count=1 -timeout 5m ./...` green (root 32.0 s, replication 100.7 s, server 0.78 s)
- Targeted race tests green (`TestDecodePropsSelective`, `TestGroupedSingleHopWithAggregate`, `TestStandaloneCypher`, `TestCypherShortestPath`, `TestCypherGroupBy`, `TestCypherDistinct`)
- SDK and SDK integration tests green; `go vet ./...`, `git diff --check`, changed-file `gofmt` clean
- `./bench/ci_gate.sh` green
- New regression tests: `p0_perf_test.go`, `selective_decode_test.go`, `cypher_group_stream_test.go`, `internal/runtimeutil/gomax_test.go`

## Benchmark results vs previous canonical goraphdb (same host/config)

### Reads (sequential p50 / c=16 throughput / c=16 p99)

| Query | Previous p50 | New p50 | Previous c16 | New c16 | Previous c16 p99 | New c16 p99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `point_name` | 0.094 ms | 0.095 ms | 30,136 | **34,328** (+14%) | 4.27 ms | **3.20 ms** |
| `point_id` | 0.095 ms | 0.096 ms | 28,657 | **32,347** (+13%) | 4.38 ms | **3.45 ms** |
| `where_name` | 0.094 ms | 0.096 ms | 29,343 | **34,042** (+16%) | 4.34 ms | **3.11 ms** |
| `one_hop` | 0.104 ms | 0.101 ms | 19,279 | **25,300** (+31%) | 4.81 ms | **4.09 ms** |
| `two_hop` | 0.179 ms | **0.136 ms** (-24%) | 13,521 | **14,632** (+8%) | 6.18 ms | 6.11 ms |
| `three_hop` | 0.322 ms | **0.236 ms** (-27%) | 6,891 | **9,288** (+35%) | 14.40 ms | **8.61 ms** |
| `var_len_1_2` | 0.174 ms | **0.139 ms** (-20%) | 13,090 | **14,593** (+12%) | 6.28 ms | 6.36 ms |
| `neighborhood` | 0.107 ms | 0.104 ms | 21,625 | **25,469** (+18%) | 4.77 ms | **3.98 ms** |
| `acted_in` | 0.101 ms | 0.097 ms | 25,004 | **31,387** (+26%) | 4.66 ms | **3.54 ms** |
| `optional_match` | 0.100 ms | 0.099 ms | 25,340 | **28,054** (+11%) | 4.63 ms | **3.87 ms** |
| `label_scan` | 0.111 ms | 0.109 ms | 19,701 | 19,673 | 4.83 ms | 4.79 ms |
| `filter_scan` | 0.142 ms | 0.136 ms | 14,802 | 14,682 | 5.55 ms | 5.86 ms |
| `order_limit` | 79.45 ms | 78.81 ms | 28.0 | **34.7** (+24%) | 824.8 ms | **670.7 ms** |

### Writes (fsync-bound; run-to-run noise on this host)

| Query | Previous p50 | New p50 | Previous c16 | New c16 |
| --- | ---: | ---: | ---: | ---: |
| `create_node` | 6.62 ms | 6.87 ms | 2,220 | **2,307** (+4%) |
| `set_prop` | 7.43 ms | **7.00 ms** (-6%) | 1,855 | 1,743 (-6%) |
| `merge_upsert` | 8.12 ms | **7.04 ms** (-13%) | 1,898 | 1,759 (-7%) |
| `create_edge` | 7.44 ms | **6.70 ms** (-10%) | 1,898 | **2,125** (+12%) |

Hot-vertex stress: 500 -> **588 ops/s**, still 0 errors.

### Features (one-shot, ms)

| Feature | Previous | New |
| --- | ---: | ---: |
| `count_nodes` | 7.02 | 9.09 |
| `group_by` | 98.46 | **78.90** |
| `distinct` | 82.63 | **61.32** |
| `with_agg` | 892.38 | **1.92** |
| `unwind` | 0.47 | 0.24 |
| `collect` | 2.75 | 1.26 |
| `shortest_path` | 23.19 | **9.33** |
| `contains` | 0.43 | 0.26 |
| `range_where` | 0.44 | 0.24 |
| `create_path` | 19.97 | 9.33 |
| `merge_create` | 6.93 | 9.05 |
| `update_prop` | 8.68 | 5.89 |
| `delete_node` | 31.68 (821 rows) | 36.38 (848 rows) |

### Load / footprint

| Metric | Previous | New |
| --- | ---: | ---: |
| Load total (engine) | 7,849.7 ms | **7,269.7 ms** |
| Unique constraint | 256.7 ms | **222.3 ms** |
| Secondary indexes (`name`, `id`) | 3,976.7 ms | 3,849.2 ms |
| Idle RAM | 10.88 MiB | 9.57 MiB |
| Post-benchmark RAM | 276.6 MiB | **32.9 MiB** |
| Data volume | 298.1 MB | 298.0 MB |

Secondary index creation remains dominated by per-entry bbolt `Put` cost; further load improvement needs reducing entries or changing bulk-index strategy. `order_limit`/`group_by` remain full-scan bound; scalar top-K and reusable scan-node/property buffers are the next optimizations.

## Artifacts

- New canonical raw results: `bench/results/goraphdb.json`, `load-goraphdb.txt`, `resources-goraphdb*.txt`
- Final orchestration log: `bench/results/run-2026-12-18-p0-final.log`
- Archived previous canonical: `bench/results/2026-12-18-before-p0/`
- Archived first P0 run: `bench/results/2026-12-18-p0-run1/`
- Archived final P0 run: `bench/results/2026-12-18-p0/`
