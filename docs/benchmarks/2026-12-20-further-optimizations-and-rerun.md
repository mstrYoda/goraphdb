# Further scan, read-path, GC, and load optimizations + full rerun — 2026-12-20

**Scope:** profile the remaining gaps from the fresh 2026-12-20 three-engine run,
implement high-impact read/scan/load improvements, verify, and rerun the full
three-engine benchmark (`WARMUP=1s DURATION=5s CONCURRENCY=16`, 4 CPUs / 4 GiB,
goraphdb server default strict durability).

**Previous canonical results:** archived in
`bench/results/2026-12-20-before-further-opts/` (the earlier 2026-12-20 full run).
**New canonical results:** `bench/results/{goraphdb,neo4j,age}.json`, load/resource
logs, `bench/results/run-2026-12-20-opt2-all.log` (Neo4j + AGE and initial goraphdb)
and `bench/results/run-2026-12-20-opt2-final.log` (final goraphdb run after the
sparse-ID cursor refinement).

## What was changed

1. **Lockstep cursor lookups for label/index scans**
   - Added `orderedNodeLookup` / `orderedEdgeLookup` (`scan_cursor.go`): a single
     bbolt cursor reused across ascending IDs, advancing with `Next()` only when the
     ID gap is ≤64 and falling back to `Seek()` for sparse IDs. This avoids the
     fresh `Cursor` + stack + page-check allocations that `Bucket.Get` incurs on
     every node of a full label scan while keeping sparse-label/edge scans O(matches
     × log N) rather than linear in intervening keys.
   - Applied to `forEachLabelNodeRangeTx` (parallel label scans for top-K,
     GROUP BY, DISTINCT, aggregations), `forEachByLabelProjectedMode`, `FindByLabel`,
     `CreateUniqueConstraint` index build, and `getEdgesForNodeTx`.
   - Effect: full 100k-label scan query allocation dropped from **27.3 MB / 1.4M
     allocs** to **60 KB / 4.1k allocs**; `order_limit` in-process fell from
     **~18–28 ms** to **~1.1–1.6 ms**; `group_by` from ~26–31 ms to ~5.7–15 ms;
     `distinct` from ~22 ms to ~5.8–10 ms.
2. **Single-property fast decoder + top-K hydration**
   - Added `decodeNodePropFast` / `lookupMsgpackProp` (`encoding.go`): verifies the
     CRC32 payload, scans the msgpack map for one key, and decodes only that scalar
     without allocating a `Props` map or strings for other keys (legacy v1/JSON
     fallback preserved).
   - `parallelScalarTopK` now scans only the `ORDER BY` property with lightweight
     `(key, nodeID)` heap entries and hydrates only the final top-K nodes for
     projection (`scalarTopKHeap.offerID`). Ordering ties remain deterministic by
     ascending node ID; tests cover string ordering, SKIP/LIMIT, missing properties,
     and projection hydration.
3. **Sorted batch adjacency and unique-index bulk inserts**
   - `AddEdgeBatch` now collects `adj_out` and `adj_in` writes in the batch and
     inserts each bucket in sorted key order instead of random target order.
   - `CreateUniqueConstraint` scans label members with the reusable node cursor and
     writes unique-index entries sorted by key; build time dropped **232 ms → 98 ms**
     in the container benchmark (and 224 ms → 85 ms in local runs).
4. **Server runtime GC tuning**
   - `cmd/graphdb-ui` adds `-gc-percent` (default `400`; `0` keeps runtime default;
     ignored when `GOGC` is explicitly set). In a 16-concurrent-read local harness,
     GOGC 400 vs 100 improved throughput ~20% and cut c=16 p99 from ~555 µs to
     ~319 µs. Container memory remains tiny (idle ~20 MiB, post-benchmark ~63 MiB
     vs 4 GiB limit); `-gc-percent` is documented in README.
5. **Regression coverage**
   - Extended `TestParallelStreamingScansAndTopK` with tighter allocation budgets
     (group_by/distinct ≤512 KiB, top-K ≤128 KiB over 5,000 nodes) and added
     `TestParallelScalarTopKProjectionHydration`, `TestDecodeNodePropFastMatchesFullDecode`.
   - Verification: `go test -count=1 -timeout 10m ./...` green (root 31.7 s,
     replication 100.7 s, server 0.8 s, internal 0.5 s); targeted `-race` tests
     green; SDK + integration tests green; `go vet ./...` clean; gofmt/diff check
     clean; `./bench/ci_gate.sh` green.

## Benchmark results

Goraphdb's final run uses the corrected hybrid cursor (the first pass regressed
`optional_match` to ~9.5 ms due to linear `Next()` walking across a 500k-edge gap;
the hybrid gap threshold fixed it to 0.097 ms). Neo4j/AGE results are from the
immediately preceding full `run.sh all` run in the same session on the same host.

### Reads (`p50 ms` / `c=16 ops/s` / `c=16 p99 ms`)

| Query | Goraphdb previous | Goraphdb new | Neo4j 5.26 | AGE 1.7 |
| --- | ---: | ---: | ---: | ---: |
| `point_name` | 0.094 / 39,147 / 2.66 | **0.087 / 44,721 / 1.01** | 0.245 / 22,697 / 2.09 | 0.086 / 46,892 / 0.67 |
| `point_id` | 0.092 / 39,291 / 2.56 | **0.089 / 44,348 / 1.00** | 0.211 / 25,060 / 1.65 | 0.090 / 46,697 / 0.67 |
| `where_name` | 0.092 / 37,686 / 2.51 | **0.089 / 42,785 / 1.06** | 0.212 / 26,964 / 1.37 | 0.082 / 45,441 / 0.76 |
| `one_hop` | 0.096 / 26,255 / 3.98 | **0.096 / 35,476 / 2.16** | 0.223 / 24,286 / 1.59 | 0.109 / 41,291 / 0.77 |
| `two_hop` | 0.133 / 15,355 / 6.12 | **0.127 / 25,439 / 3.57** | 0.314 / 16,898 / 1.79 | 137.801 / 18 / 1553.12 |
| `three_hop` | 0.241 / 9,502 / 8.39 | **0.186 / 18,984 / 4.70** | 0.432 / 12,678 / 2.60 | 247.409 / 10 / 2752.17 |
| `var_len_1_2` | 0.133 / 14,768 / 6.04 | **0.128 / 24,955 / 3.63** | 0.329 / 15,458 / 2.08 | 163.365 / 15 / 1633.61 |
| `neighborhood` | 0.097 / 25,799 / 3.86 | **0.098 / 34,995 / 2.19** | 0.236 / 23,511 / 1.56 | 9.939 / 293 / 99.47 |
| `acted_in` | 0.091 / 32,773 / 3.37 | **0.093 / 39,665 / 1.41** | 0.212 / 24,395 / 1.54 | 0.093 / 43,776 / 0.75 |
| `optional_match` | 0.096 / 28,781 / 3.85 | **0.097 / 37,634 / 2.22** | 0.211 / 25,829 / 1.43 | 0.098 / 43,969 / 0.75 |
| `label_scan` | 0.106 / 20,982 / 4.44 | **0.100 / 31,787 / 2.77** | 0.275 / 18,798 / 1.70 | 0.094 / 45,173 / 0.71 |
| `filter_scan` | 0.127 / 15,091 / 5.96 | **0.114 / 27,567 / 3.50** | 0.279 / 18,615 / 1.72 | 0.110 / 43,045 / 0.75 |
| `order_limit` | 28.580 / 62 / 407.58 | **1.582 / 815 / 55.08** | 9.916 / 315 / 100.49 | 61.024 / 24 / 1218.31 |

Key read improvements: goraphdb leads or ties **9/13 read queries** on p50 latency
(AGE retains a slight p50 edge on `point_name`, `where_name`, `label_scan`, and
`filter_scan`), and leads Neo4j on throughput for every query (1.45–2.6×).
`order_limit` fell to **1.58 ms** vs Neo4j 9.92 ms and AGE 61.0 ms; goraphdb is
competitive with AGE on simple point reads (44.7k vs 46.9k ops/s; p99 1.0 vs
0.67 ms). Traversal throughput rose **35–100%** (two-hop 15.4k → 25.4k; three-hop
9.5k → 19.0k; var-length 14.8k → 25.0k) and c=16 p99 fell by ~35–60%.

### Writes (`p50 ms` / `c=16 ops/s` / `c=16 p99 ms`)

| Query | Goraphdb previous | Goraphdb new | Neo4j 5.26 | AGE 1.7 |
| --- | ---: | ---: | ---: | ---: |
| `create_node` | 6.402 / 2,234 / 13.82 | 6.589 / 2,341 / 13.16 | **0.870 / 8,588 / 3.98** | 0.638 / 11,185 / 5.60 |
| `set_prop` | 6.337 / 2,571 / 10.23 | 6.523 / 2,563 / 13.49 | **0.217 / 25,172 / 1.46** | 2.339 / 3,792 / 9.17 |
| `merge_upsert` | 6.424 / 2,415 / 12.47 | 6.205 / 2,570 / 11.74 | **0.216 / 25,650 / 1.44** | unsupported |
| `create_edge` | 6.446 / 1,925 / 14.18 | 6.481 / 1,988 / 13.42 | **0.831 / 8,491 / 3.23** | 2.819 / 2,095 / 35.77 |

Writes are unchanged within noise and remain bounded by strict per-commit bbolt
fsync (two fdatasync calls per commit for crash-safe COW data/meta ordering);
this round deliberately did not weaken the default durability contract.

### Feature queries (one-shot ms; all goraphdb checks pass)

| Feature | Goraphdb previous | Goraphdb new | Neo4j 5.26 | AGE 1.7 |
| --- | ---: | ---: | ---: | ---: |
| `count_nodes` | 6.823 | **6.978** | 37.422 | 21.398 |
| `group_by` | 31.472 | **15.013** | 61.145 | 73.127 |
| `distinct` | 21.854 | **10.051** | 40.525 | 70.480 |
| `with_agg` | 2.101 | **1.944** | 51.467 | 1028.038 |
| `unwind` | 1.922 | **0.225** | 17.546 | 1.851 |
| `collect` | 1.068 | **0.907** | 27.755 | 8.685 |
| `shortest_path` | 0.801 | **0.576** | 48.774 | error |
| `contains` | 0.306 | **0.208** | 23.335 | 0.452 |
| `range_where` | 0.392 | **0.226** | 25.787 | 0.472 |
| `create_path` | 8.842 | 5.905 | 17.151 | **3.774** |
| `merge_create` | 6.929 | **5.783** | 18.698 | error |
| `update_prop` | 7.141 | 4.916 | 30.383 | **3.066** |
| `delete_node` | 38.867 (835 rows) | **33.777 (874 rows)** | 113.166 (3,442) | 1256.753 (4,474) |

Goraphdb is fastest on 11/13 feature checks (all but `create_path` and `update_prop`
vs AGE) and improves `group_by` (31.5 → 15.0 ms), `distinct` (21.9 → 10.1 ms),
`unwind` (1.9 → 0.23 ms), and `shortest_path` (0.80 → 0.58 ms).

### Load / footprint / stress

| Metric | Goraphdb | Neo4j 5.26 | AGE 1.7 |
| --- | ---: | ---: | ---: |
| Load engine / wall | **3.556 s / 3.934 s** | 4.271 s import + 0.636 s setup | 3.845 s / 3.988 s |
| Unique constraint | **0.098 s** | included in setup | included in load |
| Secondary indexes (`name`,`id`) | **0.117 s** | included in setup | 0.680 s index step |
| Idle RAM | **20.2 MiB** (GOGC 400) | 2.342 GiB | 173.5 MiB |
| Post-benchmark RAM | **62.8 MiB** | 2.594 GiB | 188.2 MiB |
| Disk usage | **284.7 MB** | 596.2 MB | 324.0 MB |
| Stress updates | 624/s, 0 errors | 2,070/s, 0 errors | 1,541/s, 1,130 errors |

Note: disk was ~285 MB vs ~269 MB in the previous run (likely a bbolt page
layout difference from sorted adjacency inserts); load time improved and usage
remains far below Neo4j/AGE. GOGC 400 raised idle/post RAM from ~9/38 MiB to
~20/63 MiB while cutting read tail latency and boosting throughput; this is
configurable via `-gc-percent`/`GOGC`.

## Artifacts

- Canonical: `bench/results/goraphdb.json`, `neo4j.json`, `age.json`,
  `load-*.txt`, `resources-*.txt`
- Logs: `bench/results/run-2026-12-20-opt2-final.log`,
  `bench/results/run-2026-12-20-opt2-all.log`
- Previous canonical archive: `bench/results/2026-12-20-before-further-opts/`
- Inventory: `bench/results/README.md`
- Previous implementation report: `docs/benchmarks/2026-12-20-competitor-recomparison-and-rerun.md`
