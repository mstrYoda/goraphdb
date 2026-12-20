# Competitor re-comparison and full three-engine rerun — 2026-12-20

**Scope:** rerun goraphdb, Neo4j 5.26 Community, and Apache AGE 1.7 on identical
resource envelopes (`4 CPUs / 4 GiB`, fresh volume per backend, same deterministic
100k-node / 550k-edge dataset) with `WARMUP=1s DURATION=5s CONCURRENCY=16`, then refresh
the head-to-head comparison and reports. Goraphdb's server runs with its default strict
durability (`-storage-sync strict`); offline loaders use each engine's documented fast
import path.

**Previous canonical results:** archived in `bench/results/2026-12-20-before-rerun/`.
**New canonical results:** `bench/results/{goraphdb,neo4j,age}.json`, `load-*.txt`,
`resources-*.txt`, and `bench/results/run-2026-12-20-all.log`.
**Previous implementation report:** `docs/benchmarks/2026-12-19-next-steps-and-rerun.md`.

## Method / environment notes

- All three engines were freshly loaded and benchmarked sequentially in the same run
  (`./run.sh all`) on the same host, dates 2026-12-19 21:0x–21:19 UTC.
- The AGE wait logic now polls for the `age` extension plus a settled PostgreSQL
  restart, avoiding the first-boot `pg_isready` race; no retry was needed.
- Read/write tables show `p50 ms / c=16 ops/s / c=16 p99 ms`.
- Goraphdb implementation details from the 2026-12-19 work (batched writes, lookup
  cache, read projections, external-sort index build, streaming import, Cypher
  `UNION`/`CASE`/`count(DISTINCT)`/chained `WITH`/relationship `MERGE`/multi-hop
  `OPTIONAL MATCH`) are in the prior report above.

## Reads

| Query | Goraphdb (prev run) | Goraphdb (new) | Neo4j 5.26 | AGE 1.7 |
| --- | ---: | ---: | ---: | ---: |
| `point_name` | 0.092 / 38,935 / 2.61 | 0.094 / **39,147** / 2.66 | 0.231 / 22,740 / 2.16 | 0.085 / **46,551** / 0.71 |
| `point_id` | 0.093 / 39,117 / 2.58 | 0.092 / **39,291** / 2.56 | 0.204 / 27,364 / 1.37 | 0.086 / **47,105** / 0.69 |
| `where_name` | 0.092 / 38,518 / 2.65 | 0.092 / **37,686** / 2.51 | 0.205 / 25,797 / 1.71 | 0.080 / **47,115** / 0.74 |
| `one_hop` | 0.098 / 27,687 / 3.88 | 0.096 / **26,255** / 3.98 | 0.238 / 24,608 / 1.60 | 0.107 / **39,761** / 0.88 |
| `two_hop` | 0.128 / 16,022 / 5.76 | **0.133** / 15,355 / 6.12 | 0.298 / **16,837** / 1.91 | 138.319 / 19 / 1568.11 |
| `three_hop` | 0.221 / 9,710 / 8.07 | **0.241** / 9,502 / 8.39 | 0.412 / **12,492** / 2.79 | 252.078 / 11 / 2217.90 |
| `var_len_1_2` | 0.132 / 15,872 / 5.75 | **0.133** / 14,768 / 6.04 | 0.322 / **16,047** / 1.88 | 165.952 / 16 / 1508.33 |
| `neighborhood` | 0.101 / 27,348 / 3.83 | **0.097** / **25,799** / 3.86 | 0.233 / 22,062 / 1.93 | 10.247 / 300 / 102.93 |
| `acted_in` | 0.096 / 34,590 / 3.19 | **0.091** / **32,773** / 3.37 | 0.220 / 24,577 / 1.72 | 0.091 / 45,259 / 0.72 |
| `optional_match` | 0.099 / 28,851 / 3.81 | **0.096** / **28,781** / 3.85 | 0.209 / 25,260 / 1.48 | 0.096 / 44,906 / 0.70 |
| `label_scan` | 0.105 / 20,859 / 4.55 | 0.106 / **20,982** / 4.44 | 0.278 / 19,061 / 1.65 | 0.092 / **46,471** / 0.67 |
| `filter_scan` | 0.128 / 15,678 / 5.71 | 0.127 / **15,091** / 5.96 | 0.272 / 17,642 / 2.30 | 0.121 / **43,240** / 0.74 |
| `order_limit` | 28.401 / 63 / 441.98 | 28.580 / 62 / 407.58 | **9.457 / 355 / 93.97** | 61.510 / 24 / 1216.10 |

**Read comparison**

- Goraphdb has the lowest p50 latency on **7 of 13** read queries (all multi-hop and
  traversal queries plus `neighborhood`, `acted_in`, `optional_match`); AGE has the
  lowest p50 on simple point/lookup/scan queries (0.080–0.096 ms) and `filter_scan`.
  Neo4j wins only `order_limit` (9.46 ms vs goraphdb 28.58 ms and AGE 61.51 ms).
- Against Neo4j, goraphdb is **1.7–2.6× faster at p50** on point lookups, scans, and
  traversals, and has higher c=16 throughput on 8/13 queries (1.1–1.7× on point reads,
  neighborhood, and optional match; 0.76–0.92× on long multi-hop/var-length queries).
- Against AGE, goraphdb is comparable on simple lookups/traversals but **105–1,248× faster
  at p50** on multi-hop, variable-length, and `neighborhood` queries, where AGE's
  unindexed multi-hop execution dominates. AGE retains higher single-statement
  throughput on short point/lookup/scan queries.
- Goraphdb's new run is consistent with its previous run (reads mostly within ±5–8%
  host noise; order_limit p99 improved 442 → 408 ms).

## Writes

| Query | Goraphdb (prev) | Goraphdb (new) | Neo4j 5.26 | AGE 1.7 |
| --- | ---: | ---: | ---: | ---: |
| `create_node` | 6.774 / 2,031 / 13.21 | 6.402 / 2,234 / 13.82 | 0.977 / 7,955 / 3.94 | 2.033 / 10,065 / 3.33 |
| `set_prop` | 6.657 / 2,383 / 11.51 | 6.337 / 2,571 / 10.23 | 0.218 / 25,449 / 1.43 | 0.885 / 3,951 / 13.11 |
| `merge_upsert` | 6.305 / 2,357 / 11.43 | 6.424 / 2,415 / 12.47 | 0.218 / 25,992 / 1.39 | unsupported |
| `create_edge` | 6.859 / 1,930 / 14.10 | 6.446 / 1,925 / 14.18 | 1.030 / 5,134 / 17.25 | 3.765 / 2,099 / 28.07 |

**Write comparison**

- Goraphdb's ~6.3–6.4 ms p50 and ~1.9k–2.6k ops/s are dominated by the server's strict
  per-commit fsync; it is ~6–7× slower than Neo4j at p50 on node/edge creation and
  ~29× slower on `set_prop`/`merge_upsert` (fast in-place updates). Against AGE, it is
  ~1.7× slower on `create_edge`, ~3.2× on `create_node`, and ~7.2× on `set_prop` (AGE
  does not support `MERGE` syntax). Goraphdb's p99 improved slightly for `set_prop`
  (11.5 → 10.2 ms).
- Neo4j has the fastest write path (0.22–1.03 ms p50, 5.1k–26k ops/s); AGE's
  optimistic-concurrency errors appear under the concurrent hot-vertex stress probe.

## Cypher features (one-shot ms; all supported checks passed)

| Feature | Goraphdb (prev) | Goraphdb (new) | Neo4j 5.26 | AGE 1.7 |
| --- | ---: | ---: | ---: | ---: |
| `count_nodes` | 6.783 | **6.823** | 70.121 | 25.167 |
| `group_by` | 26.537 | **31.472** | 67.924 | 68.646 |
| `distinct` | 23.836 | **21.854** | 36.192 | 71.551 |
| `with_agg` | 1.894 | **2.101** | 48.139 | 1127.284 |
| `unwind` | 0.309 | **1.922** | 15.967 | 7.107 |
| `collect` | 1.684 | **1.068** | 26.180 | 9.442 |
| `shortest_path` | 0.705 | **0.801** | 40.357 | error |
| `contains` | 0.257 | **0.306** | 20.731 | 0.512 |
| `range_where` | 0.353 | **0.392** | 20.743 | 0.407 |
| `create_path` | 10.218 | 8.842 | 21.631 | **3.349** |
| `merge_create` | 8.998 | **6.929** | 20.884 | error |
| `update_prop` | 5.631 | 7.141 | 23.674 | **4.558** |
| `delete_node` | 36.894 (764 rows) | **38.867 (835 rows)** | 111.160 (3,162) | 813.165 (3,610) |

Goraphdb passes all **13/13** feature queries and is fastest on 11/13, including
`count_nodes`, `group_by`, `distinct`, `with_agg`, `unwind`, `collect`, `shortest_path`,
`contains`, `range_where`, `merge_create`, and `delete_node` (row counts for `delete_node` reflect
the engine's write-phase state and are not identical across engines). AGE is fastest on
`create_path` and `update_prop` but fails `shortest_path`/`merge_create` and
`merge_upsert` with syntax errors. Neo4j passes all 13 but trails goraphdb on every
feature latency.

## Load, index build, and footprint

| Metric | Goraphdb | Neo4j 5.26 | AGE 1.7 |
| --- | ---: | ---: | ---: |
| Load engine time | 3.971 s | 4.258 s import wall (plus 0.603 s index setup) | 3.895 s |
| Load wall time | 4.480 s | 4.258 s import wall (plus 0.603 s setup) | 4.046 s |
| Unique constraint | 0.224 s | included in constraint setup | included in index setup |
| Secondary indexes (`name`,`id`) | **0.115 s** | included in 0.603 s setup | included in 3.895 s load total (0.687 s index step) |
| Idle RAM | **8.8 MiB** | 2.341 GiB | 163.5 MiB |
| Post-benchmark RAM | **37.7 MiB** | 2.602 GiB | 180 MiB |
| Disk usage | **269.5 MB** | 596.3 MB | 324.0 MB |

Goraphdb has the smallest disk and RAM footprint, comparable wall-clock load time to
AGE and Neo4j's import-only path, and the fastest standalone index build (0.115 s).
Its external-sort sequential index insertion is the main load-time win over earlier
rounds.

## Stress/concurrency probe

| Engine | Ops/sec | Errors |
| --- | ---: | ---: |
| Goraphdb | 615 | 0 |
| Neo4j | 2,000 | 0 |
| Apache AGE | 1,267 | 948 (`Entity failed to be updated: 3`) |

Goraphdb's 615/s (up from 458/s in the previous sample; same strict fsync path) stays
error-free under four writers updating the same vertex. Neo4j is fastest; AGE exhibits
its known optimistic-concurrency update failures.

## Verification / artifacts

- Full benchmark log: `bench/results/run-2026-12-20-all.log`
- Previous canonical snapshot: `bench/results/2026-12-20-before-rerun/`
- Canonical results: `bench/results/goraphdb.json`, `neo4j.json`, `age.json`,
  `load-{goraphdb,neo4j,age}.txt`, `resources-*.txt`
- Test/verification state inherited from the 2026-12-19 implementation report:
  `go test ./...`, targeted `-race`, SDK/integration, `go vet`, gofmt, `git diff
  --check`, and `./bench/ci_gate.sh` all green.
