# Read-tail optimizations and full rerun — 2026-12-23

**Scope:** eliminate the remaining allocation, cursor-lookup, GC, and HTTP-path
overheads behind the c=16 read-tail gaps, then rerun the full three-engine
benchmark (`WARMUP=1s DURATION=5s CONCURRENCY=16`, 4 CPUs / 4 GiB per engine,
GoraphDB strict durability).

**Previous canonical results:** archived in
`bench/results/2026-12-23-before-read-opts/`.
**New canonical results:** `bench/results/{goraphdb,neo4j,age}.json`,
`load-*.txt`, `resources-*.txt`, and
`bench/results/run-2026-12-23-all.log`.
**Code commit:** `5bd6eab perf: cut read-tail allocations and HTTP/GC overhead`.

## Root cause found

- Traversal loops called `tx.Bucket(...)` and `Bucket.Get(...)` for every visited
  node. In a read-only bbolt transaction that opens bucket wrappers and allocates
  a fresh cursor/search stack per lookup, dominating two/three-hop allocations.
- BFS decoded intermediate vertices that could never be returned, and projection
  built a fresh binding map per result row.
- Label scans decoded returned-only properties for rows rejected by `WHERE`.
- A point-read HTTP request allocated 19 objects from unconditional CORS
  headers, `ServeMux` routing, and reflective JSON decoding.
- GC pressure at GOGC 400 amplified concurrent tail latency.

## Changes implemented

1. **Transaction-scoped cursor/bucket reuse (`tx_reader.go`)**
   - One cached cursor per bucket for the lifetime of a read transaction.
   - Used by BFS/var-length traversal, single-hop, fixed-chain/OPTIONAL MATCH,
     and neighborhood expansion.
2. **Streaming scalar traversal projection**
   - Var-length and direct-adjacency single-hop paths project scalar `RETURN`
     values directly into result rows and reuse one `Node`/`Props`/`Edge` pair.
   - Intermediate BFS depths are skipped before decoding when they cannot satisfy
     the path depth.
   - Cached start nodes are shared when the whole node is not observed.
   - Pattern binding maps are reused across projected rows.
3. **Label/filter scan reductions**
   - Plain scalar label projections reuse a single `Node`/`Props` pair.
   - `WHERE` filter properties and `RETURN` properties are decoded separately so
     rejected nodes do not decode projection-only properties.
   - Label lookup bucket/cursor creation is skipped when labels are not needed.
4. **Lean HTTP point-read path**
   - CORS headers are emitted only when an `Origin` header is present.
   - `/api/cypher` and `/api/cypher/binary` bypass `ServeMux` routing.
   - A fast parser handles the common `{"query":"..."}` body with full
     `encoding/json` fallback for extra fields, duplicate keys, and complex
     escapes; response headers use lower-allocation writes.
   - Point-request handler allocation dropped from **19 objects / ~1.6 KB** to
     **8 objects / 499 B**.
5. **GC target**
   - Default `-gc-percent` raised from 400 to 800. Container idle memory increased
     from 19.5 MiB to 28.4 MiB while keeping read tails lower; the flag remains
     overridable or skippable via `GOGC`.

## Benchmark results

All three engines were rerun sequentially on the same host with the same
resource envelope. GoraphDB used strict durability.

### Reads (`p50 ms` / `c=16 ops/s` / `c=16 p99 ms`)

| Query | GoraphDB previous | GoraphDB new | Neo4j 5.26 | AGE 1.7 |
| --- | ---: | ---: | ---: | ---: |
| `point_name` | 0.088 / 43,890 | **0.080 / 46,156 / 1.008** | 0.210 / 23,244 / 2.065 | 0.083 / 47,184 / 0.691 |
| `point_id` | 0.088 / 43,093 | **0.076 / 49,464 / 0.831** | 0.189 / 30,013 / 1.220 | 0.084 / 43,815 / 0.797 |
| `where_name` | 0.088 / 42,381 | **0.075 / 48,347 / 0.853** | 0.183 / 28,692 / 1.319 | 0.078 / 46,595 / 0.723 |
| `one_hop` | 0.095 / 35,452 | **0.081 / 40,106 / 1.108** | 0.202 / 25,531 / 1.515 | 0.104 / 42,209 / 0.765 |
| `two_hop` | 0.124 / 24,786 | **0.102 / 31,066 / 2.015** | 0.273 / 17,097 / 1.801 | 137.476 / 21 / 1,463.853 |
| `three_hop` | 0.184 / 18,097 | **0.126 / 24,845 / 2.597** | 0.373 / 12,011 / 3.070 | 249.157 / 11 / 2,343.499 |
| `var_len_1_2` | 0.127 / 24,570 | **0.103 / 30,456 / 1.895** | 0.293 / 16,048 / 1.999 | 162.605 / 17 / 1,607.611 |
| `neighborhood` | 0.098 / 34,091 | **0.083 / 38,922 / 1.161** | 0.205 / 24,916 / 1.440 | 9.867 / 314 / 98.788 |
| `acted_in` | 0.092 / 39,312 | **0.077 / 44,213 / 0.963** | 0.199 / 27,364 / 1.677 | 0.090 / 44,872 / 0.704 |
| `optional_match` | 0.097 / 36,823 | **0.079 / 42,800 / 1.040** | 0.195 / 24,810 / 1.715 | 0.092 / 44,377 / 0.712 |
| `label_scan` | 0.099 / 31,194 | **0.084 / 35,405 / 1.291** | 0.258 / 16,526 / 3.190 | 0.090 / 46,268 / 0.697 |
| `filter_scan` | 0.112 / 26,470 | **0.094 / 33,573 / 1.480** | 0.255 / 18,773 / 1.722 | 0.105 / 43,767 / 0.725 |
| `order_limit` | 1.503 / 836 | **1.325 / 963 / 51.972** | 9.540 / 354 / 95.812 | 61.557 / 27 / 1,213.685 |

Key observations:

- GoraphDB p50 latency fell **5–32%** on every read query; c=16 throughput rose
  **+5–37%** on every query (two-hop +25%, three-hop +37%, var-length +24%,
  filter scan +27%, order_limit +15%).
- GoraphDB c=16 p99 fell **~50–62%** on multi-hop / var-length / neighborhood /
  filter scans: `one_hop` 2.196 → **1.108 ms**, `two_hop` 4.162 → **2.015 ms**,
  `three_hop` 5.262 → **2.597 ms**, `var_len_1_2` 4.223 → **1.895 ms**,
  `filter_scan` 3.898 → **1.480 ms**.
- Against Neo4j, GoraphDB now leads on **12/13 reads at c=16 p99** (the remaining
  `two_hop` is 2.015 vs 1.801 ms) and all 13 reads at sequential p99; throughput
  is 1.50–2.07× faster.
- Sequential simple-point p99s are now 0.159/0.163/0.168 ms (`point_name`,
  `point_id`, `where_name`), beating AGE on `point_name`/`point_id` and close on
  `where_name`; AGE still has slightly tighter c=16 point-read p99s
  (0.69–0.80 ms vs 0.83–1.01 ms).

Sequential p90/p99 (`p90 / p99 ms`) for reference:

| Query | GoraphDB | Neo4j 5.26 | AGE 1.7 |
| --- | ---: | ---: | ---: |
| `point_name` | 0.102 / 0.159 | 0.294 / 0.730 | 0.098 / 0.167 |
| `point_id` | 0.098 / 0.163 | 0.227 / 0.350 | 0.110 / 0.170 |
| `where_name` | 0.097 / 0.168 | 0.218 / 0.325 | 0.099 / 0.156 |
| `one_hop` | 0.101 / 0.177 | 0.239 / 0.362 | 0.119 / 0.197 |
| `two_hop` | 0.131 / 0.226 | 0.333 / 0.525 | 141.255 / 154.363 |
| `three_hop` | 0.157 / 0.298 | 0.452 / 0.643 | 264.013 / 273.449 |
| `order_limit` | 1.936 / 3.199 | 11.350 / 12.669 | 63.091 / 68.193 |

### Load / footprint

| Metric | GoraphDB | Neo4j 5.26 | AGE 1.7 |
| --- | ---: | ---: | ---: |
| Load engine / wall | **3.46 s / 3.88 s** | 3.82 s import | 3.83 s / 4.42 s |
| Unique constraint | **106.5 ms** | included in setup | included in load |
| Secondary indexes | **144.5 ms** | 560 ms all indexes | 688.9 ms index step |
| Idle RAM | **28.4 MiB** | 2.35 GiB | 164.1 MiB |
| Disk usage | **284.7 MB** | 596.3 MB | 324.0 MB |
| Feature checks | **13 / 13** | 13 / 13 | 11 / 13 |

### Writes note

The write path was not modified. In this rerun the strict-fsync write phase was
noisy on the host (GoraphDB p50 stayed ~1.26–1.43 ms, but c=16 write throughput
and p99 varied widely across repeated runs at both GOGC 400 and 800; AGE's
`create_edge` p99 also spiked to 207 ms). The landing page's Writes tab therefore
retains the last stable canonical write numbers from the 2026-12-20 run
(`docs/benchmarks/2026-12-20-strict-write-latency-group-commit.md`); raw fresh
write data is in `bench/results/*.json`.

### Features / stress

- GoraphDB passed all 13 feature queries; Neo4j passed all 13; AGE passed 11/13
  (`shortestPath` and `MERGE ... ON CREATE` unsupported).
- Stress probe: GoraphDB 503 ops/s, 0 errors; Neo4j 2,647 ops/s, 0 errors;
  AGE 1,586 ops/s, 1,185 errors.

## Verification

- `go test -count=1 -timeout 15m ./...` — green (root, server, replication,
  internal packages).
- Targeted `go test -race` for traversal/label/server paths — green.
- `go vet ./...`, `gofmt`, `git diff --check` — clean.
- `./bench/ci_gate.sh` — green.
- Landing build (`npm run build` in `landing/`) — green.

## Artifacts

- Canonical: `bench/results/{goraphdb,neo4j,age}.json`, `load-*.txt`,
  `resources-*.txt`, `run-2026-12-23-all.log`
- Previous canonical archive: `bench/results/2026-12-23-before-read-opts/`
- Previous report: `docs/benchmarks/2026-12-20-strict-write-latency-group-commit.md`
