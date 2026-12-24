# goraphdb vs Neo4j vs Apache AGE benchmark harness

A reproducible, container-isolated benchmark comparing **goraphdb** (`github.com/mstrYoda/goraphdb`),
**Neo4j 5.26 Community**, and **Apache AGE 1.7 (PostgreSQL 17)** on an identical
100k-node / 550k-edge social graph.

All three engines run in Docker on the same host, one at a time, with identical
resource limits (4 CPUs, 4 GB RAM) and a host-resident Go driver. Each run starts
on a fresh volume, bulk-loads the same deterministic dataset through each engine's
canonical offline import path, builds equivalent indexes, and then measures:

- **Bulk load** — wall-clock load time plus post-load index build time and disk/RAM footprint.
- **Read latency** — closed-loop sequential client (concurrency 1), warmup + timed window,
  reporting p50/p90/p95/p99/max and min/mean.
- **Read throughput** — 16 concurrent workers, same queries, reporting ops/s and
  per-operation latency percentiles under concurrency.
- **Write latency & throughput** — same methodology for create / update / MERGE / edge-create.
- **Cypher feature coverage** — one request per feature (aggregations, DISTINCT, WITH,
  UNWIND, collect, shortestPath, CONTAINS, range predicates, paths, MERGE ON CREATE,
  property update, delete).
- **Hot-vertex update stress** — 4 workers concurrently `SET` the same property on the
  same vertex for 1s; quantifies optimistic-concurrency errors (an AGE 1.7 issue).

## Results

The current numbers are in `bench/results/2026-12-24-page-log/` (median of 3 rounds,
`ROUNDS=3 WARMUP=1s DURATION=2s CONCURRENCY=16`), analysed in
[`docs/benchmarks/2026-12-24-page-log-benchmark.md`](../docs/benchmarks/2026-12-24-page-log-benchmark.md).
The files below are from the last run of the old harness, whose writes are not comparable; previous rounds are preserved in dated `bench/results/2026-*/`
archive directories (see `results/README.md`):

| File | Contents |
| --- | --- |
| `goraphdb.json`, `neo4j.json`, `age.json` | Full per-query latency/throughput stats, feature results, stress probe |
| `load-goraphdb.txt`, `load-neo4j.txt`, `load-age.txt` | Raw bulk-load logs and timings |
| `resources-*.txt`, `resources-*-post.txt` | Idle and post-benchmark container RAM/CPU/disk stats |
| `run-2026-12-20-groupcommit-straggler.log` | Latest goraphdb rerun log after strict write group-commit optimization |
| `run-2026-12-20-opt2-all.log`, `run-2026-12-20-opt2-final.log` | Full three-engine orchestration log and previous goraphdb rerun log |
| `run-2026-12-20-all.log` | Earlier 2026-12-20 full rerun orchestration log |

The latest analysis, baseline, prioritized improvement plan, rerun guide, and raw-file inventory are in:
- [`docs/benchmarks/2026-12-23-read-tail-optimizations-and-rerun.md`](../docs/benchmarks/2026-12-23-read-tail-optimizations-and-rerun.md)
- [`docs/benchmarks/2026-12-20-strict-write-latency-group-commit.md`](../docs/benchmarks/2026-12-20-strict-write-latency-group-commit.md)
- [`docs/benchmarks/2026-12-20-further-optimizations-and-rerun.md`](../docs/benchmarks/2026-12-20-further-optimizations-and-rerun.md)
- [`docs/benchmarks/2026-12-20-competitor-recomparison-and-rerun.md`](../docs/benchmarks/2026-12-20-competitor-recomparison-and-rerun.md)
- [`docs/benchmarks/2026-12-19-next-steps-and-rerun.md`](../docs/benchmarks/2026-12-19-next-steps-and-rerun.md)
- [`docs/benchmarks/2026-12-17-benchmark-rerun-guide-and-handoff.md`](../docs/benchmarks/2026-12-17-benchmark-rerun-guide-and-handoff.md)
- [`docs/benchmarks/2026-12-17-goraphdb-vs-neo4j-vs-age-after-optimizations.md`](../docs/benchmarks/2026-12-17-goraphdb-vs-neo4j-vs-age-after-optimizations.md)
- [`docs/benchmarks/2026-12-16-graphdb-vs-neo4j-vs-age.md`](../docs/benchmarks/2026-12-16-graphdb-vs-neo4j-vs-age.md)
- [`docs/benchmarks/2026-12-16-improvement-plan.md`](../docs/benchmarks/2026-12-16-improvement-plan.md)
- [`results/README.md`](results/README.md)

## Dataset

Generated deterministically by `cmd/dataset-gen` (`PCG(42, 99)` seed):

| Entity | Count | Properties / shape |
| --- | --- | --- |
| `Person` | 100,000 | `id` (0..99999), `name` (`Person_i`), `age` (18..65), `city` (`City_0..49`) |
| `Movie` | 10,000 | `id`, `title` (`Movie_j`), `year` (1970..2025) |
| `FOLLOWS` | 500,000 | `Person -> Person`, exactly 5 outgoing edges per person, `since` (2000..2025) |
| `ACTED_IN` | 50,000 | `Person -> Movie`, persons 0..49999 each act in one movie |

Hubs are bounded: every person has out-degree 5 in `FOLLOWS`, and in-degree follows a
random distribution (average 5). The graph is dense enough that 2/3-hop queries return
many rows unless `LIMIT 50` is used, which the query suite applies.

## Query suite

Every engine runs the same query text with bound parameters. Keys are drawn at random
from all 100,000 persons (`KEYS=16` keeps all data hot instead). Before reads and before
writes, 16 workers cycle through all queries for 10 s, which gives a JVM time to compile.

AGE takes parameters through server-side prepared statements. PostgreSQL's cached generic
plan is faster for single-node lookups but scans for relationship patterns, so the harness
lets AGE plan those on every call. Both choices give AGE its faster result.

### Reads (13)

| ID | Query template | Expected rows |
| --- | --- | --- |
| `point_name` | `MATCH (p:Person {name: $name}) RETURN p.name` | 1 |
| `point_id` | `MATCH (p:Person {id: $id}) RETURN p.name` | 1 |
| `where_name` | `MATCH (p:Person) WHERE p.name = $name RETURN p.name` | 1 |
| `one_hop` | `MATCH (p:Person {name: $name})-[:FOLLOWS]->(f) RETURN f.name LIMIT 20` | 5 |
| `two_hop` | `MATCH (p:Person {name: $name})-[:FOLLOWS*2..2]->(x) RETURN x.name LIMIT 50` | ≥1 (validated ≤50) |
| `three_hop` | `MATCH (a:Person {name: $name})-[:FOLLOWS*3..3]->(x) RETURN x.name LIMIT 50` | ≥1 |
| `var_len_1_2` | `MATCH (p:Person {name: $name})-[:FOLLOWS*1..2]->(x) RETURN x.name LIMIT 50` | ≥1 |
| `neighborhood` | `MATCH (p:Person {name: $name})-[r]->(n) RETURN type(r), n.name LIMIT 50` | 5–6 |
| `acted_in` | `MATCH (p:Person {name: $name})-[:ACTED_IN]->(m:Movie) RETURN m.title LIMIT 20` | 1 (persons 0..49999) |
| `optional_match` | `MATCH (p:Person {name: $name}) OPTIONAL MATCH (p)-[:ACTED_IN]->(m:Movie) RETURN m.title` | 1 |
| `label_scan` | `MATCH (p:Person) RETURN p.name LIMIT 20` | 20 |
| `filter_scan` | `MATCH (p:Person) WHERE p.age > 50 RETURN p.name LIMIT 20` | 20 |
| `order_limit` | `MATCH (p:Person) RETURN p.name, p.age ORDER BY p.age DESC LIMIT 10` | 10 |

Notes:
- The committed 2026-12-16 baseline predates fixed multi-hop chain support in goraphdb;
  the suite keeps variable-length `*2..2` / `*3..3` for all engines to preserve an
  identical logical query across the three engines and comparability with that run.
  goraphdb now also supports fixed chains (`-[:FOLLOWS]->()-[:FOLLOWS]->()`).
- `neighborhood` uses a directed untyped relationship pattern. An undirected untyped
  pattern (`-[r]-`) did not complete within 2.5 minutes on AGE 1.7 and was excluded from
  the timed suite.
- `order_limit` is intentionally an unindexed sort (`ORDER BY age DESC` with no index on
  `age`) to measure sort + top-k behavior across engines.

### Writes (4)

Each write uses a random person and **a value that was never written before**. This
matters: Neo4j is three to four times faster when a `SET` does not change the value, and the
harness up to 2026-12-23 wrote the same 16 values over and over. Older `set_prop` and
`merge_upsert` results are therefore not comparable. A write must report exactly one row,
so an engine that does nothing fails validation instead of looking fast.

| ID | Query |
| --- | --- |
| `create_node` | `CREATE (e:Event {k: $k, v: $v}) RETURN e.k` |
| `set_prop` | `MATCH (p:Person {name: $name}) SET p.age = $age RETURN p.name` |
| `merge_upsert` | `MERGE (p:Person {name: $name}) ON MATCH SET p.age = $age RETURN p.name` (unsupported by AGE 1.7) |
| `create_edge` | `MATCH (a:Person {name: $a}) MATCH (b:Person {name: $b}) CREATE (a)-[:FOLLOWS {since: 2026}]->(b) RETURN 1` |

### Mixed workload

16 workers, 80% reads (`point_name` and `one_hop`) and 20% `set_prop`, reported
separately as `mixed.reads` and `mixed.writes`.

### Feature coverage (13)

Each feature query is executed once after the timed phases:

`count_nodes`, `group_by`, `distinct`, `with_agg`, `unwind`, `collect`, `shortest_path`,
`contains`, `range_where`, `create_path`, `merge_create`, `update_prop`, `delete_node`.

`delete_node` removes at most one `Event` node created during the write phase (`k_1`).

### Stress probe

After the timed phases, 4 workers repeatedly run
`MATCH (p:Person {name: $name}) SET p.age = $age RETURN p.name` on `Person_0` for 1s
(`stress.overlapping_set` in the JSON). This intentionally targets the same vertex to
expose concurrency-control behavior that random keys mostly avoid.

## Load paths and index setup

All engines receive the same resource envelope via `docker-compose.yml`:
`cpus: 4`, `mem_limit: 4g`. Each service uses a named Docker volume, is stopped and
removed between runs, and runs sequentially.

| Backend | Bulk load | Index setup after load | Runtime durability |
| --- | --- | --- | --- |
| goraphdb | `bench/loaders/goraphdb`: public Go API, `DB.AddNodeBatchWithLabels` in batches of 5,000 + `AddEdgeBatch`; `NoSync=true` for offline load | `CreateUniqueConstraint("Person","name")` (batched per-shard writes), `CreateIndexes("name", "id")` (single-pass multi-index build with externally sorted sequential key insertion into the range/equality index) | Server `cmd/graphdb-ui` with default `-storage-sync strict` |
| Neo4j | `neo4j-admin database import full` from CSV (`persons.csv`, `movies.csv`, `follows.csv`, `acted.csv`) | `CREATE CONSTRAINT ... REQUIRE p.name IS UNIQUE`, `CREATE INDEX ... p.id`, `CREATE INDEX ... m.title`, then `CALL db.awaitIndexes()` | Container defaults (heap 2g, page cache 1g) |
| Apache AGE | `bench/cmd/age-loader`: `COPY` directly into AGE label tables using graphid `(label_id << 48) | seq`, then advance each label sequence so later `CREATE` does not collide | GIN on `Person.properties`, expression btree/unique indexes on `name`/`id`/`title`; AGE 1.7 auto-creates edge endpoint btree indexes; `ANALYZE` all tables | PostgreSQL defaults (`shared_buffers=1GB`, `work_mem=64MB`, `maintenance_work_mem=1GB`, `effective_cache_size=3GB`, `max_connections=200`) |

Notes:
- goraphdb's server runs with its durable default (fsync). Its loader disables per-commit
  fsync during offline load (analogous to `neo4j-admin import` and PostgreSQL `COPY`), but
  index creation is included in the reported load time.
- goraphdb `CreateUniqueConstraint` scans existing nodes, then writes the unique index in
  bounded per-shard batches (10,000 entries per transaction). The recorded baseline run
  predates this batching (it did one transaction per entry; see improvement plan P0-4).
- AGE's raw `COPY` bypasses the per-label sequences; the loader advances them with
  `setval(seq, max_entry_id + 1, false)` so `CREATE` statements used by feature/write
  tests generate new graphids rather than colliding with imported rows.
- Neo4j's `neo4j-admin import` mints its own internal node IDs; a separate integer `id`
  property is imported so `point_id` works identically on all engines.

## Running

```bash
cd bench

# Full clean run (builds binaries + goraphdb image, regenerates dataset, runs all
# backends sequentially on fresh volumes):
WARMUP=1s DURATION=5s CONCURRENCY=16 ./run.sh all

# Publishable numbers: 3 rounds on fresh volumes, engines alternating. Every round is kept
# in $RESULTS/round-N; $RESULTS/<backend>.json holds the medians.
ROUNDS=3 RESULTS=results/my-run DURATION=2s ./run.sh all

# Or one backend:
./run.sh goraphdb
./run.sh neo4j
./run.sh age
```

Environment overrides: `WARMUP` (default `1s`), `DURATION` (default `3s`),
`CONCURRENCY` (default `16`), `KEYS` (default `100000`), `ROUNDS` (default `1`), `RESULTS`
(default `results`).

Individual harness invocations (useful for debugging; requires a running backend):

```bash
go run ./cmd/dataset-gen -out dataset/out
./bin/bench -backend goraphdb -url http://127.0.0.1:7474 -only reads,writes,features,stress
./bin/age-loader -dsn 'postgres://bench:bench@localhost:5455/bench?sslmode=disable' -dataset dataset/out
```

`bench` is a separate Go module (`bench/go.mod`) that replaces
`github.com/mstrYoda/goraphdb` with the parent repository, so the goraphdb image and
loader always build against the working tree under test.

## Lightweight CI regression gate

`./ci_gate.sh` runs a deterministic 10k-node planner regression test
(`TestPlannerRegressionGate`) and writes a JSON latency/counter report
(`bench/results/ci-gate.json` by default). Rather than relying on noisy host
throughput thresholds, it fails if an indexed lookup/traversal regresses to a full
label scan, if streaming LIMIT scans visit too many nodes, or if result correctness
breaks. The `planner-gate` GitHub Actions job runs the same script and uploads the JSON
report as an artifact.

## Harness internals

| Path | Purpose |
| --- | --- |
| `cmd/dataset-gen/` | Deterministic TSV + Neo4j CSV dataset generator |
| `cmd/bench/` | Driver: backend adapters (goraphdb HTTP, Neo4j Bolt, AGE pgx), query suite, stats, feature tests, stress probe, JSON report writer |
| `cmd/age-loader/` | Direct PostgreSQL `COPY` loader for AGE + index/sequence setup |
| `loaders/goraphdb/` | Direct Go API loader for goraphdb |
| `Dockerfile.goraphdb` | Lean goraphdb server + loader image |
| `docker-compose.yml` | Service definitions, ports, limits, volumes |
| `run.sh` | Orchestration: build, load, start, resource capture, benchmark, teardown |

### Protocol paths

- **goraphdb**: HTTP `POST /api/cypher` with JSON; the response embeds `rows`, `columns`,
  `rowCount`, and server-side `execTimeMs`. The visualization `graph` payload is opt-in
  (`?graph=true` or `X-Graphdb-Include-Graph: true`, used by the management UI) and is
  omitted for API/benchmark clients. A compact msgpack response is available via
  `POST /api/cypher/binary` or `Accept: application/x-msgpack` / `?format=msgpack` on
  `/api/cypher`; see `server/server_bench_test.go` for a node-return comparison.
- **Neo4j**: official `github.com/neo4j/neo4j-go-driver/v5` over Bolt (`bolt://127.0.0.1:7476`),
  autocommit transactions. Earlier smoke work used HTTP tx/commit; the final harness uses
  Bolt for a fair comparison against native protocols.
- **AGE**: `pgx/v5` connection pool to PostgreSQL port 5455, each query wrapped as
  `SELECT * FROM ag_catalog.cypher('social', $$...$$) AS (c0 agtype, ...)`.

### Statistics

Latency and throughput are computed from individual client-observed operation durations
(including network, protocol, server execution, and result transfer). Percentiles use the
nearest-rank method on all samples in the window. `ops` in each stats object is the sample
count, so short windows on slow queries expose how many samples backed a percentile.

## Reproducibility caveats

- Timings are from a single host (Apple Silicon macOS, arm64, Docker 29.8.2 with 12 CPUs
  and ~12.6 GB RAM allocated). Absolute latency is hardware-dependent; cross-engine ratios
  and feature behavior are the useful signal.
- No JVM/GC tuning beyond the compose environment was done for Neo4j; goraphdb used
  defaults; AGE used the compose PostgreSQL settings. All engines were given the same
  cgroup limits, but their internal memory configurations differ (notably Neo4j's 2g heap
  + 1g page cache vs goraphdb's small default footprint vs AGE's 1GB shared buffers).
- The suite measures single-query autocommit operations, not batched multi-statement
  transactions or bulk write throughput.
- AGE 1.7 limitations observed during harness construction are documented in the report:
  `ON CREATE`/`ON MATCH` syntax unsupported, `shortestPath()` unsupported, undirected
  untyped `-[r]-` did not complete, and concurrent same-vertex updates returned
  `Entity failed to be updated: 3`.
