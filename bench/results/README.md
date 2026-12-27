# Benchmark results inventory

Raw results for the goraphdb vs Neo4j 5.26 vs Apache AGE 1.7 harness. See
[`../README.md`](../README.md) for methodology and
[`../../docs/benchmarks/2026-12-17-benchmark-rerun-guide-and-handoff.md`](../../docs/benchmarks/2026-12-17-benchmark-rerun-guide-and-handoff.md)
for rerun instructions and a fresh-session handoff. The latest competitor
comparison is in
[`../../docs/benchmarks/2026-12-23-read-tail-optimizations-and-rerun.md`](../../docs/benchmarks/2026-12-23-read-tail-optimizations-and-rerun.md)
(previous rounds: `2026-12-20-strict-write-latency-group-commit.md`,
`2026-12-20-further-optimizations-and-rerun.md`,
`2026-12-20-competitor-recomparison-and-rerun.md`, `2026-12-19-next-steps-and-rerun.md`).

## Current numbers: `2026-12-27-group-commit/`

Median of 3 rounds on the corrected harness (`<backend>.json`), the single
rounds (`round-N/`) and the log. The report takes AGE's multi-hop reads from the
longer run in `2026-12-23-params/age-reads-6s.json`.
See [`the report`](../../docs/benchmarks/2026-12-27-group-commit.md).
The runs before are in `2026-12-27-new-engine/` (before the change to group
commit) and `2026-12-24-page-log/` (the old Cypher engine).

## Last run of the old harness

Kept for history. Its `set_prop` and `merge_upsert` rewrote unchanged values
and are not comparable with the current numbers.

| File | Contents |
| --- | --- |
| `goraphdb.json` | Latest goraphdb full benchmark (2026-12-23 read-tail optimization rerun) |
| `neo4j.json`, `age.json` | Latest Neo4j / AGE full benchmark (2026-12-23 full three-engine rerun) |
| `run-2026-12-23-all.log` | Latest 2026-12-23 full three-engine orchestration log |
| `load-goraphdb.txt`, `load-neo4j.txt`, `load-age.txt` | Loader outputs + wall/engine timings |
| `resources-*.txt`, `resources-*-post.txt` | Idle and post-benchmark container RAM/CPU/disk captures |
| `run-2026-12-20-groupcommit-straggler.log` | Previous 2026-12-20 strict write group-commit goraphdb rerun log |
| `run-2026-12-20-groupcommit-fix.log` | Intermediate no-quiet-wait write rerun log |
| `run-2026-12-20-opt2-final.log` | 2026-12-20 further-optimizations goraphdb rerun log (after sparse-ID cursor refinement) |
| `run-2026-12-20-opt2-all.log` | 2026-12-20 further-optimizations full three-engine log |
| `run-2026-12-20-all.log` | Earlier 2026-12-20 full three-engine orchestration log |
| `run-2026-12-19-all.log` | 2026-12-19 full three-engine orchestration log (includes successful AGE rerun after initdb wait hardening) |
| `run-2026-12-18-expansion.log` | Previous 2026-12-18 competitive-expansion goraphdb full rerun log |
| `run-2026-12-17.log`, `run-2026-12-17-goraphdb-final.log`, `run-2026-12-17-opt-final.log`, `run-2026-12-17-bbolt-tuning.log` | Earlier 2026-12-17 full/pre-optimization logs |
| `run-2026-12-18-p0-final.log` | 2026-12-18 P0-fixes goraphdb full rerun log |
| `goraphdb-features-opt4.json`, `goraphdb-features-tuning2.json` | Feature-only quick-check outputs from earlier optimization passes |

Every JSON report (`<backend>.json`) contains `reads`, `writes`, `features`, and
`stress` sections with per-query validation/status, sequential latency stats, and
concurrent throughput stats.

## Preserved archives

| Directory | Contents / purpose |
| --- | --- |
| `2026-12-16-baseline/` | Original pre-optimization 2026-12-16 full three-engine baseline (all JSON, load/resource logs, original `run.log`) |
| `2026-12-17-final/` | Full 2026-12-17 three-engine run after the initial improvement plan; includes Neo4j/AGE results used in the report and the goraphdb rerun after SET/DELETE fixes |
| `2026-12-17-bbolt-tuning/` | Intermediate goraphdb run after safe bbolt options and write-query cache tuning, including `goraphdb-writes-tuning.json` |
| `2026-12-17-final-opt/` | 2026-12-17 follow-up goraphdb run after standalone write batching, streaming analytics/traversals, lock-free query cache, top-K scans, etc., including feature-only outputs |
| `2026-12-18-before-p0/` | Snapshot of canonical results before the 2026-12-18 P0 implementation and rerun |
| `2026-12-18-p0-run1/` | First 2026-12-18 P0 goraphdb rerun (before scalar selective-decoder refinement) |
| `2026-12-18-p0/` | Final 2026-12-18 P0 goraphdb rerun |
| `2026-12-18-before-expansion/` | Snapshot of canonical results before the 2026-12-18 competitive-expansion work |
| `2026-12-18-expansion/` | Final 2026-12-18 competitive-expansion goraphdb rerun |
| `2026-12-19-before-next-steps/` | Snapshot of canonical goraphdb/Neo4j/AGE results before the 2026-12-19 next-steps implementation and full rerun |
| `2026-12-20-before-rerun/` | Snapshot of canonical 2026-12-19 goraphdb/Neo4j/AGE results before the 2026-12-20 competitor re-comparison rerun |
| `2026-12-20-before-further-opts/` | Snapshot of canonical 2026-12-20 (earlier) goraphdb/Neo4j/AGE results before scan/GC/load optimizations and final rerun |
| `2026-12-20-before-group-commit-fix/` | Snapshot of canonical 2026-12-20 results before strict write group-commit timer/straggler fixes |
| `2026-12-23-before-read-opts/` | Snapshot of canonical 2026-12-20 results before read-tail optimization and 2026-12-23 full rerun |

Before rerunning, copy the canonical files into a new dated archive directory so old
results are preserved (see the rerun guide §3.1).
