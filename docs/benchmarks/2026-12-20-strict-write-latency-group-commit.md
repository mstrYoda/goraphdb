# Strict write latency: group-commit timer elimination — 2026-12-20

**Goal:** reduce strict-durability standalone write latency/throughput (roadmap item 1
from the previous report) without weakening crash safety or defaults.

**Previous canonical write results:** archived in
`bench/results/2026-12-20-before-group-commit-fix/`.
**New canonical goraphdb result:** `bench/results/goraphdb.json`,
`bench/results/run-2026-12-20-groupcommit-straggler.log` (final).
Intermediate log: `bench/results/run-2026-12-20-groupcommit-fix.log` (timer removed,
before straggler batching refinement).

## Root cause found

Profiling in the benchmark container showed the write path was not primarily paying
the filesystem fsync cost:

- On the copied 285 MB database on a Docker named volume, direct strict
  `bbolt.Update` p50 was **~1.7 ms** (single tiny tx), while our sequential
  `shard.writeUpdate` p50 was **~3.2 ms**, and the full benchmark write p50 was
  **~6.5 ms**.
- A `time.NewTimer(300µs)` measurement in the same container took **1.3–3.4 ms**
  (mean ~2.6 ms) before firing due to container timer/scheduler overshoot.
- The group-commit coordinator waited for `300µs` quiet after every wake-up to
  coalesce concurrent writers. That timer wait was therefore adding **~1.5–3 ms to
  every commit**, including single sequential writes, and limiting concurrent
  throughput as well.
- For reference: direct strict `bbolt.Update` on the same volume was 1.69 ms p50;
  `NoSync` + one manual `bdb.Sync()` was 0.66 ms; the default strict bbolt commit
  itself remains unchanged and keeps its crash-safe data-then-meta fsync ordering.

## Change implemented (`storage.go`)

1. **Removed the timer-based quiet window entirely.**
   - `commitLoop` now drains and commits the queued callbacks as soon as it wakes.
   - Writers that arrive while a commit is in flight naturally accumulate in the
     queue and are committed together by the next transaction.
   - Single sequential writes pay no artificial delay (previously ~1.5–3 ms).
2. **Added a bounded, timer-free straggler yield for concurrent batches.**
   - When more than one writer holds a write slot and some have not yet enqueued,
     `waitForStragglers` yields the processor with `runtime.Gosched()` for at most
     **200 µs** (using a monotonic `time.Now` deadline, no timer wakeup).
   - Single-writer and `NoSync` paths return immediately.
   - This recovers batching for concurrent/stress workloads without the container
     timer overshoot.
3. No durability semantics changed: strict mode still commits through bbolt with its
   crash-safe COW ordering; only scheduling/coalescing was fixed.

## Results (strict durable standalone server, 4 CPU / 4 GiB)

### Timed writes (`p50 / c=16 ops/s / c=16 p99 ms`)

| Query | Goraphdb previous | Goraphdb new | Neo4j 5.26 | AGE 1.7 |
| --- | ---: | ---: | ---: | ---: |
| `create_node` | 6.589 / 2,341 / 13.16 | **1.590 / 4,723 / 5.77** | 0.870 / 8,588 / 3.98 | 0.638 / 11,185 / 5.60 |
| `set_prop` | 6.523 / 2,563 / 13.49 | **1.415 / 5,519 / 4.22** | 0.217 / 25,172 / 1.46 | 2.339 / 3,792 / 9.17 |
| `merge_upsert` | 6.205 / 2,570 / 11.74 | **1.426 / 5,440 / 5.71** | 0.216 / 25,650 / 1.44 | unsupported |
| `create_edge` | 6.481 / 1,988 / 13.42 | **1.589 / 2,766 / 18.68** | 0.831 / 8,491 / 3.23 | 2.819 / 2,095 / 35.77 |

- Sequential strict-write p50 fell **~4.1–4.6×** (6.2–6.6 ms → 1.4–1.6 ms).
- c=16 throughput rose **+39–115%** (2.0–2.6k → 2.8–5.5k ops/s); p99 improved on
  the three node/update paths (11.7–13.5 ms → 4.2–5.8 ms), while `create_edge`
  p99 rose to 18.7 ms.
- Goraphdb now beats AGE on `set_prop` latency/throughput and `create_edge`
  latency/throughput, and beats AGE's `merge_upsert` (AGE does not support MERGE);
  Neo4j remains faster on all writes but the gap is far smaller.

### Reads / load unchanged

- Read p50s/throughputs remain in the optimized range from the previous report
  (point reads ~0.088 ms / 43–44k ops/s, c=16 p99 ~1.0 ms; `order_limit` ~1.5 ms /
  835 ops/s). Load remained ~3.55 s engine / ~3.93 s wall, disk ~284.7 MB.
- Verification: full `go test -count=1 -timeout 10m ./...` green (root 35.4 s,
  replication 98.8 s, server 1.0 s, internal 0.5 s); targeted `-race` green;
  SDK/integration green; `go vet ./...`, gofmt, `git diff --check`, and
  `./bench/ci_gate.sh` all clean.

### Note on post-write feature/stress measurements

The fixed-duration write phase now performs ~2× as many writes/fsyncs in the same
5 s window (post-benchmark block I/O rose to ~1.66 GB). The benchmark runs feature
queries and the stress probe immediately afterward on the same server/volume, so
those late numbers reflect heavy prior write volume and storage writeback pressure,
not the new read path:

- `create_path` / `merge_create` / `update_prop` one-shot timings rose to
  67/48/40 ms from 6–9 ms, while `set_prop` during the timed write phase measured
  1.4 ms p50 in the same process.
- The in-suite stress probe reported 350 ops/s (0 errors) after that write storm;
  a fresh-database 4-CPU control run of the same group-commit code measured
  **2,785 ops/s p99 3.15 ms** (and c=16 `create_edge` 7,069 ops/s in the same
  control). The higher write throughput also leaves ~2× more Event nodes for
  `delete_node` (1,965 rows vs 874) and more duplicate FOLLOWS edges for
  `shortest_path` (6.8 ms vs 0.6 ms).

These effects should be kept separate when comparing feature/stress sections
across runs; a future harness improvement could run features/stress on a fresh
replica for cleaner attribution.

## Artifacts

- Canonical: `bench/results/goraphdb.json`, `load-goraphdb.txt`, `resources-goraphdb*.txt`,
  `run-2026-12-20-groupcommit-straggler.log`
- Intermediate no-wait run log: `bench/results/run-2026-12-20-groupcommit-fix.log`
- Previous canonical archive: `bench/results/2026-12-20-before-group-commit-fix/`
- Earlier report: `docs/benchmarks/2026-12-20-further-optimizations-and-rerun.md`
