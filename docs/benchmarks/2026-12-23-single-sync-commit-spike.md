# Single-sync commit spike — 2026-12-23

**Question:** can a strict (durable) commit cost one disk sync instead of two,
and is that worth building?

**Answer:** yes, but only with a log of page images. The operation log proposed
in the first roadmap is not crash-safe. Building it needs a decision on how to
hook into bbolt (below). The spike code is throwaway and is not in the repo.

## Why two syncs, and why an operation log is not enough

bbolt writes the changed pages, syncs, writes the meta page that points to
them, and syncs again. The first sync guarantees that the meta page never
refers to pages that are not on disk.

With `NoSync` that guarantee is gone: after a power cut any subset of the
writes may have reached the disk. The file is then not just old, it can be
broken, and replaying logical operations onto a broken B+tree does not fix it.

A page log avoids this. For each commit it appends all page images plus the
meta page as one checksummed record, syncs the log once, and then writes the
database file without syncing. Recovery rewrites the logged pages, which
restores the exact file. Every so often the file is synced and the log starts
over (a checkpoint).

## Power-loss simulation

100 commits (puts and deletes). Each trial builds a file from the last synced
state plus a random half of the later page writes, then opens and fully checks it.

| | Corrupt or missing commits |
| --- | ---: |
| `NoSync` without a page log | 40 of 40 |
| Page log, after recovery | 0 of 150 (all at the last commit) |

Not covered: a torn last log record, a power cut during a checkpoint or during
recovery, a full disk, and file growth. The real implementation must test them.

## Speed

Benchmark container (4 CPUs, 4 GiB), benchmark dataset, random keys, a new
value per write. Median of 3 alternating rounds, 1.5 s per measurement.

| Write | p50 now | p50 page log | 16 clients now | 16 clients page log |
| --- | ---: | ---: | ---: | ---: |
| `create_node` | 3.94 ms | 0.63 ms | 5,344/s | 6,540/s |
| `set_prop` | 1.22 ms | 0.62 ms | 3,986/s | 9,532/s |
| `merge_upsert` | 1.20 ms | 0.58 ms | 4,042/s | 7,586/s |
| `create_edge` | 3.58 ms | 0.67 ms | 1,797/s | 2,555/s |

The gate (≥ 25% lower p50 or ≥ 30% more throughput) is met. Rounds varied a
lot, `create_node` and `create_edge` most, so treat those two rows as a direction only.

**Problem found:** the spike checkpoints inside a commit, which stalls writers
for 30 ms and more and shows in p99 (`create_node` 5.9 → 32.6 ms). The real
version must checkpoint in the background.

## Decision: the bbolt hook

> Decided on 2026-12-23: fork. It is in `internal/bbolt`, and its README
> describes what was built. The rest of this memo is the original proposal.

bbolt has no public hook for page writes.

| Option | Trade-off |
| --- | --- |
| **Small bbolt fork (recommended)** | One exported hook, about 20 lines. Clean and checked by the compiler; we must merge upstream releases. |
| Reflection + `unsafe` on bbolt's private field (what the spike does) | No fork, but a bbolt update can break durability code. |
| Ask upstream for a hook | Best in the long run; the timing is not ours. Can follow the fork. |

## Also to design

Compaction and snapshot restore replace the file, so they must reset the log.
Opening the file with an older GoraphDB after a crash would skip recovery, so
the file needs a marker. Raft mode syncs its own log as well and could use the
same mechanism for its state file.
