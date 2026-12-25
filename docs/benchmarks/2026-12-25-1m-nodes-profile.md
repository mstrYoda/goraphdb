# 1M-node test with profiling — 2026-12-25

GoraphDB only, run directly on a 12-core, 24 GB MacBook on battery (no
container, no memory limit), with strict durability. One round, 1.5 s (reads)
or 2.5 s (writes) per query. The numbers show where time goes; they are not
comparable with the three-engine benchmarks and not for publishing.

Data: 1M Person, 100k Movie, 5M FOLLOWS, 500k ACTED_IN; a 2.6 GB file.

    cd bench && go run ./cmd/dataset-gen -scale 10 -out DATA
    go run ./loaders/goraphdb -dataset DATA -data DB -cpuprofile load.cpu
    graphdb-ui -db DB -pprof-addr 127.0.0.1:6060
    bench -backend goraphdb -keys 1000000 -only reads

## Fixed since

Findings 1 to 3 below are fixed. Same graph, old and new version on identical
files; "from disk" means copied without staying in the page cache.

| | Before | After |
|---|---|---|
| Start after a clean stop, from disk | 5.2 s | 0.12 s |
| Start after a crash, from disk | 7.1 s | 0.87 s |
| The same start with the original, less compact file | 19.5 s | 0.57 s (compact file) |
| Load everything, loader's default batches | 96 s | 18 s |
| File size | 2.64 GB | 1.94 GB |
| Heap after the same load | 264 MB | 148 MB |

- A clean stop stores the list of free pages and exact counters, with a mark
  that any later write makes invalid. After a crash everything is counted again.
- The edge filter is filled in the background; until then it answers "maybe".
- `StreamEdges` and the loader use batches of 100,000 edges (peak memory of the
  loader: 1.6 GB). Pages that batches append to are filled to 95%, not 50%.
- The cache estimate follows the real size of Go maps and values (within 5%).
  The cache therefore holds fewer nodes in the same budget: its hit rate in
  this test fell from 47% to 28%, without a measurable effect on speed.

Three alternating runs each: medians of the write and mixed tests are 0.89 to
1.10 of the old version, which is the noise of this laptop. Reads are level.

## Results (before the fixes)

| Read | p50, 1 client | 16 clients |
|---|---|---|
| Person by name | 0.049 ms | 57,054/s |
| One hop | 0.061 ms | 46,939/s |
| Two hops | 0.101 ms | 35,913/s |
| Three hops | 0.149 ms | 13,209/s |
| `ORDER BY ... LIMIT 10` over all persons | 18.4 ms | 89/s |

| Write | p50, 1 client | 16 clients | p99, 16 clients |
|---|---|---|---|
| Create node | 5.0 ms | 1,659/s | 16.9 ms |
| `SET` | 4.0 ms | 1,601/s | 17.0 ms |
| `MERGE` | 4.2 ms | 1,525/s | 16.4 ms |
| Create edge | 4.1 ms | 1,225/s | 20.8 ms |

Mixed 80/20: 5,657 reads/s, 1,428 writes/s (p99 81 ms), no errors.

| Operation | Time |
|---|---|
| Load, batches of 5,000 edges | 96 s |
| Load, batches of 50,000 edges | 30 s |
| Start, file not in memory | 14–21 s (5 starts) |
| Start, file in memory | 0.85–0.97 s, also after `kill -9` |
| Backup | 6.6 s, 350 MB |
| Verify the backup | 4.5 s |

## Findings

1. **A start reads the data three times.** `freepages` walks every page to find
   the free ones (`NoFreelistSync`), `loadCounters` walks all nodes and edges to
   count them, and `initBloomFilter` reads all outgoing edges. It took 2 s of
   CPU; the rest is waiting for single-page reads. It grows with the file.
2. **Loading edges rewrites the same pages.** Incoming edges are random, so
   every batch touches most of the `adj_in` pages it can. With 10x larger
   batches, the 5M edges took 25 s instead of 90 s. The page check
   (`FastCheck`, 25% of the CPU) is the first touch of a page, so probably
   page faults.
3. **The node cache uses more than its budget:** 219 MB of heap for 128 MB.
   `estimateNodeBytes` counts too little for maps and values.
4. **Writes wait for the disk.** In a 2 s trace, the commit loop spent 1.7 s in
   the synchronous write of the log; the server used about 0.4 cores. Ten
   checkpoints took 0.64 s each, and mixed writes had a p99 of 81 ms.
5. **Reads are limited by HTTP and garbage, not by the graph.** 45% of the CPU
   is network system calls and 21% garbage collection. Copying the cached query
   plan is 9% of all allocated bytes, variable-length matches 13%.
