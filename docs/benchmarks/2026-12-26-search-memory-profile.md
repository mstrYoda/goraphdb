# Memory profile of the search features, and what garbage collection costs — 2026-12-26

GoraphDB only, on a 12-core, 24 GB MacBook (macOS, no container). One round of
2 to 4 s per workload. The load generator ran on the same machine. Use the
numbers to find waste; they are not for publishing.

Data for the searches: 100,000 `Doc` nodes and 30,000 `Memory` nodes in 21
scopes, texts of 20 to 30 words, vectors with 384 dimensions, 474 MB. Data for
the normal reads: 1M persons and 5M relationships, 1.8 GB.

## Why there are so many collections

Go starts a collection when the heap has grown by a set amount, here to 9 times
the live data and by at most 256 MB. So

    collections per second = memory allocated per second / allowed growth
    cost of one collection = follows the live data, here mostly the node cache

| | Allocated per request | Collections/s | Live data | CPU for marking |
|---|---|---|---|---|
| Point read, 16 clients | 8 KB | 3 | up to 400 MB | 8% |
| Two hops, 16 clients | 49 KB | 8 | up to 440 MB | 17% |
| Text search in 1,000 memories, 8 clients | 1,790 KB | 67 | under 30 MB | 2% |
| Text search in 100,000 nodes, 8 clients | 167,000 KB | 7 | 1,200 MB and more | 13% |

Searches allocate a lot, so they collect often, but each collection is cheap.
Normal reads collect rarely, but each one walks the node cache.

**Collections are not what limits speed.** With them practically off:

| | Now | Off |
|---|---|---|
| Point reads | 85,214/s | 85,743/s |
| Two hops | 39,368/s | 32,882/s |
| Text search, 1,000 memories | 4,006/s | 4,113/s |
| Hybrid search, 1,000 memories | 2,711/s | 2,899/s |
| Text search, 100,000 nodes | 29/s | 20/s |

New memory from the system costs about as much as collecting the old. Only the
filtered vector scan got faster (137 to 251/s), and that one is fixed below. A
third of the collections, or fewer helper threads, did not help either. The
`-gc-percent` and `-gc-headroom-mb` defaults therefore stay as they are.

## What was wasted, and fixed

1. **Every candidate was read in full** and got a result row, before ten were
   kept. Now only the properties a search uses are read, and rows are sorted
   before they are built.
2. **A search over a label kept all its nodes** until the last was scored. Now a
   text is dropped once its words are counted, and only the winners are loaded.
   Matching, scoring and loading share one transaction, so a result always shows
   the text that was scored.
3. **`vector.similarity` opened a transaction for every row**, and clients waited
   for each other. Now all rows of a projection are scored together.
4. **The filter of a vector search read whole nodes.** Now it reads the
   properties it compares, into the same memory each time.

| 8 clients | Before | After | Memory per search |
|---|---|---|---|
| Text, 1,000 memories | 3,908/s | 5,827/s | 1.8 to 1.1 MB |
| Hybrid, 1,000 memories | 2,795/s | 3,967/s | 2.2 to 1.4 MB |
| Vector, 1,000 memories | 897/s | 5,514/s | 2.1 to 1.3 MB |
| MCP `recall`, 1,000 memories | 3,565/s | 4,187/s | 2.0 to 1.5 MB |
| MCP `recall`, 10,000 memories | 352/s | 426/s | 20 to 15 MB |
| Text, 100,000 nodes | 30/s | 97/s | 167 to 39 MB |
| Hybrid, 100,000 nodes | 15/s | 72/s | 199 to 42 MB |
| Vector with a filter, 100,000 nodes | 147/s | 379/s | 29 to 1.1 MB |

Highest memory of the process during these tests: 2.7 GB before, 0.9 GB after
(of which up to 0.5 GB is the database file). Alone, a text search over 100,000
nodes takes 13 ms instead of 102 ms, a hybrid one 26 instead of 205 ms. Normal
reads are unchanged.

Old and new version gave the same answers to 56 different queries on this data
(and the same error to 7 more).

## Long run

30 minutes of steady mixed load: all searches, `recall`, `remember` and `SET`,
about 315 requests/s, 567,264 in total, no errors. The live heap after a
collection was 14 MB at minute 5 and 13 MB at minute 30, with 23 to 28
goroutines. The binary was built just before the Go function `HybridSearch`
moved to the same code. A leak that needs days to show is not ruled out.

## Left as it is

- Every matched row is a Go map of about 340 bytes, whatever is in it. That is
  most of what searches over a traversal and variable-length matches still
  allocate. Changing it means changing the result type of the public API.
- `recall` still reads every memory of its scope: 19 ms for 10,000 with 8
  clients. An optional text index would change that.
- `WHERE vector.similarity...(...) > x` directly after `MATCH` still opens a
  transaction for each row; after a `WITH` it does not.
