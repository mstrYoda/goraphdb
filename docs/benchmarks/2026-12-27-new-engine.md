# The new Cypher engine: benchmark and profile, 2026-12-27

On December 27 one compiled engine replaced the separate implementations for
each kind of query (`b894891`). This report compares it with the version before
(`23e526b`), describes what profiling found, and repeats the three-engine
benchmark. Everything ran on one laptop with other containers running, on
battery.

## Summary

- **Against Neo4j and AGE:** nothing changed for the published reads. GoraphDB is
  faster than Neo4j on all 13 and faster than AGE on 10. With 16 writers it
  reaches 94–102% of Neo4j on nodes and properties and 41% on `create_edge`.
- **Regressions of the new engine:** the tests before its release did not show them.
  Grouping by a scanned node with `LIMIT` took 70 ms instead of 0.06, grouping one
  label was 3 times slower, and sorting by two keys lost a third of its throughput.
  Now they take 0.11 ms, 1.8 times as long with one client (level with 8), and less
  than half the old time.
- **Large results:** counting or grouping all relationships is 4 to 13 times faster
  than before, with a third of the memory at 1M nodes.

## Old engine against new engine

Native servers limited to 4 cores, over HTTP, 100k nodes and 550k edges. "First"
is the engine as committed, "now" includes the fixes below. Median latency with
one client, and queries per second with 8 clients.

| Query | Old | First | Now |
| --- | ---: | ---: | ---: |
| `WITH p, count(f) AS deg WHERE deg >= 5 RETURN p.name LIMIT 10` | 0.063 ms, 68,900/s | 70 ms, 22/s | 0.110 ms, 38,600/s |
| `WITH p.city AS c, count(*) AS n WHERE n > 5` | 5.3 ms, 187/s | 14.9 ms, 81/s | 9.7 ms, 199/s |
| `RETURN p.city, count(*) ORDER BY … LIMIT 10` | 5.2 ms, 190/s | 15.2 ms, 85/s | 9.7 ms, 193/s |
| `ORDER BY p.age DESC, p.name LIMIT 10` | 30 ms, 68/s | 33 ms, 48/s | 12 ms, 151/s |
| Three hops, `LIMIT 50` | 0.106 ms, 43,000/s | 0.110 ms, 41,600/s | 0.106 ms, 43,200/s |
| Count all relationships | 332 ms | 74 ms | 74 ms, 35/s |
| Top 10 by number of relationships | 460 ms | 88 ms | 77 ms, 26/s |
| One hop | 0.052 ms, 73,100/s | 0.054 ms, 76,000/s | 0.052 ms, 76,200/s |

The old engine finished no query with 8 clients in the window for the two whole-graph rows.
Peak resident memory of the server after this set: 1.8 GB old, 1.1 GB first,
0.6 GB now. Writes and mixed traffic were level.

### 1M nodes, 5.5M edges, one client

| Query | Old | Now |
| --- | ---: | ---: |
| Point / one hop / two hops | 0.083 / 0.090 / 0.126 ms | 0.082 / 0.081 / 0.127 ms |
| `with_agg` with `LIMIT 10` | 0.118 ms | 0.167 ms |
| Group one label | 53 ms | 93 ms |
| Sort by two keys, `LIMIT 10` | 293 ms | 114 ms |
| Count all relationships | 6.7 s | 0.77 s |
| Top 10 by number of relationships | 10.1 s | 0.92 s |
| Group all persons by degree | 11.2 s | 0.87 s |
| Peak memory (including the mapped file) | 3.2 GB | 1.1 GB |

Two to four runs for the slow queries, so read these as sizes, not as exact values.

## What the profiles showed

1. **A scan allocated a node and a map for every row.** 37% of the CPU was lock
   contention in the allocator. The next block now uses the same objects, unless
   something keeps the nodes (`cyUse.kept`).
2. **`ORDER BY … LIMIT` copied every row.** Rows are now computed in one spare row
   and copied only if they beat the last one that still counts.
3. **Grouping waited for the end of the scan.** If a grouping key is the node that
   the pattern scans, its groups are complete when the scan moves on, so `LIMIT`
   can end the query (`streamGroups`).
4. **Variable-length matches built lists of relationships that nobody read.**
5. **Every scanned node was searched from the root of the tree,** although IDs
   arrive in order. That was a fifth of the CPU of a grouping.

`TestShortcutsKeepResults` runs 38 queries with and without 1–3 on one and on
three shards. Breaking 1–4 on purpose makes it or `TestNeo4jAnswers` fail.

### Still slower than the old engine

Grouping one label with a single client (9.7 against 5.3 ms), and `with_agg`
(0.11 against 0.06 ms). The old engine had code for exactly these shapes. With 8
clients the grouping is level.

## Three engines

Same harness and settings as on
[2026-12-24](2026-12-24-page-log-benchmark.md): 4 CPUs and 4 GiB per engine,
strict durability, median of 3 rounds on fresh volumes.

### Reads (p50 ms, 1 client / ops/s, 16 clients / p99 ms, 16 clients)

| Query | GoraphDB | Neo4j 5.26 | AGE 1.7 |
| --- | ---: | ---: | ---: |
| `point_name` | 0.083 / 42,209 / 1.01 | 0.192 / 26,766 / 1.50 | 0.127 / 38,974 / 0.81 |
| `point_id` | 0.081 / 42,388 / 1.02 | 0.188 / 28,290 / 1.25 | 0.132 / 39,053 / 0.85 |
| `where_name` | 0.081 / 41,948 / 1.02 | 0.186 / 27,902 / 1.30 | 0.089 / 46,429 / 0.69 |
| `one_hop` | 0.093 / 39,077 / 1.19 | 0.203 / 24,118 / 1.65 | 0.267 / 17,086 / 11.05 |
| `two_hop` | 0.115 / 31,260 / 1.62 | 0.284 / 17,590 / 1.76 | 138.154 / 12* / 1,303.40* |
| `three_hop` | 0.146 / 24,887 / 2.14 | 0.392 / 13,246 / 2.36 | 251.454 / 9* / 2,101.97* |
| `var_len_1_2` | 0.121 / 29,889 / 1.79 | 0.310 / 16,234 / 1.81 | 162.120 / 16* / 1,385.59* |
| `neighborhood` | 0.094 / 37,653 / 1.22 | 0.207 / 24,570 / 1.50 | 10.038 / 288 / 99.52 |
| `acted_in` | 0.087 / 40,462 / 1.11 | 0.192 / 26,477 / 1.46 | 0.189 / 20,225 / 1.98 |
| `optional_match` | 0.086 / 39,956 / 1.09 | 0.190 / 26,555 / 1.37 | 0.187 / 21,499 / 2.03 |
| `label_scan` | 0.089 / 35,716 / 1.18 | 0.246 / 19,628 / 1.75 | 0.110 / 40,729 / 0.80 |
| `filter_scan` | 0.098 / 33,738 / 1.36 | 0.248 / 20,075 / 1.64 | 0.135 / 38,313 / 0.82 |
| `order_limit` | 1.278 / 1,014 / 49.77 | 9.775 / 321 / 96.58 | 61.923 / 21 / 1,217.05 |

### Writes (p50 ms, 1 client / ops/s, 16 clients / p99 ms, 16 clients)

| Query | GoraphDB | Neo4j 5.26 | AGE 1.7 |
| --- | ---: | ---: | ---: |
| `create_node` | 0.687 / 9,790 / 2.83 | 0.838 / 9,628 / 4.34 | 0.530 / 13,658 / 2.29 |
| `set_prop` | 0.611 / 8,982 / 4.39 | 0.764 / 9,500 / 3.67 | 3.047 / 1,624 / 44.95 |
| `merge_upsert` | 0.623 / 9,252 / 4.99 | 0.848 / 9,824 / 3.56 | unsupported |
| `create_edge` | 0.713 / 3,271 / 12.33 | 0.780 / 7,991 / 2.89 | 6.441 / 678 / 70.77 |

\* From the separate 6 s run of 2026-12-23, because a 2 s window mostly measures
AGE's connection warmup on these queries.

### Per round

Writes per second with 16 clients. The disk of this laptop stalls at times, for
every engine; round 3 was the worst.

| | GoraphDB rounds 1 / 2 / 3 | Neo4j rounds 1 / 2 / 3 |
| --- | ---: | ---: |
| `create_node` | 9,790 / 10,072 / 3,160 | 9,628 / 10,178 / 9,258 |
| `set_prop` | 8,982 / 9,211 / 4,918 | 8,841 / 9,500 / 9,792 |
| `merge_upsert` | 7,242 / 9,252 / 9,630 | 2,913 / 9,824 / 10,261 |
| `create_edge` | 3,271 / 6,284 / 2,626 | 10,169 / 7,991 / 3,437 |
| Mixed 80/20, reads | 13,794 / 20,660 / 7,841 | 17,226 / 17,459 / 10,826 |
| Mixed 80/20, writes | 3,405 / 5,133 / 1,962 | 4,278 / 4,334 / 2,744 |

**Mixed traffic:** the median is lower than on December 24 (20,028 reads/s), and
Neo4j is ahead in this run. To see whether the engine is the reason, both versions
ran the mixed phase five times each in alternating containers: 20,079 reads/s
with the old engine and 20,518 with the new one. So the difference comes from the
disk.

As before, AGE's reads are slow after its write phase for a reason we did not
find. Do not quote its mixed result as a fair comparison.

### Load and footprint

| | GoraphDB | Neo4j | AGE |
| --- | ---: | ---: | ---: |
| Load | 1.47 s / 1.89 s wall | 3.33 s import | 3.79 s / 3.84 s wall |
| Disk | 234.5 MB | 596.2 MB | 324.0 MB |
| Memory, idle | 18.5 MiB | 2.34 GiB | 164 MiB |
| Memory, after the benchmark | 389 MiB | 2.55 GiB | 191 MiB |
| Feature queries | 13 / 13 | 13 / 13 | 11 / 13 |

Loading is faster and the file smaller than on December 24 because the loader now
writes larger batches.

## Reproduce

```bash
cd bench
ROUNDS=3 RESULTS=results/my-run WARMUP=1s DURATION=2s CONCURRENCY=16 ./run.sh all
```

Raw data: [`bench/results/2026-12-27-new-engine/`](../../bench/results/2026-12-27-new-engine/).
The scripts of the old-against-new comparison are not in the repository.
