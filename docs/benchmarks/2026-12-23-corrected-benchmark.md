# Corrected three-engine benchmark — 2026-12-23

**This replaces the write numbers of all earlier reports.** The old harness
wrote the same 16 values to the same 16 nodes over and over. Neo4j is three to
four times faster when a `SET` changes nothing, so its `set_prop` and
`merge_upsert` results were too good. Keys, too, were always the same 16 hot
nodes. This run uses bound parameters, random keys out of 100,000 persons, and
a new value on every write.

Median of 3 rounds on fresh volumes, engines alternating. 4 CPUs / 4 GiB per
engine, 10 s warmup with all queries, then 1 s warmup and 2 s measurement per
query. GoraphDB runs with strict durability. The host was a developer laptop
with other containers running, so small differences mean nothing.

## Summary

- **Reads:** GoraphDB beats Neo4j on all 13 queries, in throughput (1.5–2.8x) and in p99.
- **Against AGE:** GoraphDB has higher throughput on 10 of 13. AGE is faster on `label_scan` and `filter_scan`, level on `where_name` (3% apart), and has the lower p99 on single-node lookups. AGE's multi-hop queries take 140–250 ms.
- **Writes:** Neo4j is faster on all four, by 2.1–4.5x in throughput. AGE is faster on `create_node`; GoraphDB is faster on `set_prop` and `create_edge`.
- **Mixed 80/20:** Neo4j wins clearly. GoraphDB is also unstable here: 12.9k reads/s in one round, 5.1–5.6k in the other two.

## Reads (p50 ms, 1 client / ops/s, 16 clients / p99 ms, 16 clients)

| Query | GoraphDB | Neo4j 5.26 | AGE 1.7 |
| --- | ---: | ---: | ---: |
| `point_name` | 0.082 / 42,442 / 0.98 | 0.189 / 27,665 / 1.49 | 0.126 / 37,788 / 0.86 |
| `point_id` | 0.081 / 42,619 / 1.04 | 0.189 / 27,623 / 1.42 | 0.124 / 38,799 / 0.83 |
| `where_name` | 0.080 / 43,199 / 0.96 | 0.182 / 28,020 / 1.33 | 0.089 / 44,444 / 0.75 |
| `one_hop` | 0.088 / 39,410 / 1.16 | 0.203 / 24,118 / 1.55 | 0.269 / 16,228 / 11.80 |
| `two_hop` | 0.112 / 30,955 / 1.65 | 0.285 / 17,510 / 1.74 | 139 / 12* / 1,303* |
| `three_hop` | 0.149 / 25,075 / 2.06 | 0.392 / 13,417 / 2.38 | 253 / 9* / 2,102* |
| `var_len_1_2` | 0.116 / 31,145 / 1.61 | 0.303 / 15,726 / 2.23 | 166 / 16* / 1,386* |
| `neighborhood` | 0.091 / 39,165 / 1.19 | 0.205 / 24,249 / 1.46 | 10.023 / 287 / 100.10 |
| `acted_in` | 0.084 / 41,148 / 1.08 | 0.191 / 25,447 / 1.57 | 0.189 / 19,754 / 2.00 |
| `optional_match` | 0.084 / 39,972 / 1.11 | 0.191 / 26,886 / 1.40 | 0.185 / 20,955 / 1.78 |
| `label_scan` | 0.087 / 36,323 / 1.16 | 0.245 / 19,959 / 1.68 | 0.111 / 41,798 / 0.77 |
| `filter_scan` | 0.097 / 32,653 / 1.45 | 0.253 / 19,989 / 1.66 | 0.130 / 38,217 / 0.88 |
| `order_limit` | 1.360 / 941 / 53.49 | 9.553 / 331 / 94.31 | 61.992 / 21 / 1208.36 |

\* Separate 6 s run (`age-reads-6s.json`). A fresh AGE connection needs 3–5 s
for its first multi-hop query when 16 start together, so a 2 s window measures
mostly that. Even the 6 s values include some of it.

## Writes (same columns)

| Query | GoraphDB | Neo4j 5.26 | AGE 1.7 |
| --- | ---: | ---: | ---: |
| `create_node` | 1.600 / 4,938 / 5.99 | 0.690 / 10,313 / 2.81 | 0.627 / 11,716 / 2.46 |
| `set_prop` | 1.278 / 3,026 / 7.84 | 0.683 / 9,771 / 3.00 | 3.288 / 1,573 / 47.07 |
| `merge_upsert` | 1.341 / 3,022 / 9.39 | 0.755 / 8,081 / 4.36 | unsupported |
| `create_edge` | 4.009 / 1,916 / 13.40 | 0.718 / 8,552 / 3.15 | 6.661 / 686 / 72.02 |

AGE failed a few concurrent `set_prop` calls with "Entity failed to be updated".

## Mixed workload, 16 clients (ops/s / p99 ms)

| Engine | Reads (80%) | Writes (20%) |
| --- | ---: | ---: |
| GoraphDB | 5,572 / 0.76 | 1,461 / 49.82 |
| Neo4j 5.26 | 16,637 / 0.91 | 4,159 / 4.16 |
| AGE 1.7 | 451 / 87.67 | 118 / 81.26 |

AGE's one-hop reads became slow after the write phase. We did not find out why,
so do not quote its mixed result as a fair comparison.

## Same node updated by 4 clients

| | GoraphDB | Neo4j | AGE |
| --- | ---: | ---: | ---: |
| ops/s | 410 | 1,185 | 785 |
| failed | 0 | 0 | 75% |

## Load and footprint

| | GoraphDB | Neo4j | AGE |
| --- | ---: | ---: | ---: |
| Load | 3.74 s / 4.18 s wall | 3.59 s import | 3.80 s / 3.86 s wall |
| Indexes | 216 ms (in load) | 556 ms | 680 ms (in load) |
| Disk | 284.7 MB | 596.2 MB | 324.0 MB |
| Memory, idle | 28.7 MiB | 2.34 GiB | 164 MiB |
| Memory, after the benchmark | 802 MiB | 2.56 GiB | 191 MiB |
| Feature queries | 13 / 13 | 13 / 13 | 11 / 13 |

The 28 MiB figure is idle only: with random keys the caches fill and GoraphDB
uses about 800 MiB.

## Reproduce

```bash
cd bench
ROUNDS=3 RESULTS=results/my-run WARMUP=1s DURATION=2s CONCURRENCY=16 ./run.sh all
```

Raw data: [`bench/results/2026-12-23-params/`](../../bench/results/2026-12-23-params/).
