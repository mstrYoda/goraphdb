# Three-engine benchmark with the page log — 2026-12-24

Same harness and settings as the
[corrected benchmark of 2026-12-23](2026-12-23-corrected-benchmark.md): bound
parameters, random keys, a new value on every write, median of 3 rounds on fresh
volumes, 4 CPUs / 4 GiB per engine, GoraphDB with strict durability. What
changed is GoraphDB: commits sync once instead of twice (`internal/bbolt`), and
memory use is limited.

The host is a developer laptop with other containers running. Its disk stalled
during several write runs, for GoraphDB and for Neo4j, so compare the rounds
before quoting a write number.

## Summary

- **Writes:** latency with one client is now about level with Neo4j (0.65–0.74 ms p50; it was 1.3–4.0 ms). With 16 clients GoraphDB reaches 86–91% of Neo4j on `create_node` and `set_prop` and 41% on `create_edge`. Its `merge_upsert` median is higher, but only because two of Neo4j's three rounds hit disk stalls; in the undisturbed round they are level.
- **Mixed 80/20:** 20,028 reads/s and 5,018 writes/s, against Neo4j's 16,806 and 4,249. Both engines had one slow round.
- **Reads:** unchanged. Faster than Neo4j on all 13 queries, faster than AGE on 10.
- **Memory after the benchmark:** 426 MiB (it was 802 MiB).

## Reads (p50 ms, 1 client / ops/s, 16 clients / p99 ms, 16 clients)

| Query | GoraphDB | Neo4j 5.26 | AGE 1.7 |
| --- | ---: | ---: | ---: |
| `point_name` | 0.081 / 42,122 / 1.00 | 0.191 / 26,605 / 1.42 | 0.126 / 38,318 / 0.83 |
| `point_id` | 0.081 / 42,551 / 1.00 | 0.189 / 27,707 / 1.36 | 0.124 / 39,153 / 0.83 |
| `where_name` | 0.081 / 42,828 / 0.98 | 0.187 / 27,328 / 1.49 | 0.087 / 46,302 / 0.73 |
| `one_hop` | 0.091 / 39,327 / 1.15 | 0.203 / 25,146 / 1.47 | 0.266 / 16,499 / 12.12 |
| `two_hop` | 0.111 / 31,677 / 1.59 | 0.289 / 17,201 / 1.86 | 136.853 / 12* / 1,303.40* |
| `three_hop` | 0.147 / 25,275 / 2.00 | 0.392 / 13,296 / 2.38 | 251.659 / 9* / 2,101.97* |
| `var_len_1_2` | 0.116 / 30,380 / 1.64 | 0.303 / 16,473 / 1.78 | 162.440 / 16* / 1,385.59* |
| `neighborhood` | 0.089 / 38,359 / 1.21 | 0.209 / 23,521 / 1.68 | 10.055 / 283 / 100.32 |
| `acted_in` | 0.083 / 40,880 / 1.06 | 0.191 / 26,726 / 1.32 | 0.189 / 19,520 / 2.54 |
| `optional_match` | 0.084 / 40,666 / 1.09 | 0.192 / 26,520 / 1.36 | 0.186 / 21,428 / 1.60 |
| `label_scan` | 0.087 / 36,093 / 1.16 | 0.243 / 20,409 / 1.65 | 0.112 / 41,781 / 0.75 |
| `filter_scan` | 0.097 / 34,200 / 1.32 | 0.252 / 19,493 / 1.75 | 0.129 / 39,207 / 0.79 |
| `order_limit` | 1.317 / 939 / 51.51 | 8.787 / 359 / 94.98 | 61.685 / 20 / 1,398.54 |

\* From the separate 6 s run of 2026-12-23: in a 2 s window AGE mostly measures
its connection warmup on these queries.

## Writes (same columns)

| Query | GoraphDB | Neo4j 5.26 | AGE 1.7 |
| --- | ---: | ---: | ---: |
| `create_node` | 0.743 / 8,763 / 3.81 | 0.739 / 10,204 / 2.83 | 0.625 / 12,789 / 2.26 |
| `set_prop` | 0.668 / 8,807 / 4.58 | 0.716 / 9,728 / 4.05 | 3.302 / 1,606 / 46.20 |
| `merge_upsert` | 0.648 / 9,027 / 3.74 | 0.771 / 3,105 / 17.62 | unsupported |
| `create_edge` | 0.731 / 3,608 / 20.60 | 2.098 / 8,822 / 3.91 | 6.863 / 678 / 75.14 |

Per round, ops/s with 16 clients:

| Query | GoraphDB before (median) | GoraphDB rounds 1 / 2 / 3 | Neo4j rounds 1 / 2 / 3 |
| --- | ---: | ---: | ---: |
| `create_node` | 4,938 | 3,107 / 8,763 / 9,807 | 9,772 / 10,432 / 10,204 |
| `set_prop` | 3,026 | 2,825 / 8,807 / 9,002 | 9,728 / 9,921 / 9,680 |
| `merge_upsert` | 3,022 | 3,044 / 9,027 / 9,237 | 2,686 / 3,105 / 9,287 |
| `create_edge` | 1,916 | 3,608 / 4,471 / 2,461 | 9,121 / 2,997 / 8,822 |

## Write stalls

A traced run separated two causes of slow commits:

- **Background sync of the database file.** It takes 30–100 ms and runs every 64 MiB of log, up to a few times per second at full write load. A commit that syncs the log at the same moment waits 15–80 ms.
- **The disk of this host.** The longest waits (110–220 ms) came with no background sync running. The build without the page log slows down in the same way.

## Mixed workload, 16 clients (ops/s / p99 ms)

| Engine | Reads (80%) | Writes (20%) | Reads per round |
| --- | ---: | ---: | ---: |
| GoraphDB | 20,028 / 0.85 | 5,018 / 4.13 | 9,488 / 20,028 / 21,070 |
| Neo4j 5.26 | 16,806 / 0.96 | 4,249 / 4.19 | 17,505 / 10,139 / 16,806 |
| AGE 1.7 | 412 / 90.81 | 100 / 88.76 | 412 / 388 / 417 |

As on 2026-12-23, AGE's reads became slow after its write phase for a reason we
did not find. Do not quote its mixed result as a fair comparison.

## Same node updated by 4 clients

| | GoraphDB | Neo4j | AGE |
| --- | ---: | ---: | ---: |
| ops/s | 2,991 | 1,149 | 752 |
| failed | 0 | 0 | 75% |

## Load and footprint

| | GoraphDB | Neo4j | AGE |
| --- | ---: | ---: | ---: |
| Load | 3.23 s / 3.68 s wall | 3.58 s import | 3.80 s / 3.89 s wall |
| Disk | 285.0 MB | 596.2 MB | 324.0 MB |
| Memory, idle | 23.7 MiB | 2.34 GiB | 164 MiB |
| Memory, after the benchmark | 426 MiB | 2.56 GiB | 191 MiB |
| Feature queries | 13 / 13 | 13 / 13 | 11 / 13 |

While the server runs, the page log takes up to 128 MB of disk on top (more only
if the disk cannot keep up). It is deleted on a clean shutdown.

## Reproduce

```bash
cd bench
ROUNDS=3 RESULTS=results/my-run WARMUP=1s DURATION=2s CONCURRENCY=16 ./run.sh all
```

Raw data: [`bench/results/2026-12-24-page-log/`](../../bench/results/2026-12-24-page-log/).
