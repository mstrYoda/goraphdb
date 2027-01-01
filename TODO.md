# Open work

What GoraphDB does not do yet. Finished items are removed from this list; the
[README](README.md) describes what exists. No order or dates are promised.

## Cypher
- Date and time values
- `CALL` (procedures and subqueries), `LOAD CSV`, point values
- A planner that uses statistics, such as how many nodes an index entry matches
- Answers from an index alone, without reading the nodes
- Suggestions for missing indexes, from the slow-query statistics

## Memory and search
- Memories that expire, or replace older ones
- Text index, for searches over very many texts ([design 0007](docs/design/0007-text-index.md))
- Approximate vector index, for whole graphs ([plan](vector-search-plan.md))

## Clients and integration
- Python client
- A stream of changes for other programs

## Storage and safety
- Sync every commit by default in the Go library, as the server does
- Recovery to a point between two backups
- `VerifyIntegrity` that also compares relationship lists and indexes with the data
- Relationships of a node stored together, so that creating them changes fewer pages
- Shorter waits for writers while the database file is synced

## Clusters and operation
- One graph spread over several machines
- Kubernetes operator: the current Raft mode, tokens and certificates
- Limits per client, in addition to the limit on all reads
- A log of every query and who sent it

## Graph algorithms
- PageRank, community detection, centrality, triangle counting

## Tests
- Go fuzzing of the Cypher parser and the storage encoding
- LDBC Social Network Benchmark
