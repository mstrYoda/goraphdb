# Vector Search Plan for GoraphDB

Goal: let an application (typically an AI agent's memory) ask "what is most
similar to this, **within this part of the graph**" in one query, on one small
server.

## Decisions

- **Exact search first, approximate index later.** Agent-memory queries are
  usually limited to one user, project or topic. Comparing every vector of such
  a subset is fast, always finds the true best matches, accepts any filter and
  needs no index to build, tune or rebuild after a restart.
- **Vectors are stored apart from properties**, in their own bucket. Reading or
  updating a node does not touch its embedding, and `RETURN n` does not send
  thousands of numbers.
- **Cypher is the interface.** No new endpoint: vectors travel through the
  existing query API, so parameters, follower forwarding, read consistency and
  the SDK work unchanged. Go programs also get a direct API.
- **Function names and scores follow Neo4j** (`vector.similarity.cosine`,
  `vector.similarity.euclidean`, both 0 to 1).
- **The client computes embeddings.** The server never calls an AI provider.
- **No new dependencies.**

## Step 1: storage and exact search

Usage:

```cypher
// store
CREATE (m:Memory {text: $text, embedding: vector($v)})
MATCH (m:Memory {id: $id}) SET m.embedding = vector($v)
MERGE (m:Memory {id: $id}) ON CREATE SET m.embedding = vector($v)

// search one user's memories
MATCH (u:User {id: $user})-[:HAS]->(m:Memory)
RETURN m.text, vector.similarity.cosine(m.embedding, $q) AS score
ORDER BY score DESC LIMIT 10

// search a whole label (parallel scan)
MATCH (m:Memory)
RETURN m.text, vector.similarity.cosine(m.embedding, $q) AS score
ORDER BY score DESC LIMIT 10

// read back, remove
MATCH (m:Memory {id: $id}) RETURN vector(m.embedding)
MATCH (m:Memory {id: $id}) REMOVE m.embedding
```

Go: `SetVector`, `SetVectors`, `GetVector`, `DeleteVector`, `VectorSearch`
(by label, or among given node IDs) and `Tx.SetVector`.

Storage: bucket `vectors`, key `property \0 nodeID`, value an 8-byte header
(format version, vector length) followed by little-endian float32 values. All
vectors of a property are contiguous, so a search is a sequential scan split
across cores. The version byte leaves room for the compressed format of step 2.

Rules:

- 1 to 4096 finite numbers, not all zero. All vectors of a property have the
  same number of dimensions; a write with another number fails. To change the
  embedding model, use a new property name or remove the old vectors first.
- Deleting a node deletes its vectors.
- A node without a vector scores null, which sorts last with `DESC`.
- Replication: one new log operation, `OpSetVector`. Followers that run an older
  version do not know it, so **upgrade every node before storing vectors**.

Status: **done** (2026-12-24).

- [x] Storage, log operation, Raft state machine, WAL applier, transactions
- [x] Node deletion, `REMOVE`, migration to Raft, snapshots, compaction, restart
- [x] Cypher: write, read back, similarity functions, whole-label fast path with
      `WHERE` (the filter only runs for nodes whose score would make the result)
- [x] Go API
- [x] Tests against a naive reference in standalone, sharded and Raft mode;
      three-node cluster with the leader killed
- [x] Measured speed

One query at a time through Cypher, top 10, Apple M4 Pro, up to 8 cores, data in
memory (`go test -bench VectorSearch -run XXX .`):

| Search | 10k x 384 | 100k x 384 | 100k x 1536 |
|---|---|---|---|
| Whole label | 0.3 ms | 2.3 ms | 5.9 ms |
| Whole label, `WHERE` keeps all | 0.4 ms | 2.5 ms | 6.0 ms |
| Whole label, `WHERE` keeps few (100 nodes per 10k) | 0.7 ms | 4.2 ms | 7.7 ms |
| 1,000 nodes found by a traversal | 0.7 ms | 0.7 ms | 0.9 ms |

With 8 clients: 5,500 searches/s over 1,000 nodes found by a traversal (384
dimensions). Not measured: more than 100k vectors, vectors that do not
fit in memory.

## Step 2: approximate index (HNSW)

Only for searching a whole graph above roughly 100k vectors, where the exact
scan gets slow.

- [ ] Benchmark first: latency and recall against the exact scan at 100k and 1M
- [ ] One byte per dimension in the index, final ranking with the exact vectors.
      1M x 1536 dimensions: about 6 GB as float32, 1.5 GB compressed, plus links
- [ ] Decide: index in memory (rebuilt at startup) or stored in the database file
- [ ] Deletes and updates must not lower recall over time
- [ ] Filters: fall back to the exact scan when few nodes pass
- [ ] Declared in Cypher (`CREATE VECTOR INDEX`), used automatically

## Step 3: text plus vector search

Design: [docs/design/0005-text-and-hybrid-search.md](docs/design/0005-text-and-hybrid-search.md).
Status: **done** (2026-12-25), before step 2.

- [x] BM25 ranking of texts, without an index
- [ ] Text index as an option, for whole graphs above roughly 100k texts
- [x] Combine both rankings in one query

## Not planned

- Calling embedding providers from the server
- Vectors on relationships
