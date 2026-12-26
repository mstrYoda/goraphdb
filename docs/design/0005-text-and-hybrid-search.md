# 0005: Text and hybrid search

Status: implemented

## Goal

An AI agent finds the right memories in one query, by exact words (names, error
codes, product numbers) and by meaning (embeddings), within one part of the
graph.

## Usage

```cypher
// words and meaning together
MATCH (u:User {id: $user})-[:HAS]->(m:Memory)
RETURN m.text, search.hybrid(m.text, $words, m.embedding, $vector) AS score
ORDER BY score DESC LIMIT 10

// words only
MATCH (m:Memory)
RETURN m.text, search.text(m.text, $words) AS score
ORDER BY score DESC LIMIT 10
```

Go: `HybridSearch`, with the same choice as `VectorSearch`: a label, or given
node IDs. The HTTP API and the SDK need no change.

## Approaches

Measured with a throwaway program: 100,000 texts of 30 words, vocabulary of
30,000 words, one laptop, one round.

| | A: read the texts | B: own index | C: search library |
|---|---|---|---|
| 1,000 memories of one user | 2.1 ms | 0.5 ms | not measured |
| 100,000 texts | 199 ms on one core | 0.03 to 5 ms | not measured |
| Pages written per small commit | 5 (as today) | 54 | not measured |
| One durable commit, p50 | 8 ms | 12 ms | not measured |
| Extra disk space | none | 256 MB | not measured |
| Also needs | nothing | index upkeep, a new replicated operation | a dependency, a second storage to back up and replicate |

The times cover splitting the texts into words (A) or reading the index (B), not
fetching the nodes.

**Proposal: A now, B later as an option.** It is the same order as for vectors:
the main case is one user's memories, where 2 ms is enough, and writes stay as
fast as they are. B is worth its cost for whole graphs above roughly 100,000
texts. It can be added as a declared index without changing queries or results.

## Decisions

- **Word score: BM25**, the usual formula. Rare words count more and long texts
  count less. How rare a word is gets counted among the nodes that the query
  matched, not in the whole database. So one user's results do not depend on
  other users' data.
- **Combination: reciprocal rank fusion**, `1/(60 + rank)` from each side, added
  up. Word scores and similarities have different scales, and this uses only the
  order. It needs no tuning. Optional weights can come later.
- **The score depends on all matched rows.** The functions are therefore allowed
  in `RETURN` and `ORDER BY` and give an error elsewhere, such as in `WHERE`.
- **Words:** split at everything that is not a letter or digit, lower case,
  accents removed, and Turkish `ı` and `İ` treated as `i`. No stemming: "run"
  does not find "running"; the embedding covers that.
- **Missing data:** a node with only a text or only a vector is ranked by what it
  has. A node with neither a matching word nor a vector scores null, which sorts
  last.
- **No new dependency, storage format or replicated operation.** Nodes of
  different versions can run together; older ones answer with a parse error.

## Measured

Through Cypher, top 10, texts of 30 words, 384 dimensions, data in memory, one
query at a time on a laptop (`go test -bench HybridSearch -run XXX .`):

| | `search.text` | `search.hybrid` |
|---|---|---|
| 1,000 memories of one user | 1.0 ms | 1.2 ms |
| 100,000 nodes of a label | 16 ms | 29 ms |

The first version took 1.6 and 1.8 ms, and 114 and 214 ms. It kept every node
until all were scored; see `docs/benchmarks/2026-12-26-search-memory-profile.md`.

## Not included

- Phrases, wildcards, typing errors and highlighting
- Stemming and lists of ignored words per language
- Languages written without spaces between words, such as Chinese
- Text on relationships

## Tests

- Results equal a simple reference implementation, in standalone, sharded and
  Raft mode, with random data, missing texts and missing vectors
- A small set of realistic memories where words alone and vectors alone each miss
  the right answer, and the combination finds it
- Speed at 1,000 and 100,000 texts, and no change in the other read tests
