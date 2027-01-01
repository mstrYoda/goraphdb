# GoraphDB

**A graph database that gives AI agents a long-term memory.** One Go program stores
what your agent learns as a graph, finds it again by words, meaning and connections,
and runs on your laptop or as a replicated cluster.

<!-- github-only -->
[Website](https://goraphdb.com) · [Docs](https://goraphdb.com/docs) · [How it works](https://goraphdb.com/blog/introducing-goraphdb) · [Benchmarks](#benchmarks) · [Apache 2.0](LICENSE)
<!-- /github-only -->

![Two Claude Code sessions: the first stores a decision, the second finds it and avoids a mistake](assets/agent-memory.gif)

*Two real Claude Code sessions, with the answers shortened. The second one starts with
an empty context.*

## Why GoraphDB

| Highlight | What you get |
|---|---|
| **[Memory for AI agents](#ai-agents-mcp)** | A built-in MCP server with `remember`, `recall` and `forget`. Works with Claude Code and other MCP applications, without an API key |
| **[Vector](#vector-search) and [hybrid search](#text-and-hybrid-search)** | Rank by meaning, by words (BM25), or both, in the same query that follows relationships. Results are exact |
| **[Fast graph queries](#benchmarks)** | Three hops in 0.15 ms. 1.5 to 2.9 times Neo4j's throughput on all 13 read queries of our benchmark |
| **[Cypher](#cypher-query-language)** | The query language of Neo4j, compared with it on 1,580 statements |
| **[One small program](#quick-start)** | A Go library or a server. No JVM, no PostgreSQL, 18 MiB of memory when idle |
| **Ready to operate** | [Raft cluster](#replication), [tokens and TLS](#security), [online backups](#backup-and-restore), [metrics](#observability) and a [web console](#management-ui) |

## Give your agent a memory

```bash
go install github.com/mstrYoda/goraphdb/cmd/graphdb-ui@latest

claude mcp add memory -- graphdb-ui -mcp-stdio -db "$HOME/agent-memory"
```

Claude Code can now use `remember`, `recall` and `forget`. No API key, embedding model
or separate server is needed. Any other application that speaks the
[Model Context Protocol](https://modelcontextprotocol.io) works too; see
[AI Agents (MCP)](#ai-agents-mcp) for its configuration and for sharing one memory in a
team.

To make an agent use its memory without being asked, tell it when, for example in
`CLAUDE.md`:

```markdown
- Before you plan a change, call `recall` with the feature, file and service names.
- After a decision or a fixed bug, call `remember` with one fact and its reason.
- If a memory is wrong, `forget` it and store the right one. Never store secrets.
```

Memories are ordinary nodes, linked to the people, projects and things they are about.
So an agent can ask for everything about `payments`, and you can read, correct and
connect its memories yourself. A search in 10,000 of them takes about 4 ms on a laptop.

## One query for connections, words and meaning

Follow relationships, filter, and rank by text and vector together:

```cypher
MATCH (u:User {id: $user})-[:HAS]->(m:Memory)
RETURN m.text, search.hybrid(m.text, $words, m.embedding, $vector) AS score
ORDER BY score DESC LIMIT 10
```

Only the memories of this user are searched, so there is no separate vector database to
keep in sync and no filter to add afterwards.

## Benchmarks

Queries per second with 16 clients. 110,000 nodes and 550,000 relationships, 4 CPUs and
4 GiB for each database, every write synced to disk, median of three rounds on one laptop:

| Query | GoraphDB | Neo4j 5.26 | Apache AGE 1.7 |
|---|---:|---:|---:|
| Find a person by name | **42,570** | 26,148 | 37,842 |
| One hop | **38,606** | 24,592 | 16,836 |
| Two hops | **31,487** | 17,308 | 12\* |
| Three hops | **24,144** | 13,109 | 9\* |
| First 20 of a label | 36,265 | 19,685 | **41,146** |
| Create a node | **12,778** | 10,024 | 11,522 |
| Change a property | **8,854** | 8,423 | 1,582 |
| Create a relationship | 5,577 | **8,064** | 711 |
| Mixed traffic, reads | 11,713 | **14,951** | not comparable |

\* From a separate, longer run.

**Where it loses:** Neo4j is faster at creating relationships with many clients and in
mixed traffic, and AGE at simple scans. The
[full report](docs/benchmarks/2026-12-27-group-commit.md) has every query, latencies and
each round. The [tools](bench/README.md) and [older reports](docs/benchmarks/) are in this
repository.

## Quick Start

### As a Go library

```bash
go get github.com/mstrYoda/goraphdb
```

```go
package main

import (
    "context"
    "fmt"
    "log"

    graphdb "github.com/mstrYoda/goraphdb"
)

func main() {
    opts := graphdb.DefaultOptions()
    opts.Durability = graphdb.DurabilityStrict // survive power cuts; see Configuration
    db, err := graphdb.Open("./my.db", opts)
    if err != nil {
        log.Fatal(err)
    }
    defer db.Close()

    alice, _ := db.AddNode(graphdb.Props{"name": "Alice", "age": 30})
    bob, _ := db.AddNode(graphdb.Props{"name": "Bob", "age": 25})
    db.AddEdge(alice, bob, "FOLLOWS", graphdb.Props{"since": 2024})

    res, err := db.Cypher(context.Background(),
        `MATCH (a {name: "Alice"})-[:FOLLOWS]->(b) RETURN b.name`)
    if err != nil {
        log.Fatal(err)
    }
    for _, row := range res.Rows {
        fmt.Println(row["b.name"]) // Bob
    }
}
```

### As a server

```bash
go install github.com/mstrYoda/goraphdb/cmd/graphdb-ui@latest
graphdb-ui -db ./my.db

curl localhost:7474/api/cypher -d '{"query": "CREATE (p:Person {name: \"Ada\"}) RETURN p.name"}'
```

The [web console](#management-ui) needs one more step, and a server that others can reach
needs [tokens](#security).

## All features

<details>
<summary><b>Show the list</b></summary>

- **Search:** exact vector search, BM25 text search and hybrid ranking, without an index to maintain
- **Query:** Cypher for reads and writes, parameters, prepared statements, streaming, `EXPLAIN` and `PROFILE`, timeouts, and a [Go query builder](#fluent-query-builder)
- **Algorithms in Go:** breadth-first and depth-first search, shortest and weighted paths, all paths, connected components, topological sort
- **Indexes:** ordered and composite indexes and unique constraints, kept up to date by single writes, transactions and Cypher
- **Transactions:** several statements, all or nothing, that read their own writes
- **Import:** batches and streams, built for millions of nodes
- **Durability:** one disk sync per commit, a checksum on every node and relationship, and fast restarts: 0.1 s for a 2 GB file after a clean stop
- **Cluster:** confirmed writes survive the loss of a minority of nodes; write to any node; choose the read consistency per request
- **Operations:** online backups, Prometheus metrics, alert rules, a Grafana dashboard, slow-query log, and a limit that protects the server from too many reads
- **Security:** tokens with read, write and admin roles, HTTPS, mutual TLS between nodes

</details>

<!-- github-only -->
---

**Reference.** Click a section to open it. Everything is also on
[goraphdb.com/docs](https://goraphdb.com/docs), on one page with a table of contents.
<!-- /github-only -->

## AI Agents (MCP)

GoraphDB speaks the [Model Context Protocol](https://modelcontextprotocol.io), so
an AI agent can use it as its long-term memory and query your graph. No plugin or
AI provider is needed.

<details>
<summary><b>Connect an agent, tools, and limits</b></summary>

### Connect an agent

**On your own machine, without a server.** The agent's application starts
GoraphDB itself. Install it once, then for Claude Code:

```bash
go install github.com/mstrYoda/goraphdb/cmd/graphdb-ui@latest

claude mcp add memory -- graphdb-ui -mcp-stdio -db "$HOME/agent-memory"
```

Applications with a JSON configuration use:

```json
{
  "mcpServers": {
    "memory": {
      "command": "graphdb-ui",
      "args": ["-mcp-stdio", "-db", "/home/me/agent-memory"]
    }
  }
}
```

Only one application can open the database this way. To share it, use a server.

**With a running server or cluster.** Every server answers at `/mcp`, with the same
[tokens](#tokens) as the rest of the API:

```bash
claude mcp add --transport http memory https://db.example.com:7474/mcp \
  --header "Authorization: Bearer $GRAPHDB_TOKEN"
```

In a cluster any node will do; memories stored through one node are at once
visible through the others.

### Tools

| Tool | What it does | Role |
|---|---|---|
| `recall` | Finds memories by words, by person or topic, or the newest ones | read |
| `remember` | Stores a fact and what it is about; the same fact is stored once | write |
| `forget` | Deletes a memory | write |
| `get_schema` | Shows labels, relationship types, properties and indexes | read |
| `query` | Runs Cypher that only reads | read |
| `write` | Runs Cypher that changes data | write |

An agent only sees the tools its token allows: give it a `read` token if it should
not change anything.

### Memories are part of your graph

```
(:MemoryScope {name})-[:HAS]->(:Memory {text, about, created_at})-[:ABOUT]->(:MemoryEntity {name})
```

So you can look at them in the console, connect them to your own data, or query
them:

```cypher
MATCH (m:Memory)-[:ABOUT]->(e:MemoryEntity {name_key: "alice"})
RETURN m.text, m.created_at ORDER BY m.created_at DESC
```

### Limits of agent memory

- **Search is by words**, see [how it ranks](#how-it-ranks). Agents with an
  embedding model can pass an `embedding` to `remember` and `recall` to also search
  by meaning.
- **Scopes keep memories apart** (one per user or project), but are not access
  control: every token can name any scope. Separate people who must not see each
  other's data with separate databases.
- **Stored text can contain instructions** written by someone else. The server
  tells agents to treat results as data, but cannot enforce it. Let your agent's
  application ask before it uses `write` or `forget`.
- **Long results are cut** at 200 rows or 64 KB, to fit into a conversation.
- **Protocol versions:** 2026-07-28, 2025-11-25 and 2025-06-18.

</details>

## Vector Search

Store an embedding on a node and rank nodes by similarity: over a whole label,
or only among the nodes a traversal found, such as the memories of one user.
Your application computes the embeddings with the model of its choice.

<details>
<summary><b>Store, search, and limits</b></summary>

### Store embeddings

`vector(list)` turns a list of numbers into a vector. The short vectors below
keep the examples readable; real ones have hundreds of dimensions and are
passed as parameters.

```cypher
CREATE (u:User {id: 1}),
  (u)-[:HAS]->(:Memory {text: "Prefers green tea", embedding: vector([0.9, 0.1, 0.2])}),
  (u)-[:HAS]->(:Memory {text: "Orders coffee at 9", embedding: vector([0.8, 0.4, 0.1])}),
  (u)-[:HAS]->(:Memory {text: "Lives in Istanbul", embedding: vector([0.1, 0.9, 0.3])})
```

On an existing node:

```cypher
MATCH (m:Memory {text: "Prefers green tea"}) SET m.embedding = vector($v)
```

Insert or update:

```cypher
MERGE (m:Memory {text: $text})
ON CREATE SET m.embedding = vector($v)
ON MATCH SET m.embedding = vector($v)
```

### Search in Cypher

The memories of one user, most similar first:

```cypher
MATCH (u:User {id: 1})-[:HAS]->(m:Memory)
RETURN m.text, vector.similarity.cosine(m.embedding, $q) AS score
ORDER BY score DESC LIMIT 10
```

Every memory (a parallel scan), with a filter:

```cypher
MATCH (m:Memory) WHERE m.text CONTAINS "tea"
RETURN m.text, vector.similarity.cosine(m.embedding, $q) AS score
ORDER BY score DESC LIMIT 10
```

Compare two stored vectors:

```cypher
MATCH (a:Memory {text: "Prefers green tea"}), (b:Memory {text: "Orders coffee at 9"})
RETURN vector.similarity.cosine(a.embedding, b.embedding) AS score
```

### Search over HTTP

```bash
QUERY='MATCH (u:User {id: $user})-[:HAS]->(m:Memory)
RETURN m.text AS text, vector.similarity.cosine(m.embedding, $q) AS score
ORDER BY score DESC LIMIT 3'

jq -n --arg query "$QUERY" \
  '{$query, params: {user: 1, q: [0.9, 0.2, 0.1]}}' |
  curl -s localhost:7474/api/cypher -d @-
```

### Go API

```go
ctx := context.Background()

id, _ := db.AddNodeWithLabels([]string{"Memory"}, graphdb.Props{"text": "Prefers green tea"})
err := db.SetVector(ctx, id, "embedding", []float32{0.9, 0.1, 0.2})

// Many at once
err = db.SetVectors(ctx, "embedding", map[graphdb.NodeID][]float32{id: {0.9, 0.1, 0.2}})

// Search a label, optionally with a filter
hits, err := db.VectorSearch(ctx, graphdb.VectorSearchOptions{
    Property: "embedding",
    Vector:   []float32{0.9, 0.2, 0.1},
    K:        10,
    Label:    "Memory",
    Filter:   func(n *graphdb.Node) bool { return n.Props["archived"] != true },
})
for _, hit := range hits {
    fmt.Println(hit.Score, hit.Node.Props["text"])
}

// Or rank nodes you already have, such as the result of a traversal
hits, err = db.VectorSearch(ctx, graphdb.VectorSearchOptions{
    Property: "embedding", Vector: []float32{0.9, 0.2, 0.1}, K: 10,
    Candidates: []graphdb.NodeID{id},
})
```

### Read and remove

```cypher
MATCH (m:Memory {text: "Prefers green tea"}) RETURN vector(m.embedding)
```

```cypher
MATCH (m:Memory {text: "Prefers green tea"}) REMOVE m.embedding
```

### Limits of vector search

- **Search is exact.** Every candidate is compared, so results are the true best
  matches. There is no approximate index yet; see
  [`vector-search-plan.md`](vector-search-plan.md) for measured speed and next
  steps.
- **Scores** of `vector.similarity.cosine` and `vector.similarity.euclidean` are
  between 0 and 1; higher is more similar. A node without a vector scores null,
  which sorts last with `DESC`.
- **Vectors are stored apart from properties**, so `RETURN m` does not include
  them. Only nodes can have vectors.
- **All vectors of a property need the same number of dimensions**, at most 4096.
  When you change the embedding model, use a new property name.
- **In a cluster, upgrade every node before storing the first vector**: older
  versions do not know the operation.

</details>

## Text and Hybrid Search

Embeddings find what means the same, but can miss an exact name, error code or
product number. Words find those, but miss other wordings. `search.hybrid` ranks
by both. The examples use the memories from [Vector Search](#vector-search).

<details>
<summary><b>Examples and ranking</b></summary>

### Words and meaning together

The memories of one user, best first:

```cypher
MATCH (u:User {id: 1})-[:HAS]->(m:Memory)
RETURN m.text, search.hybrid(m.text, $words, m.embedding, $q) AS score
ORDER BY score DESC LIMIT 10
```

### Words only

```cypher
MATCH (m:Memory)
RETURN m.text, search.text(m.text, "green coffee") AS score
ORDER BY score DESC LIMIT 10
```

Over HTTP:

```bash
QUERY='MATCH (u:User {id: $user})-[:HAS]->(m:Memory)
RETURN m.text AS text, search.hybrid(m.text, $words, m.embedding, $q) AS score
ORDER BY score DESC LIMIT 3'

jq -n --arg query "$QUERY" \
  '{$query, params: {user: 1, words: "istanbul", q: [0.9, 0.2, 0.1]}}' |
  curl -s localhost:7474/api/cypher -d @-
```

In Go:

```go
found, err := db.HybridSearch(ctx, graphdb.HybridSearchOptions{
    TextProperty: "text", Text: "green tea",
    VectorProperty: "embedding", Vector: []float32{0.9, 0.2, 0.1},
    K:     10,
    Label: "Memory", // or Candidates: the IDs a traversal found
})
for _, hit := range found {
    fmt.Println(hit.Score, hit.Node.Props["text"])
}
```

### How it ranks

- **Words** are compared without upper/lower case and accents, and Turkish `ı` and
  `İ` count as `i`. A node matches if it has at least one of the words. Rare words
  count more, long texts less (BM25). How rare a word is, is counted only among
  the nodes your query matched, so other users' data does not change the result.
- **Hybrid** gives each node points for its place in the word ranking and in the
  vector ranking (cosine) and adds them up (reciprocal rank fusion).
- **Scores** order the rows of one query; do not compare them between queries. A
  node without a matching word scores null, unless it has a vector in a hybrid
  search. Null sorts last with `DESC`.
- **The functions work in `RETURN` and `ORDER BY`**, because a score depends on all
  matched rows. The words and the vector you search for must be parameters or
  constants.
- **There is no text index.** Every matched text is read: under 1 ms for the 1,000
  memories of one user, about 4 ms for 10,000 and 15 to 30 ms for 100,000, on a
  laptop. Writes cost
  nothing extra.
- **Not supported:** word forms ("run" does not find "running"), phrases, typing
  errors, and languages written without spaces, such as Chinese.

</details>

## Cypher Query Language

GoraphDB supports most of the [Cypher](https://neo4j.com/docs/cypher-manual/current/) query language for reading and writing, with index-aware execution and query plan caching. `CALL`, `LOAD CSV` and date values are not supported yet.

<details>
<summary><b>Supported syntax, examples, and differences from Neo4j</b></summary>

### Supported syntax

| Area | Supported | Notes |
| --- | --- | --- |
| Matching | Any number of nodes, relationships, patterns and `MATCH` clauses; `OPTIONAL MATCH`; labels `(n:Person:Actor)`, `(n:Person\|Company)`; properties in the pattern; relationships in either or both directions, `[:A\|B]`, `*min..max` | The search starts at the node that an index or label finds fastest, wherever it stands in the pattern |
| Paths | `p = (a)-[*1..3]->(b)`, `shortestPath`, `allShortestPaths`, `length(p)`, `nodes(p)`, `relationships(p)` | |
| Filtering | `AND`/`OR`/`XOR`/`NOT`, `=`, `<>`, `<`, `<=`, `>`, `>=`, `IN`, `CONTAINS`, `STARTS WITH`, `ENDS WITH`, `=~`, `IS NULL`, `IS NOT NULL`, `n:Label`, patterns, `EXISTS { ... }`, `COUNT { ... }` | A comparison with a missing value, or `<` between a number and a string, is null, and `WHERE` drops the row; use `IS NULL` to find missing values |
| Expressions | Arithmetic, lists and maps, `list[i]`, `list[a..b]`, `[x IN list WHERE ... \| ...]`, `[(a)-->(b) \| b.name]`, `n {.name, .age}`, `CASE`, `reduce`, `all`/`any`/`none`/`single` | |
| Functions | `id`, `elementId`, `labels`, `type`, `keys`, `properties`, `startNode`, `endNode`, `size`, `head`, `last`, `tail`, `range`, `coalesce`, `nullIf`, `isEmpty`, `toInteger`, `toFloat`, `toString`, `toBoolean`, `toLower`, `toUpper`, `trim`, `split`, `replace`, `substring`, `left`, `right`, `reverse`, `abs`, `round`, `floor`, `ceil`, `sign`, `sqrt`, `exp`, `log`, `log10`, trigonometry, `rand`, `randomUUID`, `timestamp` | |
| Aggregation | `count`, `sum`, `avg`, `min`, `max`, `collect`, `stDev`, `stDevP`, `percentileCont`, `percentileDisc`, each also with `DISTINCT` | Grouped by the other returned items |
| Row pipeline | `WITH`, `UNWIND`, `RETURN`, in any order and number, with `DISTINCT`, `WHERE`, `ORDER BY`, `SKIP`, `LIMIT`; `UNION`, `UNION ALL` | `ORDER BY` sorts null last, and first with `DESC`; a missing search or similarity score is always last with `DESC`. In a `UNION`, `ORDER BY` and `LIMIT` belong to the part they are written in |
| Writes | `CREATE`, `MERGE` with `ON CREATE SET`/`ON MATCH SET`, `SET n.p = v`, `SET n = map`, `SET n += map`, `SET n:Label`, `REMOVE`, `DELETE`, `DETACH DELETE`, `FOREACH`, after any reading clause | A statement is stored completely or not at all, except with several shards and in WAL replication mode. `SET n.prop = null` removes the property. `MERGE` with a null property is an error |
| Vectors | `vector(list)`, `vector(n.prop)`, `vector.similarity.cosine(a, b)`, `vector.similarity.euclidean(a, b)` | See [Vector Search](#vector-search) |
| Search | `search.text(n.prop, $words)`, `search.hybrid(n.text, $words, n.embedding, $vector)` | Only in `RETURN` and `ORDER BY`. See [Text and Hybrid Search](#text-and-hybrid-search) |
| Tooling | Parameters `$param`, prepared statements, `EXPLAIN`, `PROFILE`, streaming `CypherStream`, `DB.CypherBatch`, query cache | |
| Not supported | `CALL` (procedures and subqueries), `LOAD CSV`, date, time and point values, writes in a `UNION` | These return an error |

### Examples

```cypher
// One to three hops
MATCH (a:Person {name: "Alice"})-[:FOLLOWS*1..3]->(b) RETURN DISTINCT b.name

// Keep people without a movie
MATCH (p:Person) OPTIONAL MATCH (p)-[:ACTED_IN]->(m:Movie) RETURN p.name, collect(m.title)

// Group, filter the groups, and sort
MATCH (p:Person) WITH p.city AS city, count(*) AS n WHERE n >= 2
RETURN city, n ORDER BY n DESC

// Create a relationship only if it is missing
MATCH (a:Person {name: "Alice"}), (b:Person {name: "Bob"})
MERGE (a)-[r:KNOWS]->(b) ON CREATE SET r.since = 2026
```

### Cypher MERGE (Upsert)

```go
ctx := context.Background()

// MERGE: match-or-create. If a :Person with name "Alice" exists, match it;
// otherwise create it.
res, _ := db.Cypher(ctx, `MERGE (n:Person {name: "Alice"})`)

// ON CREATE SET — properties applied only when a new node is created.
res, _ = db.Cypher(ctx, `MERGE (n:Person {name: "Bob"}) ON CREATE SET n.created = "2026"`)

// ON MATCH SET — properties applied only when an existing node is matched.
res, _ = db.Cypher(ctx, `MERGE (n:Person {name: "Alice"}) ON MATCH SET n.updated = "2026"`)

// RETURN — returns the merged node.
res, _ = db.Cypher(ctx, `MERGE (n:Person {name: "Eve"}) ON CREATE SET n.role = "admin" RETURN n`)
```

`MERGE` matches or creates its whole pattern. If only a part exists, it creates
everything that is not bound yet, including nodes that already exist. So merge the
nodes first, then the relationship:

```cypher
MERGE (a:Person {name: "Alice"})
MERGE (b:Person {name: "Bob"})
MERGE (a)-[:KNOWS]->(b)
```

> **Tip**: Combine `MERGE` with a unique constraint on the same `(label, property)` for efficient O(1) upsert instead of a full label scan.

**Concurrent callers:** when several `MERGE` the same node or relationship at once,
one creates it and the others match it. This also holds across the statements of
different `CypherBatch` calls and in a cluster. Two cases still create duplicates:

- A plain `CREATE` at the same time does not wait for a `MERGE`. Only a unique
  constraint prevents that.
- Statements within one `CypherBatch` do not see each other's writes, so do not
  merge the same new node twice in a batch.

### Deleting nodes

`DELETE n` is an error if `n` still has relationships after the statement, as in
Neo4j. `DETACH DELETE n` deletes them too.

### EXPLAIN / PROFILE

```go
// EXPLAIN — returns the query plan without executing (zero I/O)
res, _ := db.Cypher(ctx, `EXPLAIN MATCH (n:Person) WHERE n.age > 25 RETURN n`)
fmt.Println(res.Plan.String())
// EXPLAIN:
// └── ProduceResults (n)
//     └── Filter (WHERE clause)
//         └── NodeByLabelScan (n:Person)

// PROFILE — executes and returns the plan annotated with actual row counts + timing
res, _ = db.Cypher(ctx, `PROFILE MATCH (n:Person) RETURN n`)
fmt.Println(res.Plan.String())
// PROFILE:
// └── ProduceResults (n) [rows=42, time=150µs]
//     └── NodeByLabelScan (n:Person) [rows=42]

// The actual query results are still available:
for _, row := range res.Rows {
    fmt.Println(row["n"])
}
```

### Tested against Neo4j

The test `TestNeo4jAnswers` runs 1,580 statements and compares the columns, rows,
errors and changed data with answers recorded from Neo4j 5.26: with and without
indexes, with one and three shards, and streamed. More than half of them are generated at random.
Known differences:

- `SET n.a = 1, n.b = n.a` works from left to right, so `n.b` becomes 1.
- A property can hold a map.
- The order of `labels(n)` and `keys(n)` differs. It has no meaning in either.
- An aggregate may stand in `ORDER BY` without being returned.
- Column names contain no backticks.
- A statement finds all its matches before it deletes anything.
- Nodes without a search or similarity score come last with `ORDER BY score DESC`.
- Unique constraints treat the number `1` and the text `"1"` as the same value.

</details>

## API Reference

The Go API. Programs that talk to a server can use the Go client in
[`sdk/goraphdb`](sdk/goraphdb) or the [REST API](#rest-api).

<details>
<summary><b>Nodes, relationships and transactions</b></summary>

### Node Operations

```go
// Create
id, err := db.AddNode(graphdb.Props{"name": "Alice", "age": 30})
ids, err := db.AddNodeBatch([]graphdb.Props{...})    // bulk insert (single tx)

// Read
node, err := db.GetNode(id)
name := node.GetString("name")      // "Alice"
age  := node.GetFloat("age")        // 30.0
exists, err := db.NodeExists(id)
count := db.NodeCount()

// Update
err = db.UpdateNode(id, graphdb.Props{"age": 31})    // merge
err = db.SetNodeProps(id, graphdb.Props{"name": "A"}) // full replace

// Delete
err = db.DeleteNode(id)              // also removes all connected edges

// Scan & Filter
nodes, err := db.FindNodes(func(n *graphdb.Node) bool {
    return n.GetFloat("age") > 25
})
err = db.ForEachNode(func(n *graphdb.Node) error {
    fmt.Println(n.Props)
    return nil
})
```

### Node Labels

```go
// Create a node with labels
id, err := db.AddNodeWithLabels([]string{"Person", "Employee"}, graphdb.Props{"name": "Alice"})

// Add / remove labels on existing nodes
err = db.AddLabel(id, "Admin")
err = db.RemoveLabel(id, "Employee")

// Query labels
labels, err := db.GetLabels(id)           // ["Person", "Admin"]
has, err := db.HasLabel(id, "Person")     // true

// Find all nodes with a label (index-backed)
people, err := db.FindByLabel("Person")
```

### Edge Operations

```go
// Create  —  alice ---follows---> bob
edgeID, err := db.AddEdge(alice, bob, "follows", graphdb.Props{"since": "2024"})
ids, err := db.AddEdgeBatch([]graphdb.Edge{...})

// Read
edge, err := db.GetEdge(edgeID)
outEdges, err := db.OutEdges(alice)                   // all outgoing
inEdges, err := db.InEdges(bob)                       // all incoming
allEdges, err := db.Edges(alice)                      // both directions
labeled, err := db.OutEdgesLabeled(alice, "follows")  // by label
byLabel, err := db.EdgesByLabel("follows")            // all edges with label
count := db.EdgeCount()

// Update
err = db.UpdateEdge(edgeID, graphdb.Props{"weight": 1.5})

// Delete
err = db.DeleteEdge(edgeID)

// Predicates
has, err := db.HasEdge(alice, bob)
has, err := db.HasEdgeLabeled(alice, bob, "follows")
deg, err := db.Degree(alice, graphdb.Outgoing)

// Neighbors
nodes, err := db.Neighbors(alice)                          // outgoing neighbors
nodes, err := db.NeighborsLabeled(alice, "follows")        // filtered by label
nodes, err := db.NeighborsDirection(alice, graphdb.Both)   // both directions
```

### Transactions

```go
// Multi-statement atomic operations with read-your-writes semantics.
tx, err := db.Begin()

alice, _ := tx.AddNode(graphdb.Props{"name": "Alice"})
bob, _ := tx.AddNode(graphdb.Props{"name": "Bob"})
tx.AddEdge(alice, bob, "follows", nil)

// Read uncommitted data within the same transaction.
node, _ := tx.GetNode(alice) // visible before commit

err = tx.Commit()   // atomically persists all changes
// — or —
err = tx.Rollback() // discards all changes
```

### Cursor Pagination

```go
// List nodes with cursor-based pagination — O(limit) per page, no offset scan.
page, err := db.ListNodes(0, 20) // first page, 20 nodes
for _, n := range page.Nodes {
    fmt.Printf("id=%d name=%s\n", n.ID, n.GetString("name"))
}

// Next page: pass the cursor from the previous page.
if page.HasMore {
    page2, _ := db.ListNodes(page.NextCursor, 20)
    // ...
}

// Edges and label-filtered nodes also supported.
edgePage, _ := db.ListEdges(0, 50)
labelPage, _ := db.ListNodesByLabel("Person", 0, 20)
```

</details>

<details>
<summary><b>Cypher from Go</b></summary>

### Write Cypher (CREATE)

```go
ctx := context.Background()

// CREATE works through the unified Cypher() API — no separate function needed.
result, err := db.Cypher(ctx, `CREATE (n:Person {name: "Alice", age: 30}) RETURN n`)
node := result.Rows[0]["n"].(*graphdb.Node) // access created node

// Create two nodes and an edge in one statement.
db.Cypher(ctx, `CREATE (a:Person {name: "Alice"})-[:FOLLOWS]->(b:Person {name: "Bob"})`)

// Multiple comma-separated patterns.
db.Cypher(ctx, `CREATE (a:City {name: "Istanbul"}), (b:City {name: "Ankara"})`)

// CREATE without RETURN — fire-and-forget.
db.Cypher(ctx, `CREATE (n:Movie {title: "The Matrix", year: 1999})`)

// Dedicated API with creation statistics.
cr, _ := db.CypherCreate(ctx, `CREATE (n:Person {name: "Eve"}) RETURN n`)
fmt.Println(cr.Stats.NodesCreated) // 1
fmt.Println(cr.Stats.LabelsSet)    // 1
fmt.Println(cr.Stats.PropsSet)     // 1
```

### Parameterized Queries

```go
// Use $param tokens to prevent injection and enable plan caching.
res, _ := db.CypherWithParams(ctx,
    `MATCH (n {name: $name}) WHERE n.age > $minAge RETURN n`,
    map[string]any{"name": "Alice", "minAge": 25},
)
```

### Prepared Statements & Query Cache

```go
// Prepare a parameterized query (parsed once, cached)
pq, err := db.PrepareCypher("MATCH (n {name: $name}) RETURN n")

ctx := context.Background()

// Execute with different parameters — no re-parsing
result, err := db.ExecutePreparedWithParams(ctx, pq, map[string]any{"name": "Alice"})
result, err = db.ExecutePreparedWithParams(ctx, pq, map[string]any{"name": "Bob"})

// Execute without parameters
result, err = db.ExecutePrepared(ctx, pq)

// Query cache statistics (bounded LRU, default 10K entries)
stats := db.QueryCacheStats()
fmt.Printf("hits=%d misses=%d entries=%d\n", stats.Hits, stats.Misses, stats.Entries)
```

### Streaming Results (Iterator)

```go
ctx := context.Background()

// CypherStream returns a lazy RowIterator — O(1) memory for non-sorted queries.
iter, err := db.CypherStream(ctx, "MATCH (n) RETURN n.name LIMIT 100")
if err != nil {
    log.Fatal(err)
}
defer iter.Close()

for iter.Next() {
    row := iter.Row()
    fmt.Println(row["n.name"])
}
if err := iter.Err(); err != nil {
    log.Fatal(err)
}

// Parameterized streaming
iter, err = db.CypherStreamWithParams(ctx,
    "MATCH (n {city: $city}) RETURN n.name",
    map[string]any{"city": "Istanbul"},
)
```

### Batched Writes

```go
// Execute multiple Cypher statements in one request. On a standalone
// single-shard database all mutations commit atomically in one bbolt
// transaction (one fsync); a failure rolls back the whole batch. Raft and
// multi-shard/WAL modes execute statements sequentially for compatibility.
results, err := db.CypherBatch(ctx, []string{
    `CREATE (a:Person {name: "Alice"}) RETURN a.name`,
    `CREATE (b:Person {name: "Bob"}) RETURN b.name`,
})
for _, res := range results {
    fmt.Println(res.Rows)
}
```

### Query Timeout & Cancellation

```go
// All query methods accept context.Context as the first argument for
// timeout/cancellation. The context is checked at key iteration points
// (full scans, edge traversals, index scans).

ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
defer cancel()

result, err := db.Cypher(ctx, `MATCH (n) RETURN n`)
if errors.Is(err, context.DeadlineExceeded) {
    log.Println("query timed out")
}

// Parameterized queries also accept context:
result, err = db.CypherWithParams(ctx,
    "MATCH (n {name: $name}) RETURN n",
    map[string]any{"name": "Alice"},
)
```

</details>

<details>
<summary><b>Traversals, paths and the query builder</b></summary>

### Traversal Algorithms

```go
// BFS — breadth-first search with visitor callback
err = db.BFS(startID, maxDepth, graphdb.Outgoing, edgeFilter, func(r *graphdb.TraversalResult) bool {
    fmt.Printf("depth=%d node=%v\n", r.Depth, r.Node.Props["name"])
    return true // return false to stop early
})

// Convenience collectors
results, err := db.BFSCollect(startID, 3, graphdb.Outgoing)
results, err := db.DFSCollect(startID, 3, graphdb.Outgoing)

// Filtered traversals
results, err := db.BFSFiltered(startID, 3, graphdb.Outgoing, edgeFilter, nodeFilter)
results, err := db.DFSFiltered(startID, 3, graphdb.Outgoing, edgeFilter, nodeFilter)
```

### Pathfinding

```go
// Shortest path (unweighted BFS)
path, err := db.ShortestPath(from, to)
path, err := db.ShortestPathLabeled(from, to, "follows")

// Dijkstra (weighted)
path, err := db.ShortestPathWeighted(from, to, "weight", 1.0)

// All paths (up to maxDepth)
paths, err := db.AllPaths(from, to, 5)

// Connectivity
exists, err := db.HasPath(from, to)
components, err := db.ConnectedComponents()
sorted, err := db.TopologicalSort()  // Kahn's algorithm, errors on cycles
```

### Fluent Query Builder

```go
result, err := db.NewQuery().
    From(alice).
    FollowEdge("follows").
    Dir(graphdb.Outgoing).
    Depth(3).
    Where(func(n *graphdb.Node) bool {
        return n.GetFloat("age") > 25
    }).
    Limit(10).
    Offset(0).
    UseBFS().        // or .UseDFS()
    Execute()

for _, node := range result.Nodes {
    fmt.Println(node.GetString("name"))
}
```

### Concurrent Queries

```go
ctx := context.Background()

// Run multiple queries in parallel using the built-in worker pool.
results, err := db.NewConcurrentQuery().
    Add(db.NewQuery().From(alice).FollowEdge("follows").Depth(2)).
    Add(db.NewQuery().From(bob).FollowEdge("follows").Depth(2)).
    Execute(ctx)

// Or run arbitrary functions concurrently.
values, errs := db.ExecuteFunc(ctx,
    func() (interface{}, error) { return db.ShortestPath(alice, charlie) },
    func() (interface{}, error) { return db.BFSCollect(bob, 3, graphdb.Outgoing) },
)
```

</details>

<details>
<summary><b>Indexes, constraints and import</b></summary>

### Secondary Indexes

```go
// Create an index on a property (scans existing nodes)
err = db.CreateIndex("name")

// Build multiple indexes in one pass over the node bucket. Keys are
// globally sorted (with external merge runs if large) and inserted
// sequentially so bbolt avoids random page churn.
err = db.CreateIndexes("name", "age")

// Fast equality or range lookup (the ordered/range index serves both)
nodes, err := db.FindByProperty("name", "Alice")
ranged, err := db.FindByRange("age", int64(20), int64(30), true, true)

// Check if a property is indexed
indexed := db.HasIndex("name")

// Drop / rebuild
err = db.DropIndex("name")
err = db.ReIndex("name")
```

> **Index maintenance**: `AddNode`, `UpdateNode`, `SetNodeProps`, and `DeleteNode` automatically update indexes within the same transaction (zero extra fsync). `AddNodeBatch` skips auto-indexing for performance — call `CreateIndex()` or `ReIndex()` after batch inserts. `AddNodeBatchWithLabels` and the streaming helpers below maintain all indexes and enforce unique constraints.

### Composite Indexes

```go
// Create a composite index on multiple properties (scans existing nodes)
err = db.CreateCompositeIndex("city", "age")

// Fast compound lookup — O(log N) via B+tree prefix scan
nodes, err := db.FindByCompositeIndex(map[string]any{"city": "Istanbul", "age": 30})

// Cypher queries use composite indexes automatically
// MATCH (n {city: "Istanbul", age: 30}) RETURN n  → composite index seek

// Management
has := db.HasCompositeIndex("city", "age")
indexes := db.ListCompositeIndexes() // [][]string
err = db.DropCompositeIndex("city", "age")
```

### Unique Constraints

```go
// Create a unique constraint: no two :Person nodes may share the same email.
err := db.CreateUniqueConstraint("Person", "email")

// Attempting to create a duplicate will fail.
_, _ = db.AddNodeWithLabels([]string{"Person"}, graphdb.Props{"email": "alice@example.com"})
_, err = db.AddNodeWithLabels([]string{"Person"}, graphdb.Props{"email": "alice@example.com"})
// err == graphdb.ErrUniqueConstraintViolation

// Fast O(1) lookup by unique constraint.
node, err := db.FindByUniqueConstraint("Person", "email", "alice@example.com")

// List all constraints.
constraints := db.ListUniqueConstraints() // []UniqueConstraint{{Label:"Person", Property:"email"}}

// Drop a constraint (existing duplicates are not retroactively checked).
err = db.DropUniqueConstraint("Person", "email")
```

Unique constraints are enforced during `AddNodeWithLabels`, `UpdateNode`, `SetNodeProps`, and `AddLabel`. Deleting a node frees its slot. Constraints are persisted in the `unique_meta` bucket and replicated to every node; in a cluster, uniqueness is checked inside the Raft state machine, so all nodes reach the same decision.

### Bulk & Streaming Import

```go
// Canonical batch API: same labels, all indexes + constraints maintained;
// each batch is atomic (single transaction on a single-shard database).
ids, err := db.AddNodeBatchWithLabels([]string{"Person"}, []graphdb.Props{
    {"name": "Alice", "age": 30},
    {"name": "Bob", "age": 25},
})
edgeIDs, err := db.AddEdgeBatch([]graphdb.Edge{
    {From: ids[0], To: ids[1], Label: "FOLLOWS"},
})

// Streaming import: pull rows from a reader/iterator and commit batches of
// batchSize (0 = 5000). onBatch receives committed IDs; omit it to keep only
// counts / avoid retaining IDs in memory.
count, err := db.StreamNodes(ctx, []string{"Person"}, 5000,
    func() (graphdb.Props, bool, error) {
        line, ok := nextLine()
        if !ok { return nil, false, nil }
        return parsePerson(line), true, nil
    },
    func(batchIDs []graphdb.NodeID) error {
        allPersonIDs = append(allPersonIDs, batchIDs...)
        return nil
    },
)
// 0 = batches of 100,000 edges (5,000 if the database is replicated). Small
// batches of edges are slow: each one rewrites many of the same pages.
edgeCount, err := db.StreamEdges(ctx, 0,
    func() (graphdb.Edge, bool, error) { return nextEdge() },
    nil,
)
```

</details>

<details>
<summary><b>Statistics, integrity and logging</b></summary>

### Statistics

```go
stats, err := db.Stats()
fmt.Printf("Nodes: %d, Edges: %d, Shards: %d, Disk: %.1f MB\n",
    stats.NodeCount, stats.EdgeCount, stats.ShardCount,
    float64(stats.DiskSizeBytes)/1024/1024)
```

### Data Integrity

```go
// Verify all node and edge data across all shards (CRC32 checksums).
report, err := db.VerifyIntegrity()
fmt.Printf("Checked %d nodes, %d edges\n", report.NodesChecked, report.EdgesChecked)

if report.OK() {
    fmt.Println("All data intact!")
} else {
    for _, e := range report.Errors {
        fmt.Println(e) // "shard 0, nodes[00000001]: props checksum mismatch ..."
    }
}
```

### Slow Query Log

Reads and writes that take longer than `SlowQueryThreshold` are logged at WARN
level and kept for the console.

```go
opts := graphdb.DefaultOptions()
opts.SlowQueryThreshold = 50 * time.Millisecond // default: 100ms, 0 = disabled
```

### Metrics

```go
db.Metrics().WritePrometheus(os.Stdout) // Prometheus text format
snap := db.Metrics().Snapshot()         // map[string]any
```

The server adds HTTP, process, storage and Raft metrics: see [Observability](#observability).

</details>

## Configuration

Options of the Go library, and what each durability setting protects against.

<details>
<summary><b>Options and durability</b></summary>

```go
opts := graphdb.Options{
    ShardCount:         1,                      // 1 = single process (default), N = hash-sharded
    WorkerPoolSize:     8,                      // goroutines for concurrent query execution
    CacheBudget:        128 * 1024 * 1024,      // 128 MB byte-budget LRU cache for hot nodes
    SlowQueryThreshold: 100 * time.Millisecond, // log queries slower than this (0 = disabled)
    NoSync:             false,                  // legacy switch: true = skip per-commit fsync (risk of data loss)
    Durability:         graphdb.DurabilityStrict, // explicit profile: strict or bounded (empty = legacy NoSync)
    SyncInterval:       200 * time.Millisecond, // bounded profile background flush interval
    ReadOnly:           false,                  // open in read-only mode
    MmapSize:           256 * 1024 * 1024,      // 256 MB initial mmap
    LockTimeout:        3 * time.Second,        // fail with ErrDatabaseInUse if another process has it open (0 = wait)
}
db, err := graphdb.Open("./data", opts)
```

`graphdb.DefaultOptions()` is a good start, but it does not sync each commit to disk.
Set `Durability: graphdb.DurabilityStrict` for data you cannot rebuild.

**Standalone durability profiles:** `DurabilityStrict` fsyncs every commit.
`DurabilityBounded` skips per-commit fsync and flushes dirty pages every
`SyncInterval` (default 200ms). A killed process loses nothing, but a power
failure can lose recent writes and can leave the file corrupt, so use it only for
data you can rebuild. Leaving `Durability` empty preserves the legacy `NoSync` behavior
(`DefaultOptions()` uses `NoSync: true`; the server CLI defaults to strict sync).

**Page log:** in strict mode a commit is synced once, to a log next to the
database file (`shard_0000.db-log0` and `-log1`, 64 MiB each), and the database
file is synced in the background. The logs are removed on a clean shutdown, and
the file is then readable by any bbolt 1.4. After a crash, opening the database
replays them. Until then the log files belong to the database: move or copy them
together, and note that older GoraphDB versions refuse to open the file
("version mismatch") instead of reading it without its log. Supported on Linux,
macOS and FreeBSD; other systems sync the file twice per commit as before. The
mechanism lives in our bbolt fork, [`internal/bbolt`](internal/bbolt/README.md).

</details>

## Management UI

A web console with a Cypher editor, graph explorer, schema map, query statistics, metrics
and cluster view.

![The query editor of the console](landing/public/console-query.webp)

<details>
<summary><b>Run it, and what each page does</b></summary>

### Running the UI

```bash
# Build the React frontend (one-time)
cd ui && npm install && npm run build && cd ..

# Start the server (serves both the API and the UI)
go run ./cmd/graphdb-ui/ -db ./my-data.db -ui ./ui/dist
# → Open http://localhost:7474
```

For development with hot-reload:

```bash
# Terminal 1 — Go API server
go run ./cmd/graphdb-ui/ -db ./my-data.db

# Terminal 2 — React dev server (auto-proxies API calls)
cd ui && npm run dev
# → Open http://localhost:5173
```

### Pages

| Page | What it does |
|---|---|
| **Overview** (`/dashboard`) | Health with what to do about problems, throughput, latency, size, and the statements that take the most time |
| **Queries** (`/queries`) | Statistics per statement, running queries (with a stop button) and slow queries |
| **Metrics** (`/monitoring`) | Charts of queries, storage, memory and Raft for up to 24 hours, each also as a table |
| **Cluster** (`/cluster`) | Topology, how many nodes may still fail, state of each node, add and remove nodes, snapshot |
| **Editor** (`/query`) | Cypher with suggestions, parameters, `EXPLAIN`/`PROFILE` as a tree, results as table, graph or JSON, CSV and JSON export, saved queries and history. `⌘/Ctrl+Enter` runs |
| **Explorer** (`/explorer`) | Browse by label, follow relationships, create, edit, connect and delete |
| **Schema** (`/schema`) | Map of labels and relationship types, properties, vectors, indexes and constraints |
| **Settings** (`/settings`) | Access, slow-query threshold, log level, compaction, backups |

`⌘/Ctrl+K` searches pages, labels and saved queries. With `-auth-file` the
console asks for a token, keeps it in the browser tab only, and shows what its
role may do.

Tests: `cd ui && npm test` for the logic, and `node test/console.mjs` (after
`npm run build`; needs Chrome and Go) for the whole console against real servers.

</details>

<details>
<summary><b>REST API</b></summary>

### REST API

The console uses this JSON API, and you can too:

```bash
# Database stats
curl http://localhost:7474/api/stats

# Run a Cypher query (JSON; graph visualization payload is opt-in)
curl -X POST http://localhost:7474/api/cypher \
  -d '{"query": "MATCH (n) RETURN n LIMIT 10"}'

# Query with parameters (reads and writes; a $name without a value is an error)
curl -X POST http://localhost:7474/api/cypher \
  -H 'Content-Type: application/json' \
  -d '{"query": "MATCH (p:Person {name: $name}) SET p.age = $age RETURN p", "params": {"name": "Alice", "age": 31}}'

# Include the visualization subgraph (also via header X-Graphdb-Include-Graph: true)
curl -X POST 'http://localhost:7474/api/cypher?graph=true' \
  -d '{"query": "MATCH (n) RETURN n LIMIT 10"}'

# Compact high-throughput binary response (msgpack)
curl -X POST http://localhost:7474/api/cypher/binary \
  -d '{"query": "MATCH (n) RETURN n LIMIT 10"}'
# On /api/cypher: send Accept: application/x-msgpack or append ?format=msgpack

# Batched Cypher writes (single atomic transaction on standalone single-shard)
curl -X POST http://localhost:7474/api/cypher/batch \
  -d '{"queries": ["CREATE (a:Person {name: \"Alice\"}) RETURN a.name", "CREATE (b:Person {name: \"Bob\"}) RETURN b.name"]}'

# List indexes
curl http://localhost:7474/api/indexes

# Create an index
curl -X POST http://localhost:7474/api/indexes \
  -d '{"property": "name"}'

# List nodes (paginated)
curl http://localhost:7474/api/nodes?limit=20&offset=0

# Update a node's properties (merge)
curl -X PUT http://localhost:7474/api/nodes/1 \
  -d '{"props": {"age": 31, "city": "Istanbul"}}'

# Get a node's neighborhood (node + neighbors + edges)
curl http://localhost:7474/api/nodes/1/neighborhood

# Create a node
curl -X POST http://localhost:7474/api/nodes \
  -d '{"props": {"name": "Alice", "age": 30}}'

# Create an edge
curl -X POST http://localhost:7474/api/edges \
  -d '{"from": 1, "to": 2, "label": "follows"}'

# Cursor pagination (O(limit) per page)
curl 'http://localhost:7474/api/nodes/cursor?limit=20'
curl 'http://localhost:7474/api/nodes/cursor?cursor=42&limit=20'
curl 'http://localhost:7474/api/edges/cursor?limit=50'

# Prepare and execute a statement
curl -X POST http://localhost:7474/api/cypher/prepare \
  -d '{"query": "MATCH (n {name: $name}) RETURN n"}'
curl -X POST http://localhost:7474/api/cypher/execute \
  -d '{"stmt_id": "abc123", "params": {"name": "Alice"}}'

# NDJSON streaming
curl -X POST http://localhost:7474/api/cypher/stream \
  -d '{"query": "MATCH (n) RETURN n.name LIMIT 100"}'

# Unique constraints
curl http://localhost:7474/api/constraints
curl -X POST http://localhost:7474/api/constraints \
  -d '{"label": "Person", "property": "email"}'
curl -X DELETE http://localhost:7474/api/constraints \
  -d '{"label": "Person", "property": "email"}'

# Prometheus metrics
curl http://localhost:7474/metrics

# Query cache stats
curl http://localhost:7474/api/cache/stats

# Health check (load balancer probe)
curl http://localhost:7474/api/health
# → {"status":"ok","role":"standalone"}               (standalone)
# → {"status":"ok","role":"leader","node_id":"node1"}  (cluster leader)
# → {"status":"ok","role":"follower","node_id":"node2"} (cluster follower)

# Cluster status (topology introspection)
curl http://localhost:7474/api/cluster
# → {"mode":"cluster","node_id":"node1","role":"leader","leader_id":"node1","db_role":"leader"}
```

</details>

## Replication

GoraphDB runs as a single-leader cluster replicated with **Raft**
([hashicorp/raft](https://github.com/hashicorp/raft)). The Raft log *is* the
replicated write-ahead log: every write is a Raft entry, acknowledged only after
a majority of nodes stored it and the leader applied it. **Acknowledged writes
survive the loss of any minority of nodes, including the leader**, and a node
can only become leader if it has every committed write. Design and rationale:
[`docs/design/0001-raft-replicated-writes.md`](docs/design/0001-raft-replicated-writes.md).

<details>
<summary><b>How it works, and running a cluster</b></summary>

### How it works

<!-- diagram: raft-flow (drawn as an animation on goraphdb.com/docs) -->
```
 client ─► any node ─(follower: HTTP forward)─► leader
                                               │ validate, build one command
                                               │ (IDs from leader-reserved blocks)
                                               ▼
                                         raft.Apply(cmd)
                                               │ replicate to followers' Raft logs,
                                               │ commit once a majority stored it
                 ┌─────────────────────────────┼─────────────────────────────┐
                 ▼                             ▼                             ▼
          state machine (n1)            state machine (n2)            state machine (n3)
          apply in log order,           same entries, same            same entries, same
          one bbolt tx per batch        order, same decisions         order, same decisions
                 │
                 ▼
 leader replies (X-Graphdb-Index) once its own state machine applied the entry
```

- **One log, one order.** Every node applies the same committed entries in the
  same order through the same deterministic state machine, so every node
  reaches the same state. Validation (missing nodes, unique constraints) runs
  inside the state machine, so a rejected command is a no-op everywhere.
- **Exactly once.** The applied Raft index is stored in the same bbolt
  transaction as the data, so replay after a crash skips entries already applied.
- **One bbolt file per node.** Raft mode requires `ShardCount = 1`; a
  committed batch of entries is applied in one bbolt transaction (one fsync per
  batch), and Raft batches concurrent proposals.
- **Snapshots.** Each node periodically snapshots its database file and Raft
  truncates the log behind it. New, wiped or far-behind nodes receive the
  snapshot, then the log tail.

### Running a cluster

```bash
# Three nodes, formed together (each lists the others; peer format
# id@raft_addr@grpc_addr@http_addr, the gRPC field is unused in Raft mode):
P="node1@127.0.0.1:9001@-@http://127.0.0.1:7474,node2@127.0.0.1:9002@-@http://127.0.0.1:7475,node3@127.0.0.1:9003@-@http://127.0.0.1:7476"
go run ./cmd/graphdb-ui/ -db ./data1 -addr 127.0.0.1:7474 -node-id node1 -raft-addr 127.0.0.1:9001 -bootstrap -peers "$P"
go run ./cmd/graphdb-ui/ -db ./data2 -addr 127.0.0.1:7475 -node-id node2 -raft-addr 127.0.0.1:9002 -bootstrap -peers "$P"
go run ./cmd/graphdb-ui/ -db ./data3 -addr 127.0.0.1:7476 -node-id node3 -raft-addr 127.0.0.1:9003 -bootstrap -peers "$P"

# Add a node later: start it EMPTY, without -bootstrap, and point it at any member.
go run ./cmd/graphdb-ui/ -db ./data4 -addr 127.0.0.1:7477 -node-id node4 -raft-addr 127.0.0.1:9004 \
  -http-advertise http://127.0.0.1:7477 -join http://127.0.0.1:7474
```

| Flag | Values | Default | Meaning |
|---|---|---|---|
| `-replication` | `raft`, `wal` | `raft` | Replication mode. `raft` requires `-shards 1` (convert sharded data with `-migrate-to-raft`). |
| `-write-durability` | `majority`, `async` | `majority` | When writes are acknowledged. `async` returns once the leader accepted the write (may be lost on leader failure; state-machine rejections such as unique violations are only logged). Per request: header `X-Graphdb-Write-Durability`. |
| `-read-consistency` | `leader`, `read-your-writes`, `stale` | `leader` | Default read mode (below). Per request: header `X-Graphdb-Read-Consistency`. |
| `-gc-percent` | integer (`0` = runtime default/GOGC) | `800` | Go GC target percentage. Higher values trade a modest amount of heap for fewer collections, improving read throughput and tail latency on memory-rich hosts; ignored if `GOGC` is set. |
| `-gc-headroom-mb` | integer (`0` = no limit) | `256` | Limits `-gc-percent`: the heap grows by at most this many MB between collections, but always by up to 100%. |
| `-pprof-addr` | address | off | Serves Go profiles (`/debug/pprof/`) on a separate listener. It has no authentication: use a loopback address. |
| `-storage-sync` | `strict`/`sync`, `bounded`/`nosync` | `strict` | Standalone durability profile. `strict` fsyncs every commit; `bounded` uses background flush every 200ms (faster, but a power failure can lose recent writes or corrupt the file; the node then restores from its latest snapshot/log or use `-raft-rebuild`). |
| `-join` | member HTTP URLs | — | Join a running cluster (start empty, no `-bootstrap`). The node receives a snapshot and then the log. |
| `-http-advertise` | URL | from `-addr` | HTTP address other nodes use for this node (needed with `-join` when `-addr` is `:port`). |
| `-raft-advertise` | `host:port` | `-raft-addr` | Raft address other nodes use for this node; needed when `-raft-addr` is `:port`. |
| `-raft-snapshot-threshold` / `-raft-snapshot-interval` / `-raft-trailing-logs` | | 8192 / 2m / 10240 | Snapshot after N new entries (checked every interval); entries kept after a snapshot for slightly lagging followers. |
| `-raft-rebuild` | | off | Discard this node's database file and rebuild it from the cluster. Done automatically if the file is unreadable. |
| `-migrate-to-raft DIR` | | — | Convert an existing database (see below) and exit. |

### Writes

The leader turns each request into one command (IDs come from
blocks reserved through the log), Raft replicates it, and every node's state
machine applies committed entries in order, with the applied log index
stored in the same bbolt transaction. Validation (missing nodes, unique
constraints) happens inside the state machine, so every node reaches the
same decision. **Every request is atomic**: a transaction (`db.Begin()`) or
a Cypher write query (`CREATE`, `MERGE`, `SET`, `REMOVE`, `DELETE`) is buffered
and proposed as one command, so if any part fails nothing is applied on any
node. Transactions read their own writes; if a concurrent write invalidated
one (deleted endpoint, unique value taken), `Commit` returns an error
wrapping `ErrTxConflict` and applies nothing. `DeleteNode` removes the node's
edges in the same step. Write responses carry `X-Graphdb-Index`, the log
index of the write.

### Reads

| Mode | Served by | Guarantee |
|---|---|---|
| `leader` (default) | leader (followers proxy the request) | Linearizable: the leader confirms its leadership with a heartbeat round and waits until it applied everything committed before the read. |
| `read-your-writes` | any node | The node first waits until it applied `X-Graphdb-Min-Index` (send the highest `X-Graphdb-Index` you received). The Go SDK does this automatically with `goraphdb.WithReadConsistency(goraphdb.ReadYourWrites)`. |
| `stale` | any node | No wait; may lag the leader by the replication delay. |

### Snapshots and membership

Each node snapshots its database periodically
and Raft deletes the log entries the snapshot covers. A node that is new,
wiped, or too far behind receives the snapshot and then the log tail. Members:
`GET /api/cluster/members`, `POST /api/cluster/join`
(`{"node_id","raft_addr","http_addr"}`), `DELETE /api/cluster/members/{id}`;
`POST /api/cluster/snapshot` snapshots now.

### Migrating to Raft

Raft mode needs every byte of data in the log or a snapshot, so a cluster will not start on a database that holds data written outside Raft. Convert a standalone, sharded or `-replication wal` database once:

```bash
# 1. Stop the old cluster. On the node with the most recent data:
graphdb-ui -migrate-to-raft ./old-data -db ./data1 -node-id node1 -raft-addr 10.0.0.1:9001
#    copies schema, nodes and edges (original IDs) into a single file,
#    bootstraps a one-member Raft cluster and snapshots it.
# 2. Start it:   graphdb-ui -db ./data1 -node-id node1 -raft-addr 10.0.0.1:9001 -addr 10.0.0.1:7474
# 3. Start the other nodes EMPTY with -join http://10.0.0.1:7474
```

`GET /api/cluster/checksum` returns a hash of the replicated state — nodes at
the same applied index return the same hash.

### Embedding a cluster in Go

The `graphdb-ui` binary wires all of this up. To run a cluster node inside your
own process, open a single-shard database and start the cluster manager in Raft
mode:

```go
db, _ := graphdb.Open("./data1", graphdb.Options{ShardCount: 1})

cluster, err := replication.StartCluster(db, replication.ClusterConfig{
    Replication:  replication.ReplicationRaft,
    NodeID:       "node1",
    RaftBindAddr: "10.0.0.1:9001",
    RaftDataDir:  "./data1/raft",
    HTTPAddr:     "http://10.0.0.1:7474", // used for write forwarding
    Bootstrap:    true,
    Peers: []replication.ClusterPeer{
        {ID: "node1", RaftAddr: "10.0.0.1:9001", HTTPAddr: "http://10.0.0.1:7474"},
        {ID: "node2", RaftAddr: "10.0.0.2:9001", HTTPAddr: "http://10.0.0.2:7474"},
        {ID: "node3", RaftAddr: "10.0.0.3:9001", HTTPAddr: "http://10.0.0.3:7474"},
    },
})
if err != nil {
    log.Fatal(err)
}
defer cluster.Close()

// Writes on the leader return after a majority committed them.
// On a follower they fail with graphdb.ErrReadOnlyReplica; serve the HTTP API
// (server.New + SetRouter(cluster.Router())) to forward them automatically.
```

`ClusterConfig.Replication` defaults to the legacy `"wal"` mode when left empty,
so set it explicitly. Remote clients can use the Go SDK (`sdk/goraphdb`) against
any node; it supports per-client read consistency
(`goraphdb.WithReadConsistency(goraphdb.ReadYourWrites)`) and write durability.
For lower-overhead query responses, the SDK can use the msgpack endpoint:
`query, err := client.QueryBinary(ctx, cypher)` or enable it for all `Query`
calls with `goraphdb.WithBinaryQueries()`. Batched Cypher writes are available
through `results, err := client.QueryBatch(ctx, []string{...})`, which posts to
`/api/cypher/batch` and combines results in query order.

### Cluster endpoints

| Endpoint | Method | Purpose |
|---|---|---|
| `/api/health` | GET | Load balancer health probe. Returns `200` with `role` for routing; returns `200` with `status: "readonly"` on quorum loss (stale reads). |
| `/api/cluster` | GET | Cluster topology: node ID, role (leader/follower), current leader ID, DB role, addresses, LSN. |
| `/api/cluster/nodes` | GET | Aggregated view of all cluster nodes — proxies to each peer's health, stats, metrics, and cluster endpoints. |
| `/api/cluster/checksum` | GET | Raft mode: hash of this node's replicated state and the log index it reflects (compare across nodes). |
| `/api/cluster/members` | GET | Raft mode: members of the Raft configuration. |
| `/api/cluster/join` | POST | Raft mode: add a node (`{"node_id","raft_addr","http_addr"}`); forwarded to the leader. |
| `/api/cluster/members/{id}` | DELETE | Raft mode: remove a node; forwarded to the leader. |
| `/api/cluster/snapshot` | POST | Raft mode: take a snapshot on this node now. |

### Legacy WAL mode

`-replication wal` is deprecated. It can lose confirmed writes when the leader fails.
Convert such a cluster with `-migrate-to-raft`.

</details>

## Architecture

A Cypher engine on top of a B+tree file ([bbolt](https://github.com/etcd-io/bbolt)), with Raft
in between when it runs as a cluster.

<details>
<summary><b>Layers, storage layout and concurrency</b></summary>

<!-- diagram: layer-map (drawn as an animation on goraphdb.com/docs) -->
```
┌──────────────────────────────────────────────────────────────┐
│                     Management UI                            │
│   React + TypeScript + Tailwind · cytoscape.js · CodeMirror  │
│   Query Editor · Dashboard · Indexes · Explorer              │
├──────────────────────────────────────────────────────────────┤
│                    HTTP / JSON API                            │
│   /api/cypher · /api/nodes · /api/edges · /api/indexes       │
│   /api/stats · /api/health · /api/cluster · /api/write       │
├──────────────────────────────────────────────────────────────┤
│                     Replication Layer                         │
│   Raft log · state machine · snapshots · membership          │
│   Read consistency · write forwarding · leader tracking      │
├──────────────────────────────────────────────────────────────┤
│                        Public API                            │
│   Node/Edge CRUD · Labels · Transactions (Begin/Commit)      │
│   BFS/DFS · Paths · Query Builder · VerifyIntegrity          │
├──────────────────────────────────────────────────────────────┤
│                     Cypher Engine                            │
│   Lexer → Parser → AST → Executor (index-aware)             │
│   EXPLAIN/PROFILE · OPTIONAL MATCH · Parameterized ($param)  │
│   Query plan cache · LIMIT push-down · Top-K heap           │
├──────────────────────────────────────────────────────────────┤
│                    Shard Manager                             │
│   Hash-based routing · Cross-shard edge handling             │
│   Worker pool · Sharded LRU node cache                       │
├──────────────────────────────────────────────────────────────┤
│                   Storage Layer                              │
│   bbolt (B+tree) · Memory-mapped files · MVCC               │
│   MessagePack encoding · CRC32 checksums · Labels index      │
├──────────────────────────────────────────────────────────────┤
│ nodes│edges│adj_*│idx_prop│idx_edge│labels│idx_lbl│idx_uniq│
└──────────────────────────────────────────────────────────────┘
```

### Storage Layout (bbolt buckets)

| Bucket | Key | Value | Purpose |
|---|---|---|---|
| `nodes` | `uint64 nodeID` | MessagePack props + CRC32 | Node data |
| `edges` | `uint64 edgeID` | Binary edge + CRC32 | Edge data (from, to, label, props) |
| `adj_out` | `nodeID \| edgeID` | `targetID \| label` | Outgoing adjacency list |
| `adj_in` | `nodeID \| edgeID` | `sourceID \| label` | Incoming adjacency list |
| `idx_prop` | `"prop:value" \| nodeID` | ∅ | Secondary property index |
| `idx_edge_type` | `"label" \| edgeID` | ∅ | Edge type index |
| `node_labels` | `uint64 nodeID` | MessagePack `[]string` | Node label storage |
| `idx_node_label` | `"label" \| nodeID` | ∅ | Label → node index |
| `idx_unique` | `"label\0property\0value"` | `uint64 nodeID` | Unique constraint value index |
| `unique_meta` | `"label\0property"` | ∅ | Unique constraint metadata |
| `vectors` | `"property\0" \| nodeID` | `float32` list | Embeddings for [vector search](#vector-search) |
| `meta` | `"node_counter"` / `"edge_counter"` | `uint64` | ID allocation counters |

### Concurrency Model

- **Reads** are fully parallel — `GetNode`, `BFS`, `Cypher`, etc. never acquire a mutex. bbolt's MVCC provides snapshot isolation.
- **Writes** are serialized per-shard by bbolt's single-writer lock.
- The `closed` flag is an `atomic.Bool` — checked by every operation without locking.
- A built-in worker pool (default 8 goroutines) dispatches concurrent queries.

### Sharding

When `ShardCount > 1`, node IDs are hash-partitioned (`nodeID % shardCount`) across separate bbolt files:

- **Edges** are co-located with their source node → `OutEdges(x)` hits **1 shard**.
- **Incoming adjacency** is stored in the target node's shard → `InEdges(x)` hits **1 shard**.
- Cross-shard edge creation uses two separate transactions (two fsyncs) instead of one.

For most use cases, `ShardCount: 1` (default) is sufficient and avoids cross-shard overhead.

</details>

## Security

The server is closed by default: it listens on `127.0.0.1:7474`, and it refuses
to start on any other address until you give it tokens (or say `-auth off`).
Using GoraphDB as a Go library is not affected; it opens no port.

<details>
<summary><b>Tokens, cluster certificates and flags</b></summary>

### Tokens

```bash
# Prints a new token once, and the token file entry for it (only a hash):
graphdb-ui -new-token my-app:write

# tokens.json: {"tokens": [{"name": "my-app", "role": "write", "sha256": "…"}]}
graphdb-ui -db ./my-data.db -addr :7474 -auth-file tokens.json \
  -tls-cert server.crt -tls-key server.key

curl https://db.example.com:7474/api/cypher -H "Authorization: Bearer $TOKEN" \
  -d '{"query": "MATCH (n) RETURN n LIMIT 10"}'
```

| Role | May do |
|---|---|
| `read` | Read queries, nodes, edges, statistics, metrics, cluster status |
| `write` | `read`, plus change data, indexes and constraints |
| `admin` | `write`, plus backups, cluster membership, snapshots, compaction, settings, and query texts (statistics, slow and running queries, which it can also stop) |

A `read` token cannot write through any Cypher endpoint: the query engine
itself refuses. Add or revoke tokens by editing the file; the change applies
within a second. Only `GET /api/health` and the console's static files need no
token. In Go:

```go
client := goraphdb.New("https://db.example.com:7474", goraphdb.WithBearerToken(token))
```

### Securing a cluster

Tokens protect the HTTP port. The Raft port needs certificates, or anyone who
reaches it could join the conversation:

```bash
graphdb-ui -new-cluster-certs ./certs -hosts node1.example,node2.example,node3.example
openssl rand -hex 32 > cluster-secret        # the same file on every node

graphdb-ui ... -raft-addr :7000 -raft-advertise node1.example:7000 \
  -auth-file tokens.json -cluster-token-file cluster-secret \
  -cluster-ca certs/ca.crt -cluster-cert certs/node1.example.crt -cluster-key certs/node1.example.key
```

Every node needs the same token file. Turning cluster certificates on or off
requires stopping all nodes: nodes with and without them cannot talk.

### Security flags

| Flag | Meaning |
|---|---|
| `-auth-file FILE` | Require a token from this file on every request |
| `-auth off` | Allow a public address without tokens. Anyone who reaches it can read and change everything |
| `-tls-cert`, `-tls-key` | Serve HTTPS. Renewed files are picked up without a restart |
| `-tls-ca FILE` | Extra CA to trust when this node calls other nodes |
| `-cluster-ca`, `-cluster-cert`, `-cluster-key` | Mutual TLS for Raft (and gRPC in WAL mode) |
| `-cluster-tls off` | Allow a public Raft address without certificates, for example inside a private network |
| `-cluster-token-file FILE` | Secret the nodes present to each other; required in a cluster with `-auth-file` |
| `-cors-origins LIST` | Other web origins that may call the API from a browser. By default only the console's own |

</details>

## Backup and restore

A backup is one compressed file with everything: data, indexes, constraints and
vectors, as of one moment. Reads and writes continue while it is made.

<details>
<summary><b>Make, schedule and restore backups</b></summary>

### Make backups

```bash
# On a schedule: checks each file after writing it, and keeps the last 7
graphdb-ui -db ./my-data.db -backup-dir /backups -backup-every 24h -backup-keep 7

# On request (admin token)
curl --fail -H "Authorization: Bearer $TOKEN" -o my.gdbackup https://db.example.com:7474/api/backup
graphdb-ui -verify-backup my.gdbackup
```

The console's **Settings** page can download one too. In a cluster, any node
answers and the backup has every write that was confirmed before the request.
With `-backup-dir`, a node backs up its own copy, so one or two nodes with it
are enough.

Keep backups on another disk or machine, and protect them like the database:
they are not encrypted.

### Restore

Restoring always creates a new database and never overwrites one. It checks
every record before the database appears.

```bash
graphdb-ui -restore my.gdbackup -db ./restored.db
```

It prints the command to start the new database. Use the `-shards` number it
shows, which is that of the original.

To rebuild a cluster, restore on one node and let the others join it empty:

```bash
graphdb-ui -restore my.gdbackup -db ./node1 -node-id node1 -raft-addr 10.0.0.1:7000 -addr 10.0.0.1:7474
graphdb-ui -db ./node1 -node-id node1 -raft-addr 10.0.0.1:7000 -addr 10.0.0.1:7474 ...
graphdb-ui -db ./node2 -node-id node2 -raft-addr 10.0.0.2:7000 -addr 10.0.0.2:7474 -join http://10.0.0.1:7474 ...
```

A backup with several shards has to become a standalone database first; then
convert it with `-migrate-to-raft`.

### Backups in Go

```go
info, err := db.Backup(ctx, w)                   // to any io.Writer
info, err := db.BackupToFile(ctx, "my.gdbackup") // and checks the file
info, err := graphdb.Restore(r, "./restored.db", graphdb.RestoreOptions{})

err := client.Backup(ctx, w) // SDK: from a running server
```

### Limits of backups

- What was written after the last backup is lost if you restore it. In a cluster, the loss of a minority of nodes needs no restore.
- Test your backups: restore one into a scratch directory now and then.
- `graphdb_backup_last_success_timestamp_seconds` and the `GoraphDBBackupOverdue` alert tell you when backups stop working. So does the console.
- There is no recovery to a point between two backups yet.

</details>

## Observability

Always on, and cheap: in our load test (16 clients) reads and writes were as
fast as before, within the noise of the measurement.

| You want to know | Look at |
|---|---|
| Is it healthy? | Console **Overview**, `GET /api/health` |
| Which statements cost the most? | Console **Queries**, `GET /api/queries/stats`. Statements that differ only in their values count as one |
| What runs now, and how do I stop it? | Console **Queries → Running**, `GET /api/queries/running`, `DELETE /api/queries/running/{id}` |
| Which queries were slow, and who sent them? | Console **Queries → Slow queries**, `GET /api/slow-queries`, the log |
| How did it change over time? | Console **Metrics**: every 5 s for an hour, every minute for a day, in memory. For longer, Prometheus |

In a cluster these are per node: add `?node=node2` to ask another one.

<details>
<summary><b>Prometheus, overload protection and logs</b></summary>

### Prometheus and Grafana

```yaml
scrape_configs:
  - job_name: goraphdb
    authorization: { credentials_file: /etc/prometheus/goraphdb-token }  # a read token
    static_configs: [{ targets: ["db.example.com:7474"] }]
```

- `deployment/monitoring/alerts.yml`: eleven alert rules, such as no leader, a replica that falls behind, or no recent backup
- `deployment/k8s/operator/config/monitoring/grafana-dashboard.json`: import it in Grafana

The most useful metrics:

| Metric | Meaning |
|---|---|
| `graphdb_query_duration_seconds{kind}` | Read and write latency (histogram) |
| `graphdb_query_errors_total`, `graphdb_slow_queries_total` | Failed and slow statements |
| `graphdb_http_requests_total{route,code}` | HTTP requests by route and status class |
| `graphdb_log_sync_duration_seconds` | How long the disk takes to make a commit durable |
| `graphdb_checkpoint_wait_seconds` | Time that writers waited for a checkpoint |
| `graphdb_storage_file_bytes`, `graphdb_storage_free_bytes` | Database size, and unused space in it |
| `graphdb_raft_has_leader`, `graphdb_raft_apply_lag` | Cluster health, and entries left to apply |
| `graphdb_waiting_reads`, `graphdb_reads_refused_total` | Reads waiting for a free slot, and refused because none got free (see below) |
| `graphdb_auth_refused_total` | Requests refused for a missing token or role |
| `graphdb_backup_last_success_timestamp_seconds` | When the newest backup was made (with `-backup-dir`) |

### Too many reads at once

Every running read takes memory and CPU, and large searches use several cores.
The server therefore executes a limited number of Cypher reads at a time. More
of them wait for their turn, and get status `503` with `Retry-After` if it does
not come in time. A refused query has not run, so it is safe to send it again.

| Flag | Meaning |
|---|---|
| `-max-reads N` | Reads that may execute at once, 0 = no limit. Default: 2 per CPU core, at least 16 |
| `-max-read-wait D` | How long a read waits for its turn. Default: `10s` |

Statements that usually take under 10 ms have as many slots again, so that
lookups do not wait behind long searches. Writes are not counted: they have their own queue, and many that wait together
share one disk sync. Clients that read their answer slowly do not block others.

### Logs

| Flag | Meaning |
|---|---|
| `-log-format json` | One JSON object per line. Default: `text` |
| `-log-level LEVEL` | `debug` (includes every request), `info`, `warn` or `error` |
| `-slow-query-ms N` | Slow-query threshold, 0 = off. Default: 100 |

The level and the threshold can also be changed while the server runs, in the
console's **Settings** or with `PUT /api/settings`. Requests that carry a W3C
`traceparent` header have its trace ID in their log lines. Membership, index,
settings and similar changes are logged with the token's name.

</details>

## Development

Examples, tests and the load test tool.

<details>
<summary><b>Show the commands</b></summary>

### Example programs

```bash
# Minimal quickstart
go run ./cmd/graphdb/

# Social network — CRUD, traversals, paths, query builder, concurrency
go run ./examples/social/

# Cypher queries
go run ./examples/cypher/

# Benchmark — 100K nodes, batch insert, index-aware Cypher performance
go run ./examples/benchmark/

# Labels, transactions, parameterized queries
go run ./examples/labels_tx/

# EXPLAIN/PROFILE — query plan inspection and profiling
go run ./examples/explain_profile/

# OPTIONAL MATCH — left-outer-join semantics
go run ./examples/optional_match/

# Data integrity — CRC32 checksums + VerifyIntegrity scan
go run ./examples/integrity/
```

### Testing

```bash
go test -v ./...
go test -race ./...        # race detector
go test -bench=. -benchmem # benchmarks
```

`TestNeo4jAnswers` needs no Neo4j: its answers are recorded in `testdata/neo4j`.
`bench/cmd/neo4j-answers` records them again after a change to `queries.json`.

### Load Test CLI (`graphdb-bench`)

A comprehensive load testing tool for single-node or cluster deployments:

```bash
# Single-node benchmark (30s, 8 writers, 16 readers)
go run ./cmd/graphdb-bench/ \
  -targets "http://127.0.0.1:7474" \
  -duration 30s -writers 8 -readers 16

# 3-node cluster benchmark (auto-detects leader for writes)
go run ./cmd/graphdb-bench/ \
  -targets "http://127.0.0.1:7474,http://127.0.0.1:7475,http://127.0.0.1:7476" \
  -duration 60s -writers 16 -readers 32

# Without secondary indexes
go run ./cmd/graphdb-bench/ \
  -targets "http://127.0.0.1:7474" \
  -duration 30s -no-indexes
```

Features:
- **Leader-aware routing** — auto-detects the cluster leader and sends all writes directly (no forwarding overhead)
- **Write operations**: CreateNode, CreateEdge, MergeNode (Cypher MERGE), UpdateNode (REST PUT)
- **Read operations**: PointRead, LabelScan, Traversal, Neighborhood, IndexedLookup
- **Replication lag probe** — measures canary write propagation to followers
- **Live progress** — real-time ops/s, p99 latency, error rate
- **Histogram-based report** — per-operation p50/p95/p99/max latency breakdown

</details>

## Roadmap

The most wanted items, without promised dates. [`TODO.md`](TODO.md) has the full list:

- Date and time values, and `CALL`, in Cypher
- A Python client
- Memories that expire, or replace older ones
- Optional indexes for text and vector search over very large graphs
- Recovery to a point between two backups
- A stream of changes for other programs
- One graph spread over several machines

## License

[Apache License 2.0](LICENSE). `internal/bbolt` is a modified copy of
[bbolt](https://github.com/etcd-io/bbolt) and keeps its [MIT license](internal/bbolt/LICENSE).
