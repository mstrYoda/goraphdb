# GoraphDB

**A graph database that gives AI agents a long-term memory.** One Go program stores
what your agent learns as a graph, finds it again by words, meaning and connections,
and runs on your laptop or as a replicated cluster.

[Website](https://goraphdb.com) · [Docs](https://goraphdb.com/docs) · [How it works](https://goraphdb.com/blog/introducing-goraphdb) · [Benchmarks](docs/benchmarks/2026-12-27-group-commit.md)

![Two Claude Code sessions: the first stores a decision, the second finds it and avoids a mistake](assets/agent-memory.gif)

*Two real Claude Code sessions, with the answers shortened. The second one starts with
an empty context.*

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

**Why a graph?**

- **Memories have connections.** Each one is linked to the people, projects and things
  it is about, so an agent can ask for everything about `payments`, not only for
  similar sentences.
- **They are your data.** Memories are ordinary nodes: read them with Cypher, correct
  them in the console, link them to your own graph and back them up.
- **One query does it all.** Follow relationships, filter, and rank by words and
  meaning in a single Cypher statement.
- **It is quick.** A search in 10,000 memories takes about 4 ms on a laptop.

Not building agents? GoraphDB is also a general graph database, as a
[Go library](#quick-start) or a [server](#management-ui). In our
[benchmark](docs/benchmarks/2026-12-27-group-commit.md) it answered all 13 read queries
faster than Neo4j and used 18 MiB of memory when idle. Neo4j was faster at creating
relationships with 16 clients and in mixed traffic. All of it was measured on one laptop.

![Query editor of the management console](assets/query.png)

## Features

- **MCP server for AI agents** — long-term memory (`remember`, `recall`, `forget`) and Cypher as tools, over HTTP or as a local process
- **Text and hybrid search** — rank nodes by words (`search.text`, BM25) or by words and meaning together (`search.hybrid`), in the same query as a traversal; no index to maintain
- **Vector search** — one embedding per node and property, exact similarity ranking in Cypher (`vector.similarity.cosine`), combined with traversals and filters
- **Directed labeled graph** — nodes and edges with arbitrary JSON-like properties  
  `alice ---follows---> bob`, `server ---consumes---> queue`
- **Node labels** — first-class `:Person`, `:Movie` labels with dedicated index and Cypher support (`MATCH (n:Person)`)
- **Concurrent reads** — fully parallel BFS, DFS, Cypher, and query-builder calls via MVCC
- **50 GB+ ready** — bbolt memory-mapped storage with configurable `MmapSize`
- **Graph algorithms** — BFS, DFS, Shortest Path (unweighted & Dijkstra), All Paths, Connected Components, Topological Sort
- **Fluent query builder** — chainable Go API with filtering, pagination, and direction control
- **Secondary indexes** — O(log N) property lookups with auto-maintenance on single writes
- **Composite indexes** — multi-property indexes for fast compound lookups (`CreateCompositeIndex("city", "age")`)
- **Unique constraints** — `CreateUniqueConstraint(label, property)` enforces value uniqueness across nodes with the same label; O(1) lookup via dedicated `idx_unique` bucket; replicated to every node
- **Bloom filter for HasEdge()** — in-memory probabilistic filter (~1.5 % false positive rate, zero false negatives) avoids disk I/O when edges definitely don't exist; filled from `adj_out` after startup, in the background for large graphs; `graphdb_bloom_negatives_total` Prometheus counter tracks savings
- **Cypher query language** — reads and writes with the clauses, expressions and functions most applications use, compared with Neo4j on 1,580 statements; index-aware plans, streaming, query plan caching, `EXPLAIN`/`PROFILE` and parameters. See [Cypher Query Language](#cypher-query-language)
- **Query timeout** — `CypherContext`/`CypherWithParamsContext` accept `context.Context` for deadline-based cancellation at scan loop boundaries
- **Transactions** — `Begin`/`Commit`/`Rollback` API for multi-statement atomic operations with read-your-writes semantics
- **Authentication and TLS** — tokens with read, write and admin roles, HTTPS with certificate reload, mutual TLS between cluster nodes; refuses to listen publicly without them
- **EXPLAIN / PROFILE** — query plan tree with operator types; `PROFILE` adds per-operator row counts and wall-clock timing
- **OPTIONAL MATCH** — left-outer-join semantics for graph patterns (unmatched bindings become `nil`)
- **Fast restarts** — after a clean stop, a start reads no data up front: a 2 GB file that is not in memory answers its first query in 0.1 s. After a crash it is scanned once, in large blocks (0.9 s on a laptop SSD)
- **Byte-budgeted node cache** — sharded concurrent LRU cache with memory-based eviction (default 128 MB); predictable memory footprint regardless of node sizes
- **Data integrity** — CRC32 (Castagnoli) checksums on all node/edge data, verified on every read, with a `VerifyIntegrity()` full scan
- **Binary encoding** — MessagePack property serialization (3–5× faster, 30–50% smaller than JSON) with backward-compatible format detection
- **Structured logging** — `log/slog` integration for all write operations, errors, and lifecycle events
- **Parameterized queries** — `$param` tokens in Cypher for safe substitution and plan reuse
- **Prepared statement caching** — bounded LRU query cache (10K entries) with `PrepareCypher`/`ExecutePrepared`/`ExecutePreparedWithParams` API and server-side `/api/cypher/prepare` + `/api/cypher/execute` endpoints
- **Streaming results** — `CypherStream()` returns a lazy `RowIterator` for O(1) memory on non-sorted queries; NDJSON streaming via `POST /api/cypher/stream`
- **Observability** — query statistics per statement shape, a slow-query log, running queries that can be stopped, latency histograms, a 24-hour metrics history in memory, and Prometheus metrics with ready-made alerts and a Grafana dashboard. See [Observability](#observability)
- **Cursor pagination** — O(limit) cursor-based `ListNodes`/`ListEdges`/`ListNodesByLabel` APIs; no offset scanning. Server endpoints: `GET /api/nodes/cursor`, `GET /api/edges/cursor`
- **Batch operations** — `AddNodeBatch` / `AddEdgeBatch` for bulk loading with single-fsync transactions
- **Worker pool** — built-in goroutine pool for concurrent query execution
- **Optional sharding** — hash-based partitioning across multiple bbolt files; edges co-located with source nodes for single-shard traversals
- **Raft replication** — every write is a Raft log entry (hashicorp/raft), acknowledged once a majority stored it; acknowledged writes survive the loss of any minority of nodes, including the leader. Atomic transactions and Cypher writes, linearizable / read-your-writes / stale reads, snapshots, runtime membership changes, and `-migrate-to-raft` for existing data
- **Transparent write forwarding** — followers automatically forward writes to the leader via HTTP; clients can connect to any node
- **Health check endpoint** — `GET /api/health` returns role-aware status (leader/follower/standalone) for load balancer integration
- **Cluster status endpoint** — `GET /api/cluster` exposes node ID, role, leader ID, and cluster topology
- **Cluster dashboard** — React UI page showing per-node stats, role indicators, replication progress bars, and health status with 5-second auto-refresh; aggregator endpoint proxies to all peers
- **Graceful shutdown** — `SIGTERM`/`SIGINT` signal handler with ordered teardown: HTTP drain (10 s) → Raft stop → bbolt close; safe for Kubernetes pod termination and `Ctrl+C`
- **Backup and restore** — backups while the database is in use, checked and compressed into one file; on a schedule or on request, and restorable into a new server or cluster. See [Backup and restore](#backup-and-restore)
- **Management console** — Cypher editor with suggestions from your own schema, graph and plan views, explorer with editing, schema map, query statistics, metrics, cluster topology and settings

## Installation

```bash
go get github.com/mstrYoda/goraphdb
```

## Quick Start

```go
package main

import (
    "fmt"
    "log"

    graphdb "github.com/mstrYoda/goraphdb"
)

func main() {
    // Open (or create) a database.
    db, err := graphdb.Open("./my.db", graphdb.DefaultOptions())
    if err != nil {
        log.Fatal(err)
    }
    defer db.Close()

    // Add nodes with arbitrary properties.
    alice, _ := db.AddNode(graphdb.Props{"name": "Alice", "age": 30})
    bob, _ := db.AddNode(graphdb.Props{"name": "Bob", "age": 25})

    // Add a directed labeled edge.
    db.AddEdge(alice, bob, "follows", graphdb.Props{"since": "2024"})

    // Query neighbors.
    neighbors, _ := db.NeighborsLabeled(alice, "follows")
    for _, n := range neighbors {
        fmt.Println(n.GetString("name")) // Bob
    }

    // BFS traversal.
    results, _ := db.BFSCollect(alice, 3, graphdb.Outgoing)
    for _, r := range results {
        fmt.Printf("depth=%d  %s\n", r.Depth, r.Node.GetString("name"))
    }

    // Cypher query.
    ctx := context.Background()
    res, _ := db.Cypher(ctx, `MATCH (a {name: "Alice"})-[:follows]->(b) RETURN b.name`)
    for _, row := range res.Rows {
        fmt.Println(row["b.name"]) // Bob
    }
}
```

## Configuration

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

Use `graphdb.DefaultOptions()` for sensible defaults tuned for ~50 GB datasets.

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

## API Reference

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

### Cypher Query Language

GraphDB supports most of the [Cypher](https://neo4j.com/docs/cypher-manual/current/) query language for reading and writing, with index-aware execution and query plan caching.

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

#### Deleting nodes

`DELETE n` is an error if `n` still has relationships after the statement, as in
Neo4j. `DETACH DELETE n` deletes them too.

#### Tested against Neo4j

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

#### Supported Patterns

```go
ctx := context.Background()

// 1. All nodes
res, _ := db.Cypher(ctx, `MATCH (n) RETURN n`)

// 2. Property filter (uses index if available)
res, _ = db.Cypher(ctx, `MATCH (n {name: "Alice"}) RETURN n`)

// 3. WHERE clause
res, _ = db.Cypher(ctx, `MATCH (n) WHERE n.age > 25 RETURN n`)

// 4. Single-hop pattern match
res, _ = db.Cypher(ctx, `MATCH (a)-[:follows]->(b) RETURN a, b`)

// 5. Filtered traversal with property projection
res, _ = db.Cypher(ctx, `MATCH (a {name: "Alice"})-[:follows]->(b) RETURN b.name`)

// 6. Variable-length path (1 to 3 hops)
res, _ = db.Cypher(ctx, `MATCH (a)-[:follows*1..3]->(b) RETURN b`)

// 7. Any edge type with type() function
res, _ = db.Cypher(ctx, `MATCH (a)-[r]->(b) RETURN type(r), b`)

// 8. Label-based matching (index-backed)
res, _ = db.Cypher(ctx, `MATCH (n:Person) RETURN n`)
res, _ = db.Cypher(ctx, `MATCH (a:Person)-[:follows]->(b:Person) RETURN a, b`)

// 9. OPTIONAL MATCH — left-outer-join (nil when no match), including chains
res, _ = db.Cypher(ctx, `MATCH (n:Person) OPTIONAL MATCH (n)-[r:WROTE]->(b) RETURN n.name, b`)
res, _ = db.Cypher(ctx, `MATCH (n:Person) OPTIONAL MATCH (n)-[:WROTE]->(b)-[:IN]->(c) RETURN n.name, c`)

// 10. CASE expressions, count(DISTINCT ...), UNION [ALL] and chained WITH
res, _ = db.Cypher(ctx, `MATCH (p:Person)
    RETURN CASE WHEN p.age >= 30 THEN "30+" ELSE "under 30" END AS bucket,
           count(DISTINCT p.city) AS cities`)
res, _ = db.Cypher(ctx, `MATCH (p:Person {city: "Istanbul"}) RETURN p.name AS name
    UNION
    MATCH (p:Person {city: "Ankara"}) RETURN p.name AS name`)
res, _ = db.Cypher(ctx, `MATCH (p:Person) WITH p.city AS city
    WITH city, count(*) AS n WHERE n >= 2 RETURN city, n`)

// 11. Relationship MERGE between bound endpoints (no duplicate on rerun)
res, _ = db.Cypher(ctx, `MATCH (a:Person {name: "Alice"}), (b:Person {name: "Bob"})
    MERGE (a)-[r:KNOWS {since: 2026}]->(b) RETURN type(r)`)
```

#### Batched Writes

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

#### EXPLAIN / PROFILE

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

#### Parameterized Queries

```go
// Use $param tokens to prevent injection and enable plan caching.
res, _ := db.CypherWithParams(ctx,
    `MATCH (n {name: $name}) WHERE n.age > $minAge RETURN n`,
    map[string]any{"name": "Alice", "minAge": 25},
)
```

#### ORDER BY, LIMIT, Prepared Queries

```go
ctx := context.Background()

// ORDER BY + LIMIT — uses a min-heap for top-K efficiency
res, _ := db.Cypher(ctx, `MATCH (n) WHERE n.age > 20 RETURN n.name ORDER BY n.age DESC LIMIT 5`)

// LIMIT push-down — stops scanning early when no ORDER BY is present
res, _ = db.Cypher(ctx, `MATCH (n) RETURN n LIMIT 10`)

// Prepared queries — parse once, execute many times
pq, _ := db.PrepareCypher(`MATCH (n {name: "Alice"})-[:follows]->(b) RETURN b.name`)
res1, _ := db.ExecutePrepared(ctx, pq)
res2, _ := db.ExecutePrepared(ctx, pq) // no re-parsing

// Results
for _, row := range res.Rows {
    fmt.Println(row["n.name"], row["n.age"])
}
```

### Vector Search

Store an embedding on a node and rank nodes by similarity: over a whole label,
or only among the nodes a traversal found, such as the memories of one user.
Your application computes the embeddings with the model of its choice.

#### Store embeddings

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

#### Search in Cypher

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

#### Search over HTTP

```bash
QUERY='MATCH (u:User {id: $user})-[:HAS]->(m:Memory)
RETURN m.text AS text, vector.similarity.cosine(m.embedding, $q) AS score
ORDER BY score DESC LIMIT 3'

jq -n --arg query "$QUERY" \
  '{$query, params: {user: 1, q: [0.9, 0.2, 0.1]}}' |
  curl -s localhost:7474/api/cypher -d @-
```

#### Go API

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

#### Read and remove

```cypher
MATCH (m:Memory {text: "Prefers green tea"}) RETURN vector(m.embedding)
```

```cypher
MATCH (m:Memory {text: "Prefers green tea"}) REMOVE m.embedding
```

#### Good to know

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

### Text and Hybrid Search

Embeddings find what means the same, but can miss an exact name, error code or
product number. Words find those, but miss other wordings. `search.hybrid` ranks
by both. The examples use the memories from [Vector Search](#vector-search).

#### Words and meaning together

The memories of one user, best first:

```cypher
MATCH (u:User {id: 1})-[:HAS]->(m:Memory)
RETURN m.text, search.hybrid(m.text, $words, m.embedding, $q) AS score
ORDER BY score DESC LIMIT 10
```

#### Words only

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

#### How it ranks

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

## AI Agents (MCP)

GoraphDB speaks the [Model Context Protocol](https://modelcontextprotocol.io), so
an AI agent can use it as its long-term memory and query your graph. No plugin or
AI provider is needed.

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

### Good to know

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

## Replication

GoraphDB runs as a single-leader cluster replicated with **Raft**
([hashicorp/raft](https://github.com/hashicorp/raft)). The Raft log *is* the
replicated write-ahead log: every write is a Raft entry, acknowledged only after
a majority of nodes stored it and the leader applied it. **Acknowledged writes
survive the loss of any minority of nodes, including the leader**, and a node
can only become leader if it has every committed write. Design and rationale:
[`docs/design/0001-raft-replicated-writes.md`](docs/design/0001-raft-replicated-writes.md).

Standalone mode (no cluster flags) is unchanged: no Raft, direct bbolt writes,
optional sharding.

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

### Components

| Component | File(s) | Purpose |
|---|---|---|
| **Write path** | `raft_write.go` | In Raft mode every public write method builds a command and proposes it instead of writing bbolt directly. |
| **Atomic batches** | `raft_batch.go` | A transaction or a Cypher write query is buffered (with read-your-writes overlay) and proposed as **one** multi-op command at commit. |
| **State machine** | `raft_fsm.go`, `replication/raft_mode.go` | Applies committed entries in log order on every node; atomic per command, exactly once, deterministic. Hands results back to the proposer. |
| **Snapshots** | `raft_snapshot.go` | Snapshot = bbolt file at an applied index; restore swaps it in on new or lagging nodes. |
| **Cluster manager** | `replication/cluster.go`, `replication/election.go` | Starts Raft (TCP transport, `raft-boltdb` log and stable store in `<db>/raft`), tracks the leader and roles. |
| **Read consistency** | `replication/read_consistency.go`, `server/consistency.go` | `leader` (linearizable), `read-your-writes`, `stale`. |
| **Membership** | `replication/membership.go`, `server/membership.go` | Join / remove nodes at runtime; joining nodes get a snapshot. |
| **Write forwarding** | `replication/router.go` | Followers forward writes to the leader over HTTP; clients can talk to any node. |
| **Migration** | `raft_migrate.go` | `-migrate-to-raft` converts a standalone, sharded or WAL-mode database. |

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

### Legacy WAL mode (deprecated)

Before Raft carried the data, Raft only elected a leader and data travelled on
a separate asynchronous pipeline: leader WAL → gRPC `StreamWAL` → follower
applier. In that mode a write is acknowledged after the leader's local commit,
so **writes acknowledged but not yet shipped are lost on failover**, and a
lagging node can win an election. It is still available with
`-replication wal` (each node also needs `-grpc-addr`; peers use
`id@raft_addr@grpc_addr@http_addr`) and with the `Options.Role` /
`Options.EnableWAL` fields in the Go API, but new deployments should use Raft,
and existing ones should convert with `-migrate-to-raft` (above).

### Observability Endpoints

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
| `/api/constraints` | GET | List all unique constraints. |
| `/api/constraints` | POST | Create a unique constraint (`{"label": "...", "property": "..."}`). |
| `/api/constraints` | DELETE | Drop a unique constraint (`{"label": "...", "property": "..."}`). |

## Architecture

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

## Security

The server is closed by default: it listens on `127.0.0.1:7474`, and it refuses
to start on any other address until you give it tokens (or say `-auth off`).
Using GoraphDB as a Go library is not affected; it opens no port.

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

### Flags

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

**Upgrading:** a server that used the default `:7474` or another public address
must now be given `-auth-file` or `-auth off`. Browser apps on another origin
need `-cors-origins`.

## Backup and restore

A backup is one compressed file with everything: data, indexes, constraints and
vectors, as of one moment. Reads and writes continue while it is made.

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

### In Go

```go
info, err := db.Backup(ctx, w)                   // to any io.Writer
info, err := db.BackupToFile(ctx, "my.gdbackup") // and checks the file
info, err := graphdb.Restore(r, "./restored.db", graphdb.RestoreOptions{})

err := client.Backup(ctx, w) // SDK: from a running server
```

### Good to know

- What was written after the last backup is lost if you restore it. In a cluster, the loss of a minority of nodes needs no restore.
- Test your backups: restore one into a scratch directory now and then.
- `graphdb_backup_last_success_timestamp_seconds` and the `GoraphDBBackupOverdue` alert tell you when backups stop working. So does the console.
- There is no recovery to a point between two backups yet.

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

### Prometheus and Grafana

```yaml
scrape_configs:
  - job_name: goraphdb
    authorization: { credentials_file: /etc/prometheus/goraphdb-token }  # a read token
    static_configs: [{ targets: ["db.example.com:7474"] }]
```

- `deployment/monitoring/alerts.yml`: ten alert rules, such as no leader, a replica that falls behind, or no recent backup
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

## Management UI

GraphDB ships with a built-in web-based management console for exploring your data visually.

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

### Landing page

The marketing site lives in `landing/` (Vite + React + Tailwind, same design tokens as the console):

```bash
cd landing && npm install && npm run dev   # → http://localhost:5180
npm run build                               # static output in landing/dist
npm run deploy                              # build + deploy to goraphdb.com (Cloudflare Workers)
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

### REST API

The UI communicates through a JSON API that you can also use directly:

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

### Tech Stack

- **Frontend**: React 18, TypeScript, Vite, Tailwind CSS, [cytoscape.js](https://js.cytoscape.org/) (graph rendering), [CodeMirror](https://codemirror.net/) (query editor), [Lucide](https://lucide.dev/) (icons)
- **Backend**: Go `net/http` with the standard library router (Go 1.22+), no external web framework

## Examples

```bash
# Minimal quickstart
go run ./cmd/graphdb/

# Social network — CRUD, traversals, paths, query builder, concurrency
go run ./examples/social/

# Cypher query patterns — all 7 read patterns + ORDER BY + LIMIT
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

## Benchmarks

Latest full three-engine comparison (100k nodes / 550k edges, 4 CPUs / 4 GiB,
median of 3 rounds, 16 clients, random keys):
[`docs/benchmarks/2026-12-27-group-commit.md`](docs/benchmarks/2026-12-27-group-commit.md)
(before commits waited for returning writers:
[`2026-12-27-new-engine.md`](docs/benchmarks/2026-12-27-new-engine.md);
before the new Cypher engine:
[`2026-12-24-page-log-benchmark.md`](docs/benchmarks/2026-12-24-page-log-benchmark.md);
before the page log:
[`2026-12-23-corrected-benchmark.md`](docs/benchmarks/2026-12-23-corrected-benchmark.md);
older rounds, whose write numbers are not comparable:
[`2026-12-23-read-tail-optimizations-and-rerun.md`](docs/benchmarks/2026-12-23-read-tail-optimizations-and-rerun.md),
[`2026-12-20-strict-write-latency-group-commit.md`](docs/benchmarks/2026-12-20-strict-write-latency-group-commit.md),
[`2026-12-20-further-optimizations-and-rerun.md`](docs/benchmarks/2026-12-20-further-optimizations-and-rerun.md),
[`2026-12-20-competitor-recomparison-and-rerun.md`](docs/benchmarks/2026-12-20-competitor-recomparison-and-rerun.md)).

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

### Unit Benchmarks

Run the built-in benchmarks:

```bash
go test -bench=. -benchmem
```

Or run the 100K-node performance example:

```bash
go run ./examples/benchmark/
```

Typical results on Apple M-series:

| Operation | Throughput |
|---|---|
| AddNodeBatch (100K nodes) | ~120 ms |
| CreateIndex (100K nodes) | ~180 ms |
| FindByProperty (indexed) | < 1 ms |
| Cypher property filter (indexed, 100K) | < 1 ms |
| Cypher 1-hop traversal (indexed) | < 1 ms |
| Cypher ORDER BY + LIMIT 10 (100K) | ~60 ms |
| 1000× repeated Cypher (cached) | ~200 ms |

## Testing

```bash
go test -v ./...
go test -race ./...        # race detector
go test -bench=. -benchmem # benchmarks
```

`TestNeo4jAnswers` needs no Neo4j: its answers are recorded in `testdata/neo4j`.
`bench/cmd/neo4j-answers` records them again after a change to `queries.json`.

## Roadmap

### Phase 1 — Foundation
- [x] **Hot Backup / Restore** — consistent backup without stopping writes, scheduled or on request; restore into a new server or cluster
- [x] **Write-Ahead Log (WAL)** — append-only segmented log (64 MB segments, CRC32, msgpack) with WALReader tailing support
- [x] **Write Cypher** — `CREATE`, `MERGE` (upsert) support in the Cypher engine
- [x] **Prometheus Metrics** — atomic counters with Prometheus text exposition

### Phase 2 — Replication & Reliability
- [x] **Raft-Replicated Writes** — every mutation is a Raft log entry applied by a deterministic state machine on every node; majority-acknowledged writes ([design 0001](docs/design/0001-raft-replicated-writes.md))
- [x] **Atomic Transactions & Cypher Writes in a Cluster** — one multi-op Raft command per `Tx` or write query; all-or-nothing on every node
- [x] **Read Consistency Modes** — `leader` (linearizable), `read-your-writes`, `stale`, per request via header
- [x] **Snapshots, Membership & Migration** — log compaction, InstallSnapshot for new nodes, join/remove at runtime, `-migrate-to-raft`
- [x] ~~**Async WAL Log Shipping**~~ — WAL → gRPC → follower applier; superseded by Raft-replicated writes, kept as deprecated `-replication wal`
- [x] **Leader Election** — hashicorp/raft; only nodes with every committed write can be elected
- [x] **Query Router** — read/write routing with HTTP write forwarding from followers to leader
- [x] **Read-Only Replicas** — `writeGuard` on all public write methods, `ErrReadOnlyReplica` sentinel
- [x] **Health Check Endpoint** — `GET /api/health` with role-aware responses for load balancer routing
- [x] **Cluster Status Endpoint** — `GET /api/cluster` for topology introspection (node ID, role, leader)
- [ ] **Point-in-Time Recovery** — replay WAL from a backup snapshot to restore data to any past timestamp
- [ ] **Change Data Capture (CDC)** — streaming API for external consumers to subscribe to graph mutations in real time
- [x] **Authentication & TLS** — access tokens with roles, HTTPS, mutual TLS between nodes

### Phase 3 — Distributed Cluster
- [x] ~~**gRPC Inter-Node Protocol**~~ — `StreamWAL` RPC of the deprecated WAL mode; Raft mode uses the Raft TCP transport
- [ ] **Cluster Membership** — node discovery and health checking via gossip protocol (`hashicorp/memberlist`)
- [ ] **Shard Placement Manager** — catalog of shard→node assignments, stored in its own Raft group
- [ ] **Distributed Query Coordinator** — route Cypher queries to the correct node(s), scatter-gather for cross-shard queries, merge results
- [ ] **Distributed Edge Writes** — two-phase commit for edges that span different cluster nodes
- [ ] **Shard Rebalancing & Migration** — move shards between nodes when a node joins or leaves the cluster
- [x] **Cluster-Aware UI** — React cluster dashboard with per-node stats, role indicators, replication progress bars, health status; auto-refresh 5s; aggregator endpoint proxies to all peers

### Phase 4 — Production Hardening
- [ ] **Range Indexes** — B+tree range scans for numerical/date properties (`WHERE n.age > 25` without full scan)
- [ ] **Graph Partitioning** — smarter shard placement (METIS/Fennel) to minimize cross-shard edges
- [x] **Bloom Filters** — in-memory probabilistic filter for fast `HasEdge()` checks (~1.5% FPR, zero false negatives); filled from `adj_out` after startup; ~1 byte per edge
- [x] **Unique Constraints** — `CreateUniqueConstraint(label, property)` with O(1) lookup via `idx_unique` bucket; enforced on all write paths and inside the Raft state machine; Cypher `MERGE` uses constraints for efficient upsert
- [x] **Query Timeout & Cancellation** — context-based cancellation for long-running queries
- [x] **Graceful Shutdown** — SIGTERM/SIGINT handler with ordered teardown: HTTP drain (10s) → Raft stop → bbolt close
- [x] **WAL Group Commit** — batched fsync with background goroutine (2ms interval); eliminates per-write serialization bottleneck
- [x] **Cypher SET/DELETE** — `MATCH...SET`, `MATCH...DELETE`, `MERGE ON CREATE SET / ON MATCH SET`
- [ ] **Connection Pooling & Rate Limiting** — protect against runaway queries in multi-tenant setups

### Phase 5 — Testing & Benchmarks
- [x] **Load Test CLI (`graphdb-bench`)** — multi-operation benchmark with leader-aware routing, replication lag probe, histogram reporting

## License

[Apache License 2.0](LICENSE). `internal/bbolt` is a modified copy of
[bbolt](https://github.com/etcd-io/bbolt) and keeps its [MIT license](internal/bbolt/LICENSE).
