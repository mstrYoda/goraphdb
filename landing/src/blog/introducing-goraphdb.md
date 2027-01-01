An AI coding agent can read a whole codebase in a minute. Then the session ends, and it
forgets why you made every decision it just learned about. The next session repeats the
same mistakes.

GoraphDB is an open-source graph database, written in Go, that gives agents a memory
that lasts. This post explains what it does, how the memory works, how fast it is
compared with Neo4j and Apache AGE, and what we did to get there. It also says where it
loses.

## What the agent does with it

<video controls muted playsinline preload="none" poster="/agent-memory.jpg" aria-label="Two Claude Code sessions: the first stores a decision, the second finds it again"><source src="/agent-memory.mp4" type="video/mp4"></video>

These are two real Claude Code sessions, with the answers shortened. In the first one we
mention a decision:

> From now on we retry a failed payment only once. The bank blocks a card after 3 failed
> attempts.

The agent stores it. The second session starts with an empty context, and we ask for
exactly the wrong thing: *"Some payments fail. Should I retry them 5 times?"* The agent
looks in its memory, finds the decision and says no, because customers' cards would be
blocked.

Setting this up takes two commands:

```bash
go install github.com/mstrYoda/goraphdb/cmd/graphdb-ui@latest

claude mcp add memory -- graphdb-ui -mcp-stdio -db "$HOME/agent-memory"
```

There is no API key, no embedding model and no server to run. Claude Code starts the
database itself.

## How the memory works

GoraphDB speaks the [Model Context Protocol](https://modelcontextprotocol.io) (MCP),
which is how agents use outside tools. Three tools are the memory: `remember`, `recall`
and `forget`. Three more, `get_schema`, `query` and `write`, let the agent explore and
change the rest of your graph.

### Storing a fact

`remember` takes one sentence and the things it is about:

```json
{
  "text": "A failed payment is retried only once, because the bank blocks a card after 3 failed attempts.",
  "about": ["payments", "payment retry policy"]
}
```

It becomes a small piece of graph:

```
(:MemoryScope)-[:HAS]->(:Memory)-[:ABOUT]->(:MemoryEntity)
```

- **The scope** keeps projects or users apart.
- **The entities** connect memories. Everything about `payments` hangs on the same node,
  whichever session stored it.
- **The memory's ID is made from its scope and text.** An agent that repeats a call, or
  ten agents that store the same fact at once, still create it only once.

### Finding it again

`recall` starts at the scope, follows the relationships to its memories, and ranks them
with BM25, the formula many search engines use. Rare words count more than common ones.
How rare a word is, is counted only inside that scope, so one project never changes the
results of another.

Words alone miss a memory that says the same thing differently. If your agent has an
embedding model, it can pass a vector too. GoraphDB then makes two rankings, one by words
and one by meaning, and combines them by position (reciprocal rank fusion).

All of this is ordinary Cypher, the query language you may know from Neo4j. `recall`
runs a query much like this one, and you can write your own:

```cypher
MATCH (s:MemoryScope {name: $scope})-[:HAS]->(m:Memory)
RETURN m.text, search.text(m.text, $words) AS score
ORDER BY score DESC LIMIT 10
```

**Why not only a vector database?** Because memories are not separate notes. You can ask
what the agent knows about a service, link memories to your own users and orders, fix a
wrong one in the console, and back everything up as one file.

### What it does not do

- Without embeddings, "run" does not find "running".
- Memories do not expire, and a new fact does not replace an old one by itself.
- Scopes are not access control. Give people who must not see each other's memories
  separate databases.

## What else is in it

| Part | What you get |
|---|---|
| **Query** | Cypher with variable-length paths, aggregation, `MERGE`, subqueries, `EXPLAIN` and `PROFILE` |
| **Search** | Words, vectors, or both, in the same query as a traversal |
| **Run it** | As a Go library, a local process or a server |
| **Stay up** | Raft replication: a confirmed write survives the loss of a minority of nodes |
| **Operate it** | Access tokens with roles, TLS, online backups, Prometheus metrics, a web console |

We compared our Cypher with Neo4j's on 1,580 statements. Except for a few documented
differences, the answers are the same, and the comparison runs with every test. `CALL`,
`LOAD CSV` and date values are still missing.

## Benchmarks

The setup: 110,000 nodes and 550,000 relationships, 4 CPUs and 4 GiB of memory for each
database, random keys, every write synced to disk, median of three rounds. Everything ran
on one laptop, so treat the numbers as a comparison, not as a promise.

**Queries per second with 16 clients**

| Query | GoraphDB | Neo4j 5.26 | Apache AGE 1.7 |
|---|---:|---:|---:|
| Find a person by name | **42,570** | 26,148 | 37,842 |
| One hop | **38,606** | 24,592 | 16,836 |
| Two hops | **31,487** | 17,308 | 12* |
| Three hops | **24,144** | 13,109 | 9* |
| First 20 of a label | 36,265 | 19,685 | **41,146** |
| Sort 100,000 without an index | **962** | 330 | 22 |
| Create a node | **12,778** | 10,024 | 11,522 |
| Change a property | **8,854** | 8,423 | 1,582 |
| Create a relationship | 5,577 | **8,064** | 711 |
| Mixed traffic: reads | 11,713 | **14,951** | not comparable |

\* From a separate, longer run.

- **Reads:** ahead of Neo4j on all 13 queries we test, by 1.5 to 2.9 times, and ahead of
  AGE on 10.
- **Memory:** 18 MiB when idle and 399 MiB after the test. Neo4j used 2.3 and 2.5 GiB.
- **Where we lose:** creating relationships with many clients, and mixed traffic. AGE is
  faster at simple scans. The lead on changing a property is within the noise.

The [full report](https://github.com/mstrYoda/goraphdb/blob/main/docs/benchmarks/2026-12-27-group-commit.md)
has every query, the latencies and each round, and the
[benchmark tools](https://github.com/mstrYoda/goraphdb/tree/main/bench) are in the
repository.

## How we made it fast

In our first benchmark, on December 16, finding one person by name took 114 ms. Neo4j
needed 0.23 ms. Eleven days later we measured the table above. These are the changes
that mattered most.

### 1. Ask the index first

The planner loaded all 100,000 people, and only then looked for the right name. Asking
the index first brought 114 ms down to 0.09 ms. Most slow reads had the same kind of
cause: work that nobody needed. A `LIMIT 20` now stops after 20 rows, and "top 10" keeps
ten rows instead of sorting everything.

### 2. Sync once per commit

GoraphDB stores its data with [bbolt](https://github.com/etcd-io/bbolt), which waits for
the disk twice on every commit: once for the data and once for the page that makes it
valid. Skipping one of them is not safe. In our simulation, all 40 power cuts left a
corrupt or outdated file.

So we forked bbolt and added a log. A commit writes its changed pages there and syncs
once. The database file catches up in the background. Write latency with one client fell
from 1.3–4.0 ms to about 0.7 ms, which is level with Neo4j.

### 3. Don't trust a short timer

To share one sync between several writers, we waited 0.3 ms for more of them to arrive.
Inside a container, that 0.3 ms timer took 1.3 to 3.4 ms, on every commit. Without it,
single writes were four times faster.

### 4. Then wait again, but only when it pays

With 16 clients, only about 8 writes shared a sync. The clients had split into two
halves that took turns, so everyone waited for two syncs.

Now each commit counts how many of its writers come straight back. If most do, the next
commit waits for them, for at most 0.5 ms. About 13 of 16 writes share a sync, and
changing a property got 27% faster. Clients that pause between writes are not made to
wait.

### 5. Read only what a search needs

A text search over 100,000 nodes allocated 167 MB. We suspected Go's garbage collector,
so we practically turned it off. Nearly nothing got faster. The waste was our own: every
candidate was loaded in full, to return ten of them. Reading only the needed properties
cut the time from 102 ms to 13 ms.

The same idea replaced a planned text index. Agents mostly search one scope, and reading
it in parallel made `recall` over 10,000 memories more than three times faster, with no
new file format and no slower writes.

**The lesson from all five:** profile first. Our first guess was often wrong.

## How we know it keeps your data

Speed is worth little if the data is wrong, so we spent at least as much time on this:

- **Crashes:** thousands of simulated power cuts, and 77 forced kills of the real server
  during writes. No confirmed write was lost.
- **Backups:** we flipped single bits in backup files 270,068 times. No backup with
  changed contents was accepted.
- **Clusters:** tests stop the leader during writes and compare all nodes afterwards.
- **Answers:** comparing with Neo4j showed that our old query engine answered about 150 of
  the statements wrongly. We replaced the engine.

## Should you use it?

**It fits well** if you want memory for AI agents, a graph inside a Go program, or many
fast reads across a few hops without running a large system.

**Choose something else** if one graph has to be spread over many machines, if you write
relationships heavily all the time, or if you need Neo4j's graph algorithm library. The
largest graph we have tested had 1.1 million nodes and 5.5 million relationships.

GoraphDB is young. Try it, break it, and [tell us what
happened](https://github.com/mstrYoda/goraphdb/issues). It is open source under the
Apache License 2.0.
