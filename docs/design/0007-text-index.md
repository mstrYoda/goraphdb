# 0007: Optional text index

Status: postponed on December 26, 2026

## Decision

Not built for now. Before starting, a profile showed that `recall` spent most of
its time loading nodes one after another, not splitting texts. A search in one
scope now reads its nodes the way a search over a label does: in parallel, only
the properties it needs, and without keeping them. Through the Go API, top 10:

| Memories in the scope | Before | Now |
|---|---|---|
| 1,000 | 1.6 ms | 0.7 ms |
| 10,000 | 13.1 to 13.9 ms | 3.7 to 4.3 ms |
| 50,000 | 66 ms | 14 to 17 ms |

With 8 clients at once, 10,000 memories went from about 260 to 430 searches per
second.

That is more than the factor of two this index had to reach, without a new file
format, slower commits or an upgrade order for clusters. An index would still be
faster for large scopes and whole graphs. It becomes worth its cost when users
often search more than about 50,000 texts at once, or many clients search scopes of
10,000. The rest of this document is the plan for that day; its comparison
must then be made with the numbers above.

## Goal

`search.text` and `search.hybrid` stay fast when there are many texts, both for
a scope with thousands of memories and for a whole label. Queries and results do
not change. Writes stay about as fast as they are.

This is option B of design 0005, with a smaller and cheaper format than the one
measured there. The format follows two ideas of VictoriaMetrics: many IDs in one
row, and new entries that are collected first and merged in batches.

## Usage

    POST /api/indexes   {"property": "text", "type": "text"}
    db.CreateTextIndex("text")          // Go
    db.DropTextIndex("text")

The same Cypher as today then uses the index. An index covers a property name on
all nodes, like the existing property indexes. A search over several properties,
such as `search.text([m.text, m.about], $words)`, uses it if each of them has one.

## Approaches

Measured with a throwaway program: 100,000 texts of 30 words, vocabulary of
30,000 words, a laptop with a slow disk sync, two rounds of 800 commits.

| | No index | One key per word and text | Packed rows | Packed rows and a recent list |
|---|---|---|---|---|
| Extra disk space | none | 189 MB | 17 MB | 17 MB |
| Pages written per commit | 4 | 55 | 39 | 6 |
| One durable commit, p50 | 3.9 to 4.1 ms | 5.9 ms | 5.0 to 5.1 ms | 4.1 to 4.5 ms |

Search, one core, top 10, without matching the nodes and loading the results:

| Texts searched | Read the texts | Packed rows and a recent list |
|---|---|---|
| 1,000 | 0.8 ms | 0.4 to 0.5 ms |
| 10,000 | 9.5 ms | 0.6 ms |
| 100,000 | 75 to 78 ms | 1.2 to 2.3 ms |

Both ways returned the same ten results in the same order each time.

**Proposal: packed rows and a recent list.** Packing alone saves space but not
writes: a new text still changes one page for each of its words.

## Storage

One new bucket for each part, by property:

- **Words:** `property, word, first node ID` to a list of (distance to the next
  ID, count) of about 1,000 bytes.
- **Lengths:** the number of words of 1,024 neighbouring node IDs in one row.
  The score needs the length of every candidate, also of those without a match.
- **Recent:** `property, node ID` to the words of the new text and those of the
  old one. An entry here takes the place of what the other two say about a node.

A write only adds to *recent*, in the same transaction as the node. The write
that brings it to 1,000 entries also merges them; that took 25 to 39 ms. A search
reads the merged part and the whole recent list.

## Decisions

- **The merge is part of a normal write transaction**, not a background job. So
  a crash cannot leave a half-merged index, and in Raft mode all replicas merge
  at the same log entry and stay byte-identical. The price is one slower commit
  in 1,000 text writes.
- **Rarity is still counted among the matched nodes only**, as in 0005. Other
  users' data does not affect the results.
- **Same results with and without the index**, including the order of equal
  scores. The tests compare the two.
- **A `WHERE` on other properties still reads those properties** of every
  candidate, but no longer splits the texts.
- **Agents:** a database that `-mcp-stdio` or a standalone server opens gets
  indexes on `text` and `about` of its memories by itself. In a cluster an
  administrator creates them, see below.
- **Backup, restore, compaction and snapshots** need no change: the index is in
  the database file.

## Compatibility

- Creating an index is a new replicated operation. **Upgrade every node of a
  cluster before creating the first one**; that is why it is not automatic there.
- An older version would not update the index. Drop text indexes before going
  back to one.
- A database without a text index does not change.

## Risks

- The numbers are from a prototype without updates and deletes. The real gain of
  `recall` is smaller than in the table, because matching the memories of the
  scope stays. It ships only if `recall` over 10,000 memories gets at least twice
  as fast and other writes do not get slower.
- Very frequent updates of the same texts merge often. A test covers it.

## Tests

- Results equal the search without an index, with random texts, updates,
  removed properties, deleted nodes and changed vectors: standalone, sharded, Raft
- Merges at every possible point, and after a killed process
- Replicas stay byte-identical, also one that joins from a snapshot
- Backup, restore and compaction keep the index usable
- Speed of `search.text`, `recall`, text writes and other writes, before and after

## Not included

Phrases, prefixes, stemming and typing errors, as in 0005; text on relationships.
