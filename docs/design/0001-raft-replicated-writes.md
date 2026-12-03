# Design 0001 — Raft-replicated writes

| | |
|---|---|
| Status | **Draft — for review** |
| Date | 2026-12-03 |
| Depends on | `fix/replication-stability` (steps 1–2 of the replication audit) |
| Replaces | WAL + gRPC log shipping (`wal.go`, `replication/{client,server}.go`) in cluster mode |

## 1. Problem

Today Raft (hashicorp/raft) is used **only to elect a leader**; data travels on a
separate, asynchronous pipeline (leader WAL → gRPC stream → follower applier).
Steps 1–2 fixed the bugs *inside* that pipeline. The remaining failures are
consequences of the split itself and cannot be patched locally:

| # | Failure | Root cause |
|---|---|---|
| F1 | Acknowledged writes lost on failover | A write is acked after the leader's local commit; followers may not have it yet |
| F2 | A lagging node can win the election | Raft's log holds only no-ops, so "most up-to-date log" says nothing about data |
| F3 | A partitioned old leader keeps acking writes until its lease expires, and keeps them when it rejoins | No fencing on the data path; no rollback of divergent writes |
| F4 | Commit + WAL append not atomic across a crash | Two independent durable stores (bbolt, WAL) written one after the other |
| F5 | Following a node for the first time replays its whole WAL; old terms can be replayed | Each node's WAL is its own LSN space; no global log |
| F6 | No snapshots / pruning / new-node bootstrap | Pipeline has no state-transfer mechanism |
| F7 | Commit ordering costs throughput (−55 % @ 16 writers) | Ordering is enforced by a global lock around commit + append |

## 2. Decision

**Make the Raft log the replicated write-ahead log.** Every mutation is a Raft
command. A write is acknowledged only after it is committed by a majority **and**
applied by the local state machine. Every node — including the leader — mutates
its bbolt shards *only* through the FSM.

This is the standard replicated-state-machine design and resolves F1–F6 by
construction (Raft guarantees: committed entries survive any leader change; only
nodes with all committed entries can be elected; a minority leader cannot
commit; one totally-ordered log for the whole cluster; snapshots + log
compaction + InstallSnapshot for state transfer). F7 is addressed by Raft's
built-in batching (§6).

Standalone mode (no cluster flags) is unchanged: no Raft, no WAL, direct bbolt
writes.

### Alternatives considered

* **Harden the current pipeline** (terms/epochs in LSNs, follower acks /
  semi-sync, catch-up-before-serve, fencing tokens, divergence rollback via
  snapshot resync). Every item is a piece of Raft log replication rebuilt by
  hand, with a much larger surface for subtle bugs. Rejected.
* **External consensus store (etcd)**: adds an operational dependency and a
  network hop per write; we already ship hashicorp/raft. Rejected.

## 3. Architecture

```
 client ─► HTTP / Cypher ─► DB write API (leader)
                               │ validate (read-only, optimistic)
                               │ build Command{ops…}   (IDs from reserved block)
                               ▼
                         raft.Apply(cmd) ───────────────► followers' raft logs
                               │  (majority commit)            │
                               ▼                               ▼
                         FSM.ApplyBatch                 FSM.ApplyBatch
                          (same code on every node: today's Applier,
                           extended with deterministic validation)
                               │
                               ▼
                         bbolt shards  (+ per-shard lastAppliedIndex in the same tx)
                               │
                               ▼
                    future.Response() → caller gets result / error
```

Followers keep forwarding writes to the leader over HTTP (existing `Router`).
Raft transport stays TCP (`raft.NewTCPTransport`), log/stable store stays
`raft-boltdb`.

## 4. Commands

```go
type Command struct {
    Version uint8      // format version, for rolling upgrades
    Ops     []Op       // applied atomically per shard, in order
}
type Op struct {
    Type    OpType     // existing OpType values (OpAddNode, OpUpdateNode, …)
    Payload []byte     // existing WAL payload structs (msgpack), unchanged
}
```

* Reuses the existing WAL payload structs and `OpType`s — the follower applier
  becomes the FSM with little change.
* A single-op API call (`AddNode`) is a 1-op command. `Tx.Commit` and (later) a
  whole Cypher write query are multi-op commands.
* Commands carry **concrete values only** (IDs, props). Nothing is computed from
  the clock or randomness inside the FSM. (Checked: Cypher has no
  non-deterministic functions today; `time.Now` is only used for timing.)

## 5. Determinism rules for the FSM

The FSM must produce bit-for-bit equivalent state on every node. Rules:

1. **Validation moves into the FSM.** Existence checks (edge endpoints, update
   targets) and unique-constraint checks run inside `Apply` against the state at
   that log index. If a check fails, the command is a no-op on *every* node and
   the error is returned to the caller through `future.Response()`. The leader
   may also validate up front (fast failure), but the FSM is authoritative.
2. **ID allocation: leader-reserved blocks.** The leader obtains ID ranges with a
   replicated `OpReserveIDs{Kind, Count}` command; the FSM advances the
   allocator deterministically and returns the range. The leader hands out IDs
   from its block, so the public API still returns IDs before commit
   (`Tx.AddNode` keeps its signature). On leadership change the new leader
   reserves a fresh block after a `raft.Barrier()`; unused IDs of the old block
   are simply skipped. The FSM also raises the allocator to any ID it applies
   (defence in depth, as in step 1).
3. **No map-iteration-order effects** on persisted state (audit `applyCreateUniqueConstraint`
   and friends; bbolt cursor order is deterministic, Go map order is not).
4. **Counters** (`nodeCount`, `edgeCount`, next IDs) are persisted in the same
   bbolt transaction as the data they describe.

## 6. Applying entries, durability and throughput

* Implement `raft.BatchingFSM.ApplyBatch`: a committed batch of entries is
  applied with **one bbolt write transaction per touched shard**, then one
  fsync per shard per batch. Concurrent `raft.Apply` calls are batched by Raft
  (`MaxAppendEntries`, pipelined `AppendEntries`), so N concurrent writers cost
  ~1 log fsync + 1 bbolt fsync per batch instead of N. This replaces the
  global commit-order lock and is expected to recover the throughput lost in
  step 2 (to be measured — acceptance criterion in §11).
* **Idempotent replay:** each shard stores `lastAppliedIndex` in its meta
  bucket *in the same transaction* as the applied data. On restart, Raft
  replays entries after the last snapshot; the FSM skips, per shard, entries
  with index ≤ that shard's `lastAppliedIndex`. A crash between shard commits
  of one multi-shard command is completed on replay → multi-shard commands
  become crash-atomic (they are not today).
* **Durability:** the Raft log (raft-boltdb, fsync per append batch) is the
  source of truth. bbolt shards keep `NoSync` + periodic sync by default; after
  an unclean shutdown, entries after `lastAppliedIndex` are re-applied from the
  Raft log. A bbolt file corrupted by power loss (possible with `NoSync`) is
  recovered by restoring a snapshot from the leader (§7). *(Open question Q4.)*
* **Long-running ops** (index / constraint builds on large graphs) run inside
  the FSM and stall the apply pipeline while they run. Acceptable for v1;
  later: background build + catch-up of entries applied meanwhile.

## 7. Snapshots, log compaction, joining nodes

* `FSM.Snapshot()` runs on the FSM goroutine (Apply is paused): open a read
  transaction on every shard — a cross-shard-consistent cut at the current
  index. `Persist()` streams each shard with `tx.WriteTo` (MVCC, so Apply
  continues meanwhile) into a `raft.FileSnapshotStore` (replacing today's
  `DiscardSnapshotStore`).
* `FSM.Restore()` writes the shard files, swaps them in with the existing
  compaction swap machinery (`shard.swapMu`), then reloads counters, index /
  constraint registries, node cache and bloom filter.
* Tunables: `SnapshotThreshold`, `SnapshotInterval`, `TrailingLogs`.
* **Joining:** a new empty node is added with `AddVoter` (existing API); Raft
  sends `InstallSnapshot` and then the log tail. This also fixes "far-behind
  follower can never catch up".

## 8. Reads

| Mode | Where | Guarantee | Cost |
|---|---|---|---|
| `stale` (default, today's behaviour) | any node | may lag the leader by the replication delay | none |
| `leader` | leader only | reads after `VerifyLeader()` + wait until applied index ≥ commit index (linearizable) | one round of heartbeats |

Exposed as a per-request option (HTTP header / SDK option). Follower reads stay
the default to keep read scaling. *(Open question Q1.)*

## 9. Transactions and Cypher

* `Tx` becomes a **buffered command**: operations are recorded (IDs from the
  reserved block), reads see the Tx's own writes through an in-memory overlay,
  and `Commit` submits one multi-op `Command`. The FSM validates and applies it
  atomically per shard (and crash-atomically across shards, §6).
  This also removes today's limitation that an open write Tx blocks all other
  writers in WAL mode. Isolation becomes optimistic: a conflicting concurrent
  write makes the FSM validation fail and `Commit` returns an error.
* Cypher write queries: phase 1 keeps today's semantics (each mutation is its
  own command — not atomic across a query, same as now). Later: one command per
  query. *(Open question Q2.)*

## 10. Migration and rollout

* Flag `-replication=wal|raft` (default `wal` until phase 3).
* Migrating an existing cluster: stop the cluster; on the node with the most
  recent data run `graphdb-ui -migrate-to-raft` which bootstraps a single-node
  Raft cluster whose initial FSM state is the existing shards, and immediately
  takes a snapshot. Start the other nodes **empty**; add them with `AddVoter`;
  they receive the snapshot. No mixed-mode clusters.
* Command `Version` field allows adding op types in rolling upgrades (old nodes
  reject unknown versions loudly instead of skipping).

## 11. Phases and acceptance criteria

| Phase | Scope | Done when |
|---|---|---|
| **P1** FSM + replicated writes (flagged) | Command format, FSM over the existing applier, deterministic validation, ID blocks, `ApplyBatch`, per-shard `lastAppliedIndex`, public write API → `raft.Apply` | Unit tests for determinism (same log → identical state checksum on 3 FSMs); cluster test passes in `raft` mode; **no acked write lost** in kill/partition tests; throughput at 16 writers ≥ step-2 numbers (target: ≥ original 5750 ops/s with `NoSync`) |
| **P2** Snapshots & membership | `FileSnapshotStore`, Snapshot/Restore, log compaction, join empty node | New empty node joins a cluster with data; follower wiped mid-test recovers via InstallSnapshot |
| **P3** Tx + reads + migration, remove old pipeline | Buffered `Tx`, `leader` read mode, migration command, delete WAL/gRPC shipping in cluster mode, default `raft` | Migration test from a `wal` cluster; full suite green; docs updated |
| Separate small PRs | Auth on `/api/write` (shared secret / mTLS); Tx counter fix on rollback | — |

### Test plan additions (all phases)

* **State checksum endpoint** `GET /api/cluster/checksum`: hash over the
  canonical (decoded, sorted) content of all shards + applied index. Lets tests
  assert byte-identical replicas instead of sampling nodes.
* Extend `test/cluster` with: `docker network disconnect` partitions (minority
  leader must not ack), `kill -9` under concurrent load with an acked-writes
  ledger (every acked write present on every node afterwards), rolling
  restarts, join-empty-node.

## 12. Open questions for review

| # | Question | Proposal |
|---|---|---|
| Q1 | Do we need linearizable reads in v1? | Ship `stale` (default) + `leader` mode in P3 |
| Q2 | Should a Cypher write query be atomic? | Not in P1 (same as today); one command per query later |
| Q3 | Keep the WAL file as a change-data-capture stream (e.g. for embedding/vector indexing in the AI-memory phase)? | No — expose an FSM "applied" hook / change stream off the Raft log instead |
| Q4 | bbolt sync mode under Raft | `NoSync` + periodic sync, recover via snapshot on corruption; revisit after P1 benchmarks |
| Q5 | ID block size | 1024 per reservation, configurable |
| Q6 | Write latency budget | Same-AZ target p99 < 10 ms at moderate load; measure in P1 |
| Q7 | Voter count / non-voters | 3 or 5 voters; read replicas as Raft non-voters (`AddNonvoter`) later |
