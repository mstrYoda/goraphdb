# Design 0001 — Raft-replicated writes

| | |
|---|---|
| Status | **Implemented** P1–P4 (decisions recorded 2026-12-04, see §12; implementation notes in §13) |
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

* **Raft mode uses a single bbolt file (`ShardCount = 1`).** All writes go
  through the one FSM goroutine, so shards would add no write concurrency —
  but they would break atomicity: a batch touching two shard files is two
  commits, and a crash between them leaves one file ahead. Replaying the entry
  then re-validates it against state that already contains *later* entries and
  can reach a different decision (silent divergence). Standalone mode keeps
  multi-shard support. Multi-shard clusters, if ever needed, require a redo
  journal (other shards' write-sets committed into shard 0 first).
* Implement `raft.BatchingFSM.ApplyBatch`: a committed batch of entries is
  applied in **one bbolt write transaction** (one fsync per batch).
  Concurrent `raft.Apply` calls are batched by Raft (`MaxAppendEntries`,
  pipelined `AppendEntries`), so N concurrent writers cost ~1 log fsync +
  1 bbolt fsync per batch instead of N. This replaces the global
  commit-order lock and is expected to recover the throughput lost in step 2
  (to be measured — acceptance criterion in §11).
* **Idempotent replay:** the applied Raft index is stored in the meta bucket
  *in the same transaction* as the batch's data (and counters). On restart,
  Raft re-delivers entries after its last snapshot; the FSM skips every entry
  with index ≤ the stored applied index. Data and applied index can never
  disagree, so replay is exact.
* **Durability** has two independent knobs (§6.1). The Raft log (raft-boltdb,
  fsync per append batch) is always durable; after an unclean shutdown, entries
  after each shard's `lastAppliedIndex` are re-applied from it.
* **Long-running ops** (index / constraint builds on large graphs) run inside
  the FSM and stall the apply pipeline while they run. Acceptable for v1;
  later: background build + catch-up of entries applied meanwhile.

### 6.1 Durability options

| Knob | Scope | Values | Default |
|---|---|---|---|
| **Storage sync** | cluster setting (`-storage-sync`) | `sync`: bbolt fsync per applied batch · `nosync`: OS page cache + periodic sync | **`sync`** |
| **Write durability** | per request (HTTP header `X-Graphdb-Write-Durability`, SDK option) with a cluster default (`-write-durability`) | `majority`: ack after majority commit + local apply · `async`: ack once the leader accepted the command for replication | **`majority`** |

* `nosync` trades crash safety for throughput: after a power loss the node's
  bbolt file may be corrupt (bbolt can persist its meta page before the data
  pages it points to) and the node must be rebuilt from a snapshot (§7). Data
  is not lost cluster-wide as long as a majority stays healthy. Intended for
  bulk loads and benchmarks.
* `async` writes may be lost if the leader fails before replicating them, and
  their result is not reported synchronously: FSM validation failures (unique
  constraint, missing endpoint) only surface in logs/metrics. IDs are still
  returned (they come from the leader's reserved block, §5).
* Storage sync cannot be chosen per query: the FSM applies a whole committed
  batch — writes from many clients — in one bbolt transaction, so one fsync
  covers all of them.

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
* Until P3, log compaction is disabled (huge `SnapshotThreshold` /
  `TrailingLogs`): the FSM state is persistent in bbolt, so a restarting node
  only needs the log after its stored applied index, and lagging nodes are
  served from the full log.

## 8. Read consistency

| Mode | Where it is served | Guarantee | Cost |
|---|---|---|---|
| **`leader`** (default) | leader; followers forward the read via the `Router` | linearizable: `VerifyLeader()` + wait until applied index ≥ commit index | all such reads load the leader; +1 heartbeat round trip |
| `read-your-writes` | any node | sees every write this client made: each write response carries its Raft index; reads send it back (`X-Graphdb-Min-Index`) and the serving node waits until it has applied that index (bounded wait, then error) | usually a few ms wait on followers; reads scale out |
| `stale` (explicit opt-in) | any node | may lag the leader by the replication delay | none |

Chosen per request (HTTP header `X-Graphdb-Read-Consistency`, SDK option) with
a cluster default (`-read-consistency`, default `leader`). The SDK tracks the
highest index returned by its writes and attaches it automatically in
`read-your-writes` mode.

## 9. Atomic writes: transactions and Cypher

**Requirement: every write request is atomic** — all of its mutations are
applied, or none.

* `Tx` becomes a **buffered command**: operations are recorded (IDs from the
  reserved block), reads see the Tx's own writes through an in-memory overlay,
  and `Commit` submits one multi-op `Command`. The FSM validates and applies it
  atomically per shard, and crash-atomically across shards (§6). This also
  removes today's limitation that an open write Tx blocks all other writers in
  WAL mode. Isolation is optimistic: if a concurrent write invalidates the Tx
  (e.g. a unique-constraint clash or a deleted endpoint), FSM validation fails
  and `Commit` returns an error without applying anything.
* **Cypher write queries** run on the same machinery: the executor writes into
  a query-scoped buffered Tx (so `MATCH` after `CREATE` in the same query sees
  the new data) and submits one `Command` at the end. A failure anywhere in the
  query applies nothing. Today a query like
  `CREATE (a)-[:KNOWS]->(b)` is three independent writes and can leave `a`
  behind on failure.
* Single-call API writes (`AddNode`, …) are 1-op commands, atomic trivially.
* FSM validation of a multi-op command is all-or-nothing and happens
  **before any mutation**: ops are validated against the current state plus an
  overlay of the command's earlier ops; if any op fails, the command applies
  nothing on every node and its error is returned to the caller. Validating
  first is required because one bbolt transaction carries a whole batch of
  commands from many clients (§6) and bbolt has no savepoints — rolling back
  would discard the other commands too. A failure *during* mutation after
  successful validation (I/O error) is fatal for the node: it stops applying
  and is rebuilt from a snapshot, since continuing would diverge it.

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
| **P1** FSM + replicated writes (flagged `-replication=raft`) | Command format, FSM over the existing applier, deterministic validation, ID blocks, `ApplyBatch`, per-shard `lastAppliedIndex`, public single-op write API → `raft.Apply`, storage sync + write durability options (§6.1), state checksum endpoint | Determinism tests (same log → identical checksum on 3 FSMs); cluster test passes in `raft` mode; **no acked `majority` write lost** in kill/partition tests; throughput at 16 writers with `sync` ≥ step-2 numbers |
| **P2** Atomic writes + read consistency | Buffered `Tx`, atomic Cypher write queries (§9), read modes `leader` / `read-your-writes` / `stale` (§8) with index tokens in HTTP + SDK | A query/Tx failing midway leaves no trace on any node; `leader` reads linearizable under failover tests; RYW verified against followers |
| **P3** Snapshots & membership | `FileSnapshotStore`, Snapshot/Restore, log compaction, join empty node, rebuild after `nosync` corruption | New empty node joins a cluster with data; wiped follower recovers via InstallSnapshot |
| **P4** Migration, remove old pipeline | `-migrate-to-raft`, delete WAL/gRPC shipping in cluster mode, default `raft`, docs | Migration test from a `wal` cluster; full suite green |
| Separate small PRs | Auth on `/api/write` (shared secret / mTLS); Tx counter fix on rollback | — |

### Test plan additions (all phases)

* **State checksum endpoint** `GET /api/cluster/checksum`: hash over the
  canonical (decoded, sorted) content of all shards + applied index. Lets tests
  assert byte-identical replicas instead of sampling nodes.
* Extend `test/cluster` with: `docker network disconnect` partitions (minority
  leader must not ack), `kill -9` under concurrent load with an acked-writes
  ledger (every acked write present on every node afterwards), rolling
  restarts, join-empty-node.

## 12. Decisions

| # | Question | Decision (2026-12-04) |
|---|---|---|
| Q1 | Read consistency | Options `leader`, `read-your-writes`, `stale`; **default `leader`** (§8) |
| Q2 | Atomicity of multi-mutation requests | **Every write request is atomic**: Tx and Cypher write queries are one command each (§9, P2) |
| Q3 | Change stream (CDC) for downstream consumers (search/vector indexes, caches, audit) | Generic, not AI-specific; served **from the Raft log** via an FSM "applied" hook. The WAL file is removed in cluster mode |
| Q4 | Storage sync | **`sync` by default**; `nosync` available as a cluster setting. Per-request durability is the write-durability option (`majority` default, `async`) (§6.1) |
| Q8 | Shards in Raft mode | **Single bbolt file** (`ShardCount = 1`) for exact, atomic apply + replay; standalone keeps multi-shard (§6) |

Still open (decide during P1 with measurements):

| # | Question | Proposal |
|---|---|---|
| Q5 | ID block size | 1024 per reservation, configurable |
| Q6 | Write latency budget | Same-AZ target p99 < 10 ms at moderate load |
| Q7 | Voter count / read replicas | 3 or 5 voters; read replicas as Raft non-voters (`AddNonvoter`) later |

## 13. Implementation notes (P2–P4)

* **P2 atomic writes.** A Tx / Cypher write query is a `raftBatch`: ops are
  recorded with IDs from the reserved block and proposed as one multi-op
  command. Instead of validate-then-mutate (§9), the FSM relies on bbolt
  rollback: a batch whose transaction fails is re-applied one command per
  transaction, so only the failing command is dropped — same outcome, less
  code. Commit errors from a rejected multi-op command wrap `ErrTxConflict`.
* **P2 reads.** Read index = commit index once a barrier of the current term
  has been applied (`leaderBarrier`), else the last log index; then
  `VerifyLeader` and a term re-check. The FSM records the last index it was
  handed (`raft.AppliedIndex` only means "dispatched"); entries the FSM never
  sees (no-op, barrier) are resolved to the last command/configuration entry
  at or below the target, or to the snapshot.
* **P3.** Snapshot = header (magic, applied index) + `bbolt.Tx.WriteTo`.
  Start-up skips restoring the latest snapshot when the local file's applied
  index already covers it (`NoSnapshotRestoreOnStart`), and restores it when
  the file is older (nosync crash). An unreadable file is moved aside and
  rebuilt; `-raft-rebuild` forces it. Member HTTP addresses are replicated
  (`OpSetClusterPeer`) so forwarding works for nodes added at runtime.
* **P4.** `MigrateToRaft` copies schema, nodes and edges (original IDs) into
  one file and marks it migrated; `FinishMigration` bootstraps a one-member
  cluster and snapshots with `TrailingLogs = 0`, so later members can only be
  served the data as a snapshot. A cluster refuses to start on data written
  outside Raft. `raft` is the default; `wal` remains as a deprecated mode for
  one release so existing clusters can run and be migrated — deleting the WAL
  shipping code is a follow-up once users have migrated (the k8s operator
  still pins `-replication wal` until it supports `-join`).
