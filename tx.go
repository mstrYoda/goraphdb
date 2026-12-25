package graphdb

import (
	"context"
	"fmt"
	"sync"
	"time"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
	"github.com/vmihailenco/msgpack/v5"
)

// Tx is a user-facing read-write transaction that groups multiple
// mutations into a single atomic unit. In single-shard mode this is
// truly atomic (one bbolt write tx). In multi-shard mode each shard
// commits independently — full distributed 2PC is a future enhancement.
//
// In Raft mode the transaction is buffered: its mutations are proposed as
// one Raft command at Commit and applied atomically on every node. Reads in
// the transaction see its own writes. Validation is repeated at commit; if
// the data changed meanwhile (deleted endpoint, unique value taken), Commit
// returns an error wrapping ErrTxConflict and nothing is applied.
//
// Usage:
//
//	tx, err := db.Begin()
//	if err != nil { ... }
//	defer tx.Rollback() // safe even after Commit
//
//	id, _ := tx.AddNode(Props{"name": "Alice"})
//	tx.AddEdge(id, otherID, "KNOWS", nil)
//	err = tx.Commit()
type Tx struct {
	db       *DB
	mu       sync.Mutex
	shardTxs map[int]*bolt.Tx // lazily opened per-shard bbolt write txs
	done     bool             // true after Commit or Rollback

	// walOps records every successful mutation in execution order. They are
	// appended to the WAL only after all shard transactions commit, so a
	// rolled-back transaction is never replicated.
	walOps []txWALOp
	// touchedNodes / addedEdges drive post-commit cache invalidation and
	// bloom filter maintenance (same as the non-transactional API).
	touchedNodes []NodeID
	addedEdges   [][2]NodeID
	// counts holds each shard's node/edge count change. It is applied to the
	// shard counters only when that shard's transaction commits, so a
	// rolled-back transaction leaves the counts (and their persisted copy)
	// untouched.
	counts map[int]*[2]int64

	// Locks held while the Tx has open bbolt write transactions.
	// holdsOrder: the DB commit-ordering lock (WAL enabled only). It is
	// taken at the first write, not at Commit, because the Tx holds bbolt
	// writer locks until Commit: a plain writer holding writeOrder and
	// waiting on such a bbolt lock would deadlock with a Tx waiting on
	// writeOrder. Consequence: in WAL mode, an open write Tx blocks all
	// other writes until it commits or rolls back, and calling the DB's
	// non-transactional write API from inside an open Tx deadlocks.
	holdsOrder bool
	// holdsGate: DB.shardGate is read-held (several shards, no WAL).
	holdsGate bool
	// swapLocked: shards whose compaction swap lock is read-held.
	swapLocked []int

	// rb buffers the transaction in Raft mode: nothing touches bbolt until
	// Commit proposes all mutations as one atomic Raft command.
	rb *raftBatch
}

// releaseLocks drops every lock acquired by shardTx. Caller holds t.mu.
func (t *Tx) releaseLocks() {
	for _, idx := range t.swapLocked {
		t.db.shards[idx].swapMu.RUnlock()
	}
	t.swapLocked = nil
	if t.holdsOrder {
		t.holdsOrder = false
		t.db.writeOrder.Unlock()
	}
	if t.holdsGate {
		t.holdsGate = false
		t.db.shardGate.RUnlock()
	}
}

// txWALOp is a mutation recorded inside a Tx, replicated on Commit.
type txWALOp struct {
	op      OpType
	payload any
}

func (t *Tx) count(shardIdx int, nodes, edges int64) {
	if t.counts == nil {
		t.counts = make(map[int]*[2]int64)
	}
	c := t.counts[shardIdx]
	if c == nil {
		c = new([2]int64)
		t.counts[shardIdx] = c
	}
	c[0] += nodes
	c[1] += edges
}

// applyCounts adds (sign 1) or removes (sign -1) a shard's count change.
func (t *Tx) applyCounts(shardIdx int, sign int64) {
	if c := t.counts[shardIdx]; c != nil {
		s := t.db.shards[shardIdx]
		s.nodeCount.Add(uint64(sign * c[0]))
		s.edgeCount.Add(uint64(sign * c[1]))
	}
}

func (t *Tx) record(op OpType, payload any, nodes ...NodeID) {
	t.walOps = append(t.walOps, txWALOp{op: op, payload: payload})
	t.touchedNodes = append(t.touchedNodes, nodes...)
}

// Begin starts a new read-write transaction.
// Only one user transaction can be active per shard at a time (bbolt limitation).
// The caller must call either Commit() or Rollback() when done.
func (db *DB) Begin() (*Tx, error) {
	return db.begin(context.Background())
}

// Begin starts a transaction whose commit uses the writer's context
// (durability, cancellation).
func (w Writer) Begin() (*Tx, error) { return w.db.begin(w.ctx) }

func (db *DB) begin(ctx context.Context) (*Tx, error) {
	if db.isClosed() {
		return nil, fmt.Errorf("graphdb: database is closed")
	}
	if err := db.writeGuard(); err != nil {
		return nil, err
	}
	if db.RaftMode() {
		// Raft mode: a buffered transaction, proposed as one command at
		// Commit. It holds no locks, so other writers are never blocked.
		return &Tx{db: db, rb: newRaftBatch(db, ctx)}, nil
	}

	tx := &Tx{
		db:       db,
		shardTxs: make(map[int]*bolt.Tx),
	}

	db.log.Debug("transaction started")
	return tx, nil
}

// shardTx returns (or lazily opens) a bbolt write transaction for the given shard index.
func (t *Tx) shardTx(shardIdx int) (*bolt.Tx, error) {
	if tx, ok := t.shardTxs[shardIdx]; ok {
		return tx, nil
	}

	if t.db.wal != nil && !t.holdsOrder {
		t.db.writeOrder.Lock()
		t.holdsOrder = true
	}
	if t.db.wal == nil && len(t.db.shards) > 1 && !t.holdsGate {
		t.db.shardGate.RLock()
		t.holdsGate = true
	}

	s := t.db.shards[shardIdx]
	s.swapMu.RLock()                // compaction must not swap the file under an open write tx
	btx, err := s.bdb().Begin(true) // writable
	if err != nil {
		s.swapMu.RUnlock()
		return nil, fmt.Errorf("graphdb: failed to begin shard tx %d: %w", shardIdx, err)
	}
	t.swapLocked = append(t.swapLocked, shardIdx)
	t.shardTxs[shardIdx] = btx
	return btx, nil
}

// shardIdxFor returns the shard index for a given node ID.
func (t *Tx) shardIdxFor(id NodeID) int {
	if len(t.db.shards) == 1 {
		return 0
	}
	return int(uint64(id) % uint64(len(t.db.shards)))
}

// Commit commits all shard transactions. After Commit, the Tx is done
// and must not be reused.
func (t *Tx) Commit() error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.done {
		return fmt.Errorf("graphdb: transaction already finished")
	}
	if t.rb != nil {
		t.done = true
		_, err := t.rb.commit()
		return err
	}

	// The node may have been demoted to follower since Begin(). Committing
	// now would create local-only writes that diverge from the new leader.
	if err := t.db.writeGuard(); err != nil {
		_ = t.rollbackLocked()
		return err
	}
	t.done = true
	// Held through the WAL append below so WAL order == commit order.
	defer t.releaseLocks()

	// Persist counters and commit each shard tx.
	var firstErr error
	committed := 0
	for idx, btx := range t.shardTxs {
		s := t.db.shards[idx]
		// Counted before persisting so the stored counts include this Tx;
		// undone if the shard's commit fails.
		t.applyCounts(idx, 1)
		if err := s.persistCounters(btx); err != nil && firstErr == nil {
			firstErr = err
		}
		start := time.Now()
		if err := btx.Commit(); err != nil {
			t.applyCounts(idx, -1)
			if firstErr == nil {
				firstErr = err
			}
		} else {
			committed++
			s.observeCommit(start, 1)
		}
	}
	t.shardTxs = nil

	// Keep derived in-memory state in sync with whatever reached disk.
	for _, id := range t.touchedNodes {
		t.db.ncache.Invalidate(id)
	}
	if t.db.edgeBloom != nil {
		for _, e := range t.addedEdges {
			t.db.edgeBloom.Add(e[0], e[1])
		}
	}

	if committed > 0 {
		t.db.bumpReadEpoch()
	}
	if firstErr != nil {
		// Multi-shard commits are not atomic: some shards may have committed.
		// We cannot know which recorded ops are durable, so nothing is
		// replicated and the caller is told explicitly.
		t.db.log.Error("transaction commit failed",
			"error", firstErr, "shards_committed", committed)
		if committed > 0 && t.db.wal != nil {
			return fmt.Errorf("graphdb: transaction partially committed (%d shard(s)) and NOT replicated: %w", committed, firstErr)
		}
		return firstErr
	}

	// WAL: replicate the transaction's mutations in execution order.
	for _, op := range t.walOps {
		if err := t.db.walAppend(op.op, op.payload); err != nil {
			return err
		}
	}
	t.db.log.Debug("transaction committed", "ops", len(t.walOps))
	return nil
}

// Rollback aborts all shard transactions. Safe to call multiple times
// and safe to call after Commit (no-op).
func (t *Tx) Rollback() error {
	t.mu.Lock()
	defer t.mu.Unlock()

	return t.rollbackLocked()
}

// rollbackLocked aborts all shard transactions. Caller must hold t.mu.
func (t *Tx) rollbackLocked() error {
	if t.done {
		return nil
	}
	t.done = true
	if t.rb != nil {
		t.rb = nil // buffered: nothing was written
		return nil
	}

	var firstErr error
	for _, btx := range t.shardTxs {
		if err := btx.Rollback(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	t.shardTxs = nil
	t.releaseLocks()

	t.db.log.Debug("transaction rolled back")
	return firstErr
}

// checkActive returns an error if the transaction is already done.
func (t *Tx) checkActive() error {
	if t.done {
		return fmt.Errorf("graphdb: transaction already finished")
	}
	return nil
}

// ---------------------------------------------------------------------------
// Node operations inside a transaction
// ---------------------------------------------------------------------------

// AddNode creates a new node within the transaction.
func (t *Tx) AddNode(props Props) (NodeID, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if err := t.checkActive(); err != nil {
		return 0, err
	}
	if t.rb != nil {
		n, err := t.rb.addNode(nil, props)
		if err != nil {
			return 0, err
		}
		return n.ID, nil
	}

	s := t.db.primaryShard()
	id := s.allocNodeID()
	shardIdx := t.shardIdxFor(id)

	btx, err := t.shardTx(shardIdx)
	if err != nil {
		return 0, err
	}

	data, err := encodeProps(props)
	if err != nil {
		return 0, fmt.Errorf("graphdb: failed to encode node properties: %w", err)
	}

	if err := btx.Bucket(bucketNodes).Put(encodeNodeID(id), data); err != nil {
		return 0, err
	}
	if err := t.db.indexNodeProps(btx, id, props); err != nil {
		return 0, err
	}
	t.count(shardIdx, 1, 0)
	t.record(OpAddNode, WALAddNode{ID: id, Props: props}, id)
	return id, nil
}

// AddNodeWithLabels creates a new node with labels within the transaction.
func (t *Tx) AddNodeWithLabels(labels []string, props Props) (NodeID, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if err := t.checkActive(); err != nil {
		return 0, err
	}
	if t.rb != nil {
		n, err := t.rb.addNode(labels, props)
		if err != nil {
			return 0, err
		}
		return n.ID, nil
	}

	s := t.db.primaryShard()
	id := s.allocNodeID()
	shardIdx := t.shardIdxFor(id)

	btx, err := t.shardTx(shardIdx)
	if err != nil {
		return 0, err
	}

	data, err := encodeProps(props)
	if err != nil {
		return 0, fmt.Errorf("graphdb: failed to encode node properties: %w", err)
	}

	if err := btx.Bucket(bucketNodes).Put(encodeNodeID(id), data); err != nil {
		return 0, err
	}
	if err := t.db.indexNodeProps(btx, id, props); err != nil {
		return 0, err
	}

	// Store labels.
	if len(labels) > 0 {
		labelData, err := msgpack.Marshal(labels)
		if err != nil {
			return 0, err
		}
		if err := btx.Bucket(bucketNodeLabels).Put(encodeNodeID(id), labelData); err != nil {
			return 0, err
		}
		idxBucket := btx.Bucket(bucketIdxNodeLabel)
		for _, label := range labels {
			if err := idxBucket.Put(encodeLabelIndexKey(label, id), nil); err != nil {
				return 0, err
			}
		}
	}

	t.count(shardIdx, 1, 0)
	t.record(OpAddNodeWithLabels, WALAddNodeWithLabels{ID: id, Labels: labels, Props: props}, id)
	return id, nil
}

// GetNode reads a node within the transaction. If the node was written in
// this transaction, the uncommitted data is visible (read-your-writes).
func (t *Tx) GetNode(id NodeID) (*Node, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if err := t.checkActive(); err != nil {
		return nil, err
	}
	if t.rb != nil {
		return t.rb.node(id)
	}

	shardIdx := t.shardIdxFor(id)

	// If we have a write tx open for this shard, read from it (sees our writes).
	if btx, ok := t.shardTxs[shardIdx]; ok {
		data := btx.Bucket(bucketNodes).Get(encodeNodeID(id))
		if data == nil {
			return nil, fmt.Errorf("graphdb: node %d not found", id)
		}
		props, err := decodeProps(data)
		if err != nil {
			return nil, err
		}
		labels := loadLabels(btx, id)
		return &Node{ID: id, Labels: labels, Props: props}, nil
	}

	// Otherwise, fall back to a normal read.
	return t.db.getNode(id)
}

// UpdateNode merges properties on an existing node within the transaction.
// A nil value removes the property.
func (t *Tx) UpdateNode(id NodeID, props Props) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if err := t.checkActive(); err != nil {
		return err
	}
	if t.rb != nil {
		return t.rb.updateNode(id, props, true)
	}

	shardIdx := t.shardIdxFor(id)
	btx, err := t.shardTx(shardIdx)
	if err != nil {
		return err
	}

	b := btx.Bucket(bucketNodes)
	key := encodeNodeID(id)
	existing := b.Get(key)
	if existing == nil {
		return fmt.Errorf("graphdb: node %d not found", id)
	}

	oldProps, err := decodeProps(existing)
	if err != nil {
		return err
	}

	if err := t.db.unindexNodeProps(btx, id, oldProps); err != nil {
		return err
	}

	if err := deleteNilVectors(btx, id, props); err != nil {
		return err
	}
	newProps := mergeProps(oldProps, props)
	data, err := encodeProps(newProps)
	if err != nil {
		return err
	}
	if err := b.Put(key, data); err != nil {
		return err
	}

	if err := t.db.indexNodeProps(btx, id, newProps); err != nil {
		return err
	}
	t.record(OpUpdateNode, WALUpdateNode{ID: id, Props: props}, id)
	return nil
}

// DeleteNode removes a node and its label/index data within the transaction.
// Note: the caller should delete connected edges separately before calling
// this. In Raft mode the node's edges are deleted with it.
func (t *Tx) DeleteNode(id NodeID) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if err := t.checkActive(); err != nil {
		return err
	}
	if t.rb != nil {
		return t.rb.deleteNode(id) // Raft mode: also deletes the node's edges
	}

	shardIdx := t.shardIdxFor(id)
	btx, err := t.shardTx(shardIdx)
	if err != nil {
		return err
	}

	b := btx.Bucket(bucketNodes)
	key := encodeNodeID(id)
	existing := b.Get(key)
	if existing == nil {
		return fmt.Errorf("graphdb: node %d not found", id)
	}

	// Remove property indexes.
	if props, err := decodeProps(existing); err == nil {
		_ = t.db.unindexNodeProps(btx, id, props)
	}

	// Remove label indexes.
	labels := loadLabels(btx, id)
	if len(labels) > 0 {
		idxBucket := btx.Bucket(bucketIdxNodeLabel)
		for _, l := range labels {
			_ = idxBucket.Delete(encodeLabelIndexKey(l, id))
		}
		_ = btx.Bucket(bucketNodeLabels).Delete(key)
	}

	if err := deleteNodeVectors(btx, id); err != nil {
		return err
	}
	if err := b.Delete(key); err != nil {
		return err
	}
	t.count(shardIdx, -1, 0)
	t.record(OpDeleteNode, WALDeleteNode{ID: id}, id)
	return nil
}

// ---------------------------------------------------------------------------
// Edge operations inside a transaction
// ---------------------------------------------------------------------------

// AddEdge creates a directed, labeled edge within the transaction.
func (t *Tx) AddEdge(from, to NodeID, label string, props Props) (EdgeID, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if err := t.checkActive(); err != nil {
		return 0, err
	}
	if t.rb != nil {
		e, err := t.rb.addEdge(from, to, label, props)
		if err != nil {
			return 0, err
		}
		return e.ID, nil
	}

	id := t.db.primaryShard().allocEdgeID()

	edge := &Edge{
		ID:    id,
		From:  from,
		To:    to,
		Label: label,
		Props: props,
	}

	srcIdx := t.shardIdxFor(from)
	dstIdx := t.shardIdxFor(to)

	srcTx, err := t.shardTx(srcIdx)
	if err != nil {
		return 0, err
	}

	edgeData, err := encodeEdge(edge)
	if err != nil {
		return 0, err
	}

	if err := srcTx.Bucket(bucketEdges).Put(encodeEdgeID(id), edgeData); err != nil {
		return 0, err
	}
	if err := srcTx.Bucket(bucketAdjOut).Put(
		encodeAdjKey(from, id), encodeAdjValue(to, label),
	); err != nil {
		return 0, err
	}
	if err := srcTx.Bucket(bucketIdxEdgeTyp).Put(
		encodeIndexKey(label, uint64(id)), nil,
	); err != nil {
		return 0, err
	}
	t.count(srcIdx, 0, 1)

	// adj_in: may be same or different shard tx.
	dstTx := srcTx
	if dstIdx != srcIdx {
		dstTx, err = t.shardTx(dstIdx)
		if err != nil {
			return 0, err
		}
	}
	if err := dstTx.Bucket(bucketAdjIn).Put(
		encodeAdjKey(to, id), encodeAdjValue(from, label),
	); err != nil {
		return 0, err
	}

	t.record(OpAddEdge, WALAddEdge{ID: id, From: from, To: to, Label: label, Props: props})
	t.addedEdges = append(t.addedEdges, [2]NodeID{from, to})
	return id, nil
}

// AddLabel adds labels to a node within the transaction.
func (t *Tx) AddLabel(id NodeID, labels ...string) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if err := t.checkActive(); err != nil {
		return err
	}
	if t.rb != nil {
		return t.rb.addLabels(id, labels)
	}
	if len(labels) == 0 {
		return nil
	}

	shardIdx := t.shardIdxFor(id)
	btx, err := t.shardTx(shardIdx)
	if err != nil {
		return err
	}

	if btx.Bucket(bucketNodes).Get(encodeNodeID(id)) == nil {
		return fmt.Errorf("graphdb: node %d not found", id)
	}

	existing := loadLabels(btx, id)
	labelSet := make(map[string]bool, len(existing))
	for _, l := range existing {
		labelSet[l] = true
	}
	var added []string
	for _, l := range labels {
		if !labelSet[l] {
			existing = append(existing, l)
			added = append(added, l)
		}
	}
	if len(added) == 0 {
		return nil
	}

	data, err := msgpack.Marshal(existing)
	if err != nil {
		return err
	}
	if err := btx.Bucket(bucketNodeLabels).Put(encodeNodeID(id), data); err != nil {
		return err
	}
	idxBucket := btx.Bucket(bucketIdxNodeLabel)
	for _, l := range added {
		if err := idxBucket.Put(encodeLabelIndexKey(l, id), nil); err != nil {
			return err
		}
	}
	t.record(OpAddLabel, WALAddLabel{ID: id, Labels: added}, id)
	return nil
}
