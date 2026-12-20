package graphdb

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/vmihailenco/msgpack/v5"
	bolt "go.etcd.io/bbolt"
)

// appliedLSNPersistInterval is the minimum number of LSNs the watermark must
// advance before we spend a bbolt write transaction persisting it to disk.
// This bounds the persistence overhead to one meta-bucket write per N entries
// while still guaranteeing that at most N entries are re-applied on restart.
const appliedLSNPersistInterval = 256

// ---------------------------------------------------------------------------
// WAL Applier — replays committed mutations on a follower replica.
//
// The applier takes WAL entries (received via log shipping from the leader)
// and applies them directly to the follower's bbolt shards, bypassing the
// public write API (which is blocked by writeGuard on followers).
//
// Architecture:
//
//	Leader                          Follower
//	┌─────────┐    gRPC stream     ┌──────────────────────┐
//	│   WAL   │ ──────────────────►│  Applier.Apply(entry) │
//	│ segment │                    │      │                │
//	│  files  │                    │      ▼                │
//	└─────────┘                    │  applyAddNode()       │
//	                               │  applyAddEdge()       │
//	                               │  applyDeleteNode()    │
//	                               │  ...                  │
//	                               │      │                │
//	                               │      ▼                │
//	                               │  bbolt shards         │
//	                               │  (same layout)        │
//	                               └──────────────────────┘
//
// Key properties:
//   - Deterministic replay: uses the exact IDs from the leader (no re-allocation)
//   - Idempotent: applying the same entry twice is safe (put is a no-op if same data)
//   - Sequential: entries must be applied in LSN order
//   - The applier tracks the last applied LSN so followers can resume after restart
//
// Thread safety:
//   - The Applier itself is NOT safe for concurrent Apply() calls.
//   - It is designed to be called from a single goroutine (the apply loop).
//   - Read queries can run concurrently on the follower via bbolt's MVCC.
// ---------------------------------------------------------------------------

// Applier replays WAL entries on a follower's local database.
type Applier struct {
	db         *DB
	appliedLSN atomic.Uint64 // last successfully applied LSN

	// persistMu guards lastPersisted and serializes meta-bucket writes so
	// concurrent worker goroutines don't issue redundant bbolt write txs.
	persistMu     sync.Mutex
	lastPersisted uint64 // highest LSN flushed to the meta bucket

	// replayCeiling is the highest LSN that may already have been applied
	// even though the persisted watermark is lower. The watermark is only
	// flushed every appliedLSNPersistInterval entries, so after a crash up
	// to that many entries are re-applied. Re-applying an op whose target a
	// later (already applied) op deleted fails with errMissingTarget; within
	// this window that is expected and safely treated as a no-op. Beyond it
	// a missing target means real divergence and stays an error.
	replayCeiling atomic.Uint64

	// source identifies whose WAL the watermark refers to (the leader's node
	// ID in cluster mode, "" for the legacy single watermark). Every node's
	// WAL is its own LSN space, so a watermark is only meaningful together
	// with its source. Guarded by persistMu.
	source string
}

// errMissingTarget marks an apply failure caused by the target node/edge not
// existing. See Applier.replayCeiling.
var errMissingTarget = errors.New("target does not exist")

// NewApplier creates an Applier for the given database.
// The database should be opened in follower mode (Role: "follower").
// It loads the persisted applied LSN from the meta bucket so a restarted
// follower resumes replication instead of re-applying the entire WAL.
func NewApplier(db *DB) *Applier {
	a := &Applier{db: db}
	a.loadAppliedLSN()
	return a
}

// appliedLSNKey returns the meta key holding the watermark for a source.
func appliedLSNKey(source string) []byte {
	if source == "" {
		return metaAppliedLSN
	}
	return append(append([]byte{}, metaAppliedLSN...), ":"+source...)
}

// loadAppliedLSN reads the persisted applied LSN of the current source from
// the primary shard's meta bucket. Missing key (fresh follower) yields 0.
func (a *Applier) loadAppliedLSN() {
	a.persistMu.Lock()
	defer a.persistMu.Unlock()
	a.loadAppliedLSNLocked()
}

func (a *Applier) loadAppliedLSNLocked() {
	var lsn uint64
	key := appliedLSNKey(a.source)
	_ = a.db.primaryShard().view(func(tx *bolt.Tx) error {
		if v := tx.Bucket(bucketMeta).Get(key); v != nil {
			lsn = decodeUint64(v)
		}
		return nil
	})
	a.appliedLSN.Store(lsn)
	a.replayCeiling.Store(lsn + appliedLSNPersistInterval)
	a.lastPersisted = lsn
}

// SwitchSource points the applier at a different leader's WAL. The current
// watermark is persisted under the old source, and the watermark previously
// reached for the new source (0 if never followed) is restored, so that:
//   - a restarted follower resumes where it stopped instead of replaying the
//     leader's whole WAL from LSN 1 over its existing data, and
//   - when leadership returns to a node we followed before, we do not replay
//     its old history over newer writes made under other leaders.
//
// Must not be called while entries are being applied.
func (a *Applier) SwitchSource(source string) {
	a.persistMu.Lock()
	defer a.persistMu.Unlock()
	if source == a.source {
		return
	}
	a.persistAppliedLSNLocked(a.appliedLSN.Load())
	a.source = source
	a.loadAppliedLSNLocked()
}

// Source returns the identifier of the WAL the watermark refers to.
func (a *Applier) Source() string {
	a.persistMu.Lock()
	defer a.persistMu.Unlock()
	return a.source
}

// AppliedLSN returns the last successfully applied LSN.
func (a *Applier) AppliedLSN() uint64 {
	return a.appliedLSN.Load()
}

// ResetLSN resets the applied LSN back to zero and persists the reset.
// This is called when the follower switches to a new leader whose WAL
// starts from LSN 1 (different LSN space than the previous leader).
func (a *Applier) ResetLSN() {
	a.appliedLSN.Store(0)
	// A new LSN space: nothing in it can have been applied before.
	a.replayCeiling.Store(0)
	a.persistMu.Lock()
	defer a.persistMu.Unlock()
	a.persistAppliedLSNLocked(0)
}

// Apply replays a single WAL entry on the follower's database (sequential).
// Entries must be applied in LSN order. Returns an error if the entry
// cannot be applied (e.g., corrupted payload). Skips entries that have
// already been applied (LSN <= appliedLSN).
func (a *Applier) Apply(entry *WALEntry) error {
	// Skip already-applied entries (idempotency).
	if entry.LSN <= a.appliedLSN.Load() {
		return nil
	}

	if err := a.applyOp(entry); err != nil {
		return err
	}

	a.appliedLSN.Store(entry.LSN)
	return nil
}

// ApplyOp executes a single WAL entry without LSN tracking.
// This is designed for the concurrent pipeline in the replication client:
// multiple goroutines call ApplyOp() concurrently, and bbolt Batch()
// groups their writes into a single fsync. The caller is responsible for
// tracking applied LSNs (see lsnTracker in client.go).
//
// Thread safety: safe for concurrent use — each applyXxx method uses
// writeUpdate → bbolt Batch() which handles synchronization internally.
func (a *Applier) ApplyOp(entry *WALEntry) error {
	return a.applyOp(entry)
}

// SetAppliedLSN sets the contiguous applied LSN. Called by the client's
// LSN tracker when all entries up to lsn have been applied. The watermark is
// monotonic: a smaller value is ignored (workers may report out-of-order
// contiguous watermarks). The value is persisted to disk periodically
// (every appliedLSNPersistInterval entries) so a restart re-applies at most
// that many entries.
func (a *Applier) SetAppliedLSN(lsn uint64) {
	// Monotonic CAS: never regress the in-memory watermark. The replication
	// client calls this from multiple workers that may finish out of order.
	for {
		cur := a.appliedLSN.Load()
		if lsn <= cur {
			return
		}
		if a.appliedLSN.CompareAndSwap(cur, lsn) {
			break
		}
	}
	a.maybePersistAppliedLSN(lsn)
}

// PersistAppliedLSN flushes the current applied LSN to the meta bucket.
// Call this on graceful shutdown so a restart resumes exactly where the
// follower left off.
func (a *Applier) PersistAppliedLSN() {
	lsn := a.appliedLSN.Load()
	a.persistMu.Lock()
	defer a.persistMu.Unlock()
	a.persistAppliedLSNLocked(lsn)
}

// maybePersistAppliedLSN persists the watermark to disk only when it has
// advanced by at least appliedLSNPersistInterval since the last persist,
// bounding meta-bucket write traffic under high throughput.
func (a *Applier) maybePersistAppliedLSN(lsn uint64) {
	a.persistMu.Lock()
	defer a.persistMu.Unlock()
	if lsn <= a.lastPersisted || lsn-a.lastPersisted < appliedLSNPersistInterval {
		return
	}
	a.persistAppliedLSNLocked(lsn)
}

// persistAppliedLSNLocked writes lsn to the primary shard's meta bucket.
// Caller must hold a.persistMu.
func (a *Applier) persistAppliedLSNLocked(lsn uint64) {
	key := appliedLSNKey(a.source)
	err := a.db.primaryShard().writeUpdateSingle(context.Background(), func(tx *bolt.Tx) error {
		return tx.Bucket(bucketMeta).Put(key, encodeUint64(lsn))
	})
	if err != nil {
		// Leave lastPersisted unchanged so the next call retries; the
		// replay window (replayCeiling) assumes it reflects what is on disk.
		a.db.log.Warn("applier: failed to persist applied LSN", "lsn", lsn, "error", err)
		return
	}
	a.lastPersisted = lsn
}

// nodeWritten must be called after a replicated mutation of node id
// commits. It keeps the follower's derived in-memory state consistent with
// disk: the ID allocator (so a promoted follower never re-issues an ID) and
// the hot-node cache (so reads don't serve stale or deleted nodes).
func (a *Applier) nodeWritten(id NodeID) {
	a.db.primaryShard().observeNodeID(id)
	a.db.ncache.Invalidate(id)
}

// edgeAdded must be called after a replicated edge insert commits. It raises
// the edge ID allocator and records the edge in the bloom filter, otherwise
// HasEdge returns false negatives on followers.
func (a *Applier) edgeAdded(id EdgeID, from, to NodeID) {
	a.db.primaryShard().observeEdgeID(id)
	if a.db.edgeBloom != nil {
		a.db.edgeBloom.Add(from, to)
	}
}

// applyOp dispatches a single WAL entry to the appropriate handler.
func (a *Applier) applyOp(entry *WALEntry) error {
	var err error
	switch entry.Op {
	case OpAddNode:
		err = a.applyAddNode(entry.Payload)
	case OpAddNodeBatch:
		err = a.applyAddNodeBatch(entry.Payload)
	case OpUpdateNode:
		err = a.applyUpdateNode(entry.Payload)
	case OpSetNodeProps:
		err = a.applySetNodeProps(entry.Payload)
	case OpDeleteNode:
		err = a.applyDeleteNode(entry.Payload)
	case OpAddEdge:
		err = a.applyAddEdge(entry.Payload)
	case OpAddEdgeBatch:
		err = a.applyAddEdgeBatch(entry.Payload)
	case OpDeleteEdge:
		err = a.applyDeleteEdge(entry.Payload)
	case OpUpdateEdge:
		err = a.applyUpdateEdge(entry.Payload)
	case OpAddNodeWithLabels:
		err = a.applyAddNodeWithLabels(entry.Payload)
	case OpAddLabel:
		err = a.applyAddLabel(entry.Payload)
	case OpRemoveLabel:
		err = a.applyRemoveLabel(entry.Payload)
	case OpCreateIndex:
		err = a.applyCreateIndex(entry.Payload)
	case OpDropIndex:
		err = a.applyDropIndex(entry.Payload)
	case OpCreateCompositeIndex:
		err = a.applyCreateCompositeIndex(entry.Payload)
	case OpDropCompositeIndex:
		err = a.applyDropCompositeIndex(entry.Payload)
	case OpCreateUniqueConstraint:
		err = a.applyCreateUniqueConstraint(entry.Payload)
	case OpDropUniqueConstraint:
		err = a.applyDropUniqueConstraint(entry.Payload)
	default:
		err = fmt.Errorf("applier: unknown op type %d", entry.Op)
	}

	if err != nil {
		if errors.Is(err, errMissingTarget) && entry.LSN <= a.replayCeiling.Load() {
			// Crash-recovery replay of an op superseded by a later delete.
			a.db.log.Debug("applier: skipping replayed op on missing target",
				"lsn", entry.LSN, "op", entry.Op, "error", err)
			return nil
		}
		return fmt.Errorf("applier: failed to apply LSN %d (%s): %w", entry.LSN, entry.Op, err)
	}
	return nil
}

// ---------------------------------------------------------------------------
// Per-operation apply methods
//
// These bypass the public API (which has writeGuard) and write directly to
// bbolt using the exact IDs from the leader. No ID allocation happens here.
// ---------------------------------------------------------------------------

func (a *Applier) applyAddNode(payload []byte) error {
	var p WALAddNode
	if err := msgpack.Unmarshal(payload, &p); err != nil {
		return err
	}

	target := a.db.shardFor(p.ID)
	data, err := encodeProps(p.Props)
	if err != nil {
		return err
	}

	// Track whether this insert is actually new (idempotency: re-applying
	// the same entry on reconnect/restart must not double-increment the count).
	var isNew bool
	err = target.writeUpdate(context.Background(), func(tx *bolt.Tx) error {
		b := tx.Bucket(bucketNodes)
		key := encodeNodeID(p.ID)
		if b.Get(key) == nil {
			isNew = true
		}
		if err := b.Put(key, data); err != nil {
			return err
		}
		if err := a.db.indexNodeProps(tx, p.ID, p.Props); err != nil {
			return err
		}
		return nil
	})
	if err == nil {
		if isNew {
			target.nodeCount.Add(1)
		}
		a.nodeWritten(p.ID)
	}
	return err
}

func (a *Applier) applyAddNodeBatch(payload []byte) error {
	var p WALAddNodeBatch
	if err := msgpack.Unmarshal(payload, &p); err != nil {
		return err
	}

	// Group by shard.
	type shardEntry struct {
		id   NodeID
		data []byte
	}
	groups := make(map[int][]shardEntry)
	for _, n := range p.Nodes {
		data, err := encodeProps(n.Props)
		if err != nil {
			return err
		}
		idx := int(uint64(n.ID) % uint64(len(a.db.shards)))
		groups[idx] = append(groups[idx], shardEntry{id: n.ID, data: data})
	}

	for shardIdx, entries := range groups {
		target := a.db.shards[shardIdx]
		var newCount int
		err := target.writeUpdate(context.Background(), func(tx *bolt.Tx) error {
			b := tx.Bucket(bucketNodes)
			for _, e := range entries {
				key := encodeNodeID(e.id)
				if b.Get(key) == nil {
					newCount++
				}
				if err := b.Put(key, e.data); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
		if newCount > 0 {
			target.nodeCount.Add(uint64(newCount))
		}
		for _, e := range entries {
			a.nodeWritten(e.id)
		}
	}
	return nil
}

func (a *Applier) applyUpdateNode(payload []byte) error {
	var p WALUpdateNode
	if err := msgpack.Unmarshal(payload, &p); err != nil {
		return err
	}

	s := a.db.shardFor(p.ID)
	defer a.nodeWritten(p.ID)
	return s.writeUpdate(context.Background(), func(tx *bolt.Tx) error {
		b := tx.Bucket(bucketNodes)
		key := encodeNodeID(p.ID)
		existing := b.Get(key)
		if existing == nil {
			return fmt.Errorf("applier: node %d: %w", p.ID, errMissingTarget)
		}

		oldProps, err := decodeProps(existing)
		if err != nil {
			return err
		}
		if err := a.db.unindexNodeProps(tx, p.ID, oldProps); err != nil {
			return err
		}

		for k, v := range p.Props {
			oldProps[k] = v
		}

		data, err := encodeProps(oldProps)
		if err != nil {
			return err
		}
		if err := b.Put(key, data); err != nil {
			return err
		}
		return a.db.indexNodeProps(tx, p.ID, oldProps)
	})
}

func (a *Applier) applySetNodeProps(payload []byte) error {
	var p WALSetNodeProps
	if err := msgpack.Unmarshal(payload, &p); err != nil {
		return err
	}

	s := a.db.shardFor(p.ID)
	defer a.nodeWritten(p.ID)
	return s.writeUpdate(context.Background(), func(tx *bolt.Tx) error {
		b := tx.Bucket(bucketNodes)
		key := encodeNodeID(p.ID)
		existing := b.Get(key)
		if existing != nil {
			oldProps, err := decodeProps(existing)
			if err == nil {
				_ = a.db.unindexNodeProps(tx, p.ID, oldProps)
			}
		}

		data, err := encodeProps(p.Props)
		if err != nil {
			return err
		}
		if err := b.Put(key, data); err != nil {
			return err
		}
		return a.db.indexNodeProps(tx, p.ID, p.Props)
	})
}

func (a *Applier) applyDeleteNode(payload []byte) error {
	var p WALDeleteNode
	if err := msgpack.Unmarshal(payload, &p); err != nil {
		return err
	}

	s := a.db.shardFor(p.ID)
	var deleted bool
	err := s.writeUpdate(context.Background(), func(tx *bolt.Tx) error {
		b := tx.Bucket(bucketNodes)
		key := encodeNodeID(p.ID)

		existing := b.Get(key)
		if existing == nil {
			return nil // already deleted — idempotent
		}
		deleted = true

		if props, err := decodeProps(existing); err == nil {
			_ = a.db.unindexNodeProps(tx, p.ID, props)
		}

		labels := loadLabels(tx, p.ID)
		if len(labels) > 0 {
			idxBucket := tx.Bucket(bucketIdxNodeLabel)
			for _, l := range labels {
				_ = idxBucket.Delete(encodeLabelIndexKey(l, p.ID))
			}
			_ = tx.Bucket(bucketNodeLabels).Delete(encodeNodeID(p.ID))
		}

		if err := b.Delete(key); err != nil {
			return err
		}
		return nil
	})
	if err == nil && deleted {
		s.nodeCount.Add(^uint64(0))
	}
	a.db.ncache.Invalidate(p.ID)
	return err
}

func (a *Applier) applyAddEdge(payload []byte) error {
	var p WALAddEdge
	if err := msgpack.Unmarshal(payload, &p); err != nil {
		return err
	}

	edge := &Edge{ID: p.ID, From: p.From, To: p.To, Label: p.Label, Props: p.Props}
	srcShard := a.db.shardForEdge(p.From)
	dstShard := a.db.shardFor(p.To)

	if srcShard == dstShard {
		var isNew bool
		err := srcShard.writeUpdate(context.Background(), func(tx *bolt.Tx) error {
			edgeData, err := encodeEdge(edge)
			if err != nil {
				return err
			}
			key := encodeEdgeID(p.ID)
			if tx.Bucket(bucketEdges).Get(key) == nil {
				isNew = true
			}
			if err := tx.Bucket(bucketEdges).Put(key, edgeData); err != nil {
				return err
			}
			if err := tx.Bucket(bucketAdjOut).Put(
				encodeAdjKey(p.From, p.ID), encodeAdjValue(p.To, p.Label),
			); err != nil {
				return err
			}
			if err := tx.Bucket(bucketAdjIn).Put(
				encodeAdjKey(p.To, p.ID), encodeAdjValue(p.From, p.Label),
			); err != nil {
				return err
			}
			if err := tx.Bucket(bucketIdxEdgeTyp).Put(
				encodeIndexKey(p.Label, uint64(p.ID)), nil,
			); err != nil {
				return err
			}
			return nil
		})
		if err == nil {
			if isNew {
				srcShard.edgeCount.Add(1)
			}
			a.edgeAdded(p.ID, p.From, p.To)
		}
		return err
	}

	// Cross-shard: two transactions.
	var isNew bool
	err := srcShard.writeUpdate(context.Background(), func(tx *bolt.Tx) error {
		edgeData, err := encodeEdge(edge)
		if err != nil {
			return err
		}
		key := encodeEdgeID(p.ID)
		if tx.Bucket(bucketEdges).Get(key) == nil {
			isNew = true
		}
		if err := tx.Bucket(bucketEdges).Put(key, edgeData); err != nil {
			return err
		}
		if err := tx.Bucket(bucketAdjOut).Put(
			encodeAdjKey(p.From, p.ID), encodeAdjValue(p.To, p.Label),
		); err != nil {
			return err
		}
		if err := tx.Bucket(bucketIdxEdgeTyp).Put(
			encodeIndexKey(p.Label, uint64(p.ID)), nil,
		); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return err
	}
	if isNew {
		srcShard.edgeCount.Add(1)
	}

	err = dstShard.writeUpdate(context.Background(), func(tx *bolt.Tx) error {
		return tx.Bucket(bucketAdjIn).Put(
			encodeAdjKey(p.To, p.ID), encodeAdjValue(p.From, p.Label),
		)
	})
	if err == nil {
		a.edgeAdded(p.ID, p.From, p.To)
	}
	return err
}

func (a *Applier) applyAddEdgeBatch(payload []byte) error {
	var p WALAddEdgeBatch
	if err := msgpack.Unmarshal(payload, &p); err != nil {
		return err
	}

	// Apply each edge individually (simpler than batching by shard for the applier).
	for _, e := range p.Edges {
		entryPayload, err := encodeWALPayload(WALAddEdge{
			ID: e.ID, From: e.From, To: e.To, Label: e.Label, Props: e.Props,
		})
		if err != nil {
			return err
		}
		if err := a.applyAddEdge(entryPayload); err != nil {
			return err
		}
	}
	return nil
}

func (a *Applier) applyDeleteEdge(payload []byte) error {
	var p WALDeleteEdge
	if err := msgpack.Unmarshal(payload, &p); err != nil {
		return err
	}

	srcShard := a.db.shardForEdge(p.From)
	dstShard := a.db.shardFor(p.To)

	var deleted bool
	err := srcShard.writeUpdate(context.Background(), func(tx *bolt.Tx) error {
		key := encodeEdgeID(p.ID)
		if tx.Bucket(bucketEdges).Get(key) != nil {
			deleted = true
		}
		_ = tx.Bucket(bucketEdges).Delete(key)
		_ = tx.Bucket(bucketAdjOut).Delete(encodeAdjKey(p.From, p.ID))
		_ = tx.Bucket(bucketIdxEdgeTyp).Delete(encodeIndexKey(p.Label, uint64(p.ID)))
		return nil
	})
	if err != nil {
		return err
	}
	if deleted {
		srcShard.edgeCount.Add(^uint64(0))
	}

	return dstShard.writeUpdate(context.Background(), func(tx *bolt.Tx) error {
		return tx.Bucket(bucketAdjIn).Delete(encodeAdjKey(p.To, p.ID))
	})
}

func (a *Applier) applyUpdateEdge(payload []byte) error {
	var p WALUpdateEdge
	if err := msgpack.Unmarshal(payload, &p); err != nil {
		return err
	}

	s := a.db.shardForEdge(p.From)
	return s.writeUpdate(context.Background(), func(tx *bolt.Tx) error {
		data := tx.Bucket(bucketEdges).Get(encodeEdgeID(p.ID))
		if data == nil {
			return fmt.Errorf("applier: edge %d: %w", p.ID, errMissingTarget)
		}

		edge, err := decodeEdge(data)
		if err != nil {
			return err
		}
		if edge.Props == nil {
			edge.Props = make(Props)
		}
		for k, v := range p.Props {
			edge.Props[k] = v
		}

		newData, err := encodeEdge(edge)
		if err != nil {
			return err
		}
		return tx.Bucket(bucketEdges).Put(encodeEdgeID(p.ID), newData)
	})
}

func (a *Applier) applyAddNodeWithLabels(payload []byte) error {
	var p WALAddNodeWithLabels
	if err := msgpack.Unmarshal(payload, &p); err != nil {
		return err
	}

	target := a.db.shardFor(p.ID)
	data, err := encodeProps(p.Props)
	if err != nil {
		return err
	}

	var labelData []byte
	if len(p.Labels) > 0 {
		labelData, err = msgpack.Marshal(p.Labels)
		if err != nil {
			return err
		}
	}

	var isNew bool
	err = target.writeUpdate(context.Background(), func(tx *bolt.Tx) error {
		b := tx.Bucket(bucketNodes)
		key := encodeNodeID(p.ID)
		if b.Get(key) == nil {
			isNew = true
		}
		if err := b.Put(key, data); err != nil {
			return err
		}
		if err := a.db.indexNodeProps(tx, p.ID, p.Props); err != nil {
			return err
		}
		if len(labelData) > 0 {
			if err := tx.Bucket(bucketNodeLabels).Put(encodeNodeID(p.ID), labelData); err != nil {
				return err
			}
			idxBucket := tx.Bucket(bucketIdxNodeLabel)
			for _, label := range p.Labels {
				if err := idxBucket.Put(encodeLabelIndexKey(label, p.ID), nil); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err == nil {
		if isNew {
			target.nodeCount.Add(1)
		}
		a.nodeWritten(p.ID)
	}
	return err
}

func (a *Applier) applyAddLabel(payload []byte) error {
	var p WALAddLabel
	if err := msgpack.Unmarshal(payload, &p); err != nil {
		return err
	}

	s := a.db.shardFor(p.ID)
	defer a.db.ncache.Invalidate(p.ID)
	return s.writeUpdate(context.Background(), func(tx *bolt.Tx) error {
		if tx.Bucket(bucketNodes).Get(encodeNodeID(p.ID)) == nil {
			return fmt.Errorf("applier: node %d: %w", p.ID, errMissingTarget)
		}

		existing := loadLabels(tx, p.ID)
		labelSet := make(map[string]bool, len(existing))
		for _, l := range existing {
			labelSet[l] = true
		}

		var added []string
		for _, l := range p.Labels {
			if !labelSet[l] {
				existing = append(existing, l)
				added = append(added, l)
			}
		}
		if len(added) == 0 {
			return nil
		}

		labelData, err := msgpack.Marshal(existing)
		if err != nil {
			return err
		}
		if err := tx.Bucket(bucketNodeLabels).Put(encodeNodeID(p.ID), labelData); err != nil {
			return err
		}
		idxBucket := tx.Bucket(bucketIdxNodeLabel)
		for _, l := range added {
			if err := idxBucket.Put(encodeLabelIndexKey(l, p.ID), nil); err != nil {
				return err
			}
		}
		return nil
	})
}

func (a *Applier) applyRemoveLabel(payload []byte) error {
	var p WALRemoveLabel
	if err := msgpack.Unmarshal(payload, &p); err != nil {
		return err
	}

	s := a.db.shardFor(p.ID)
	defer a.db.ncache.Invalidate(p.ID)
	return s.writeUpdate(context.Background(), func(tx *bolt.Tx) error {
		if tx.Bucket(bucketNodes).Get(encodeNodeID(p.ID)) == nil {
			return nil // node already gone — idempotent
		}

		existing := loadLabels(tx, p.ID)
		removeSet := make(map[string]bool, len(p.Labels))
		for _, l := range p.Labels {
			removeSet[l] = true
		}

		var kept []string
		for _, l := range existing {
			if !removeSet[l] {
				kept = append(kept, l)
			}
		}

		if len(kept) == 0 {
			_ = tx.Bucket(bucketNodeLabels).Delete(encodeNodeID(p.ID))
		} else {
			labelData, err := msgpack.Marshal(kept)
			if err != nil {
				return err
			}
			if err := tx.Bucket(bucketNodeLabels).Put(encodeNodeID(p.ID), labelData); err != nil {
				return err
			}
		}

		idxBucket := tx.Bucket(bucketIdxNodeLabel)
		for _, l := range p.Labels {
			_ = idxBucket.Delete(encodeLabelIndexKey(l, p.ID))
		}
		return nil
	})
}

func (a *Applier) applyCreateIndex(payload []byte) error {
	var p WALCreateIndex
	if err := msgpack.Unmarshal(payload, &p); err != nil {
		return err
	}

	// Build the index on the follower (same logic as leader).
	for _, s := range a.db.shards {
		err := s.writeUpdate(context.Background(), func(tx *bolt.Tx) error {
			return buildPropertyIndexInTx(tx, p.PropName)
		})
		if err != nil {
			return err
		}
	}
	if err := a.db.putSchema(schemaIndexPrefix+p.PropName, true); err != nil {
		return err
	}
	if err := a.db.putSchema(schemaRangePrefix+p.PropName, true); err != nil {
		return err
	}
	a.db.indexedProps.Store(p.PropName, true)
	a.db.rangeIndexedProps.Store(p.PropName, true)
	return nil
}

func (a *Applier) applyDropIndex(payload []byte) error {
	var p WALDropIndex
	if err := msgpack.Unmarshal(payload, &p); err != nil {
		return err
	}

	prefix := []byte(p.PropName + ":")
	for _, s := range a.db.shards {
		err := s.writeUpdate(context.Background(), func(tx *bolt.Tx) error {
			idxBucket := tx.Bucket(bucketIdxProp)
			c := idxBucket.Cursor()
			var toDelete [][]byte
			for k, _ := c.Seek(prefix); k != nil && hasPrefix(k, prefix); k, _ = c.Next() {
				keyCopy := make([]byte, len(k))
				copy(keyCopy, k)
				toDelete = append(toDelete, keyCopy)
			}
			for _, k := range toDelete {
				if err := idxBucket.Delete(k); err != nil {
					return err
				}
			}

			rangeBucket := tx.Bucket(bucketIdxRange)
			if rangeBucket != nil {
				rprefix := rangeKeyPrefix(p.PropName)
				rc := rangeBucket.Cursor()
				var rangeKeys [][]byte
				for k, _ := rc.Seek(rprefix); k != nil && hasPrefix(k, rprefix); k, _ = rc.Next() {
					keyCopy := make([]byte, len(k))
					copy(keyCopy, k)
					rangeKeys = append(rangeKeys, keyCopy)
				}
				for _, k := range rangeKeys {
					if err := rangeBucket.Delete(k); err != nil {
						return err
					}
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	if err := a.db.putSchema(schemaIndexPrefix+p.PropName, false); err != nil {
		return err
	}
	if err := a.db.putSchema(schemaRangePrefix+p.PropName, false); err != nil {
		return err
	}
	a.db.indexedProps.Delete(p.PropName)
	a.db.rangeIndexedProps.Delete(p.PropName)
	return nil
}

func (a *Applier) applyCreateCompositeIndex(payload []byte) error {
	var p WALCreateCompositeIndex
	if err := msgpack.Unmarshal(payload, &p); err != nil {
		return err
	}

	def := newCompositeIndexDef(p.PropNames)
	for _, s := range a.db.shards {
		err := s.writeUpdate(context.Background(), func(tx *bolt.Tx) error {
			idxBucket := tx.Bucket(bucketIdxComposite)
			nodesBucket := tx.Bucket(bucketNodes)
			return nodesBucket.ForEach(func(k, v []byte) error {
				props, err := decodeProps(v)
				if err != nil {
					return nil
				}
				idxKey := buildCompositeKey(def, props, decodeNodeID(k))
				if idxKey == nil {
					return nil
				}
				return idxBucket.Put(idxKey, nil)
			})
		})
		if err != nil {
			return err
		}
	}
	if err := a.db.putSchema(schemaCompositePrefix+def.Key, true); err != nil {
		return err
	}
	a.db.compositeIndexes.Store(def.Key, def)
	return nil
}

func (a *Applier) applyCreateUniqueConstraint(payload []byte) error {
	var p WALCreateUniqueConstraint
	if err := msgpack.Unmarshal(payload, &p); err != nil {
		return err
	}
	// Re-run CreateUniqueConstraint logic on the follower.
	// We bypass writeGuard because the applier is allowed to write.
	uc := UniqueConstraint{Label: p.Label, Property: p.Property}
	if _, loaded := a.db.uniqueConstraints.Load(uc.constraintKey()); loaded {
		return nil // already exists
	}

	// Build unique index from existing data, grouped by shard and committed in
	// bounded batches (same shape as leader-side CreateUniqueConstraint).
	type uniqueIndexWrite struct {
		key, val []byte
	}
	perShard := make([][]uniqueIndexWrite, len(a.db.shards))
	seen := make(map[string]NodeID)
	for _, s := range a.db.shards {
		err := s.view(func(tx *bolt.Tx) error {
			lblBucket := tx.Bucket(bucketIdxNodeLabel)
			nodesBucket := tx.Bucket(bucketNodes)
			prefix := encodeLabelIndexPrefix(p.Label)
			c := lblBucket.Cursor()
			for k, _ := c.Seek(prefix); k != nil && hasPrefix(k, prefix); k, _ = c.Next() {
				if len(k) < len(prefix)+8 {
					continue
				}
				nodeID := decodeNodeID(k[len(prefix):])
				data := nodesBucket.Get(encodeNodeID(nodeID))
				if data == nil {
					continue
				}
				props, err := decodeProps(data)
				if err != nil {
					continue
				}
				val, ok := props[p.Property]
				if !ok {
					continue
				}
				valStr := fmt.Sprintf("%v", val)
				if existingID, dup := seen[valStr]; dup {
					return fmt.Errorf("%w: label=%s property=%s value=%q (nodes %d and %d)",
						ErrUniqueConstraintViolation, p.Label, p.Property, valStr, existingID, nodeID)
				}
				seen[valStr] = nodeID
				shardIdx := int(uint64(nodeID) % uint64(len(a.db.shards)))
				perShard[shardIdx] = append(perShard[shardIdx], uniqueIndexWrite{
					key: encodeUniqueKey(p.Label, p.Property, valStr),
					val: encodeNodeID(nodeID),
				})
			}
			return nil
		})
		if err != nil {
			return err
		}
	}

	const uniqueConstraintBatchSize = 10000
	for shardIdx, entries := range perShard {
		target := a.db.shards[shardIdx]
		for start := 0; start < len(entries); start += uniqueConstraintBatchSize {
			end := start + uniqueConstraintBatchSize
			if end > len(entries) {
				end = len(entries)
			}
			batch := entries[start:end]
			err := target.writeUpdate(context.Background(), func(tx *bolt.Tx) error {
				idx := tx.Bucket(bucketIdxUnique)
				for _, e := range batch {
					if err := idx.Put(e.key, e.val); err != nil {
						return err
					}
				}
				return nil
			})
			if err != nil {
				return err
			}
		}
	}

	err := a.db.primaryShard().writeUpdate(context.Background(), func(tx *bolt.Tx) error {
		return tx.Bucket(bucketUniqueMeta).Put(encodeConstraintMetaKey(p.Label, p.Property), nil)
	})
	if err != nil {
		return err
	}

	a.db.uniqueConstraints.Store(uc.constraintKey(), uc)
	return nil
}

func (a *Applier) applyDropUniqueConstraint(payload []byte) error {
	var p WALDropUniqueConstraint
	if err := msgpack.Unmarshal(payload, &p); err != nil {
		return err
	}
	uc := UniqueConstraint{Label: p.Label, Property: p.Property}
	if _, loaded := a.db.uniqueConstraints.Load(uc.constraintKey()); !loaded {
		return nil
	}

	prefix := encodeUniquePrefix(p.Label, p.Property)
	for _, s := range a.db.shards {
		err := s.writeUpdate(context.Background(), func(tx *bolt.Tx) error {
			idxBucket := tx.Bucket(bucketIdxUnique)
			c := idxBucket.Cursor()
			var toDelete [][]byte
			for k, _ := c.Seek(prefix); k != nil && hasPrefix(k, prefix); k, _ = c.Next() {
				keyCopy := make([]byte, len(k))
				copy(keyCopy, k)
				toDelete = append(toDelete, keyCopy)
			}
			for _, k := range toDelete {
				if err := idxBucket.Delete(k); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
	}

	_ = a.db.primaryShard().writeUpdate(context.Background(), func(tx *bolt.Tx) error {
		return tx.Bucket(bucketUniqueMeta).Delete(encodeConstraintMetaKey(p.Label, p.Property))
	})

	a.db.uniqueConstraints.Delete(uc.constraintKey())
	return nil
}

func (a *Applier) applyDropCompositeIndex(payload []byte) error {
	var p WALDropCompositeIndex
	if err := msgpack.Unmarshal(payload, &p); err != nil {
		return err
	}

	def := newCompositeIndexDef(p.PropNames)
	prefix := compositeDefPrefix(def)
	for _, s := range a.db.shards {
		err := s.writeUpdate(context.Background(), func(tx *bolt.Tx) error {
			idxBucket := tx.Bucket(bucketIdxComposite)
			c := idxBucket.Cursor()
			var toDelete [][]byte
			for k, _ := c.Seek(prefix); k != nil && hasPrefix(k, prefix); k, _ = c.Next() {
				keyCopy := make([]byte, len(k))
				copy(keyCopy, k)
				toDelete = append(toDelete, keyCopy)
			}
			for _, k := range toDelete {
				if err := idxBucket.Delete(k); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	if err := a.db.putSchema(schemaCompositePrefix+def.Key, false); err != nil {
		return err
	}
	a.db.compositeIndexes.Delete(def.Key)
	return nil
}
