package graphdb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"

	"github.com/vmihailenco/msgpack/v5"
	bolt "go.etcd.io/bbolt"
)

// ---------------------------------------------------------------------------
// Raft state machine (design 0001, phase P1)
//
// In Raft mode every mutation is a RaftCommand in the Raft log. Once an entry
// is committed, every node applies it here, in log order, on a single bbolt
// file (ShardCount must be 1). Guarantees:
//
//   - Atomic per command: a command applies completely or not at all.
//   - Exactly once: the applied Raft index is stored in the same bbolt
//     transaction as the data it describes, and entries at or below it are
//     skipped on replay.
//   - Deterministic: the outcome of a command depends only on the state
//     produced by the earlier log entries, so all nodes reach identical
//     data. Validation (missing nodes, unique constraints, ...) happens here,
//     inside the write transaction, never against a stale read on the leader.
//
// A committed batch of entries is applied in one bbolt transaction (one fsync
// for many client writes). If any command in the batch fails, the transaction
// is rolled back and the batch is re-applied one command per transaction so
// that only the failing command is dropped. Schema commands always run in a
// transaction of their own because they change in-memory registries (indexed
// properties, constraints) that later commands' index maintenance depends on.
//
// Errors from bbolt Begin/Commit are not command errors: the node can no
// longer guarantee it matches the log, so it stops (panic) and must be
// restarted or rebuilt from a snapshot.
// ---------------------------------------------------------------------------

const raftCommandVersion uint8 = 1

// RaftCommand is the unit replicated through the Raft log.
type RaftCommand struct {
	Version uint8    `msgpack:"v"`
	Ops     []RaftOp `msgpack:"ops"`
}

// RaftOp is one mutation inside a RaftCommand. Payload is the msgpack
// encoding of the op's WAL payload struct (WALAddNode, ...).
type RaftOp struct {
	Type    OpType `msgpack:"t"`
	Payload []byte `msgpack:"p"`
}

// RaftEntry is a committed Raft log entry handed to the state machine.
type RaftEntry struct {
	Index uint64
	Data  []byte
}

// RaftResult is the state machine's answer for one entry. On the leader it is
// returned to the goroutine that proposed the command.
type RaftResult struct {
	Index uint64
	Err   error
	// Set by OpReserveIDs: first ID of each reserved block.
	NodeIDStart NodeID
	EdgeIDStart EdgeID
}

// NewRaftCommand builds a command from (op, payload struct) pairs.
func NewRaftCommand(ops ...any) ([]byte, error) {
	if len(ops)%2 != 0 {
		return nil, fmt.Errorf("graphdb: NewRaftCommand needs (OpType, payload) pairs")
	}
	cmd := RaftCommand{Version: raftCommandVersion}
	for i := 0; i < len(ops); i += 2 {
		op, ok := ops[i].(OpType)
		if !ok {
			return nil, fmt.Errorf("graphdb: NewRaftCommand: argument %d is not an OpType", i)
		}
		payload, err := marshalSorted(ops[i+1])
		if err != nil {
			return nil, err
		}
		cmd.Ops = append(cmd.Ops, RaftOp{Type: op, Payload: payload})
	}
	return marshalSorted(cmd)
}

func decodeRaftCommand(data []byte) (RaftCommand, error) {
	var cmd RaftCommand
	if err := msgpack.Unmarshal(data, &cmd); err != nil {
		return cmd, fmt.Errorf("graphdb: decode raft command: %w", err)
	}
	if cmd.Version != raftCommandVersion {
		return cmd, fmt.Errorf("graphdb: unsupported raft command version %d", cmd.Version)
	}
	if len(cmd.Ops) == 0 {
		return cmd, fmt.Errorf("graphdb: empty raft command")
	}
	if len(cmd.Ops) > 1 {
		for _, op := range cmd.Ops {
			if isSchemaOp(op.Type) || op.Type == OpReserveIDs || op.Type == OpSetClusterPeer {
				return cmd, fmt.Errorf("graphdb: %s must be the only op in its command", op.Type)
			}
		}
	}
	return cmd, nil
}

func isSchemaOp(op OpType) bool {
	switch op {
	case OpCreateIndex, OpDropIndex, OpCreateCompositeIndex, OpDropCompositeIndex,
		OpCreateUniqueConstraint, OpDropUniqueConstraint:
		return true
	}
	return false
}

var (
	bucketSchema = []byte("schema") // Raft mode: persisted index / composite-index definitions

	metaRaftApplied = []byte("raft_applied_index")
	metaRaftNodeHi  = []byte("raft_node_id_hi") // next node ID not yet reserved
	metaRaftEdgeHi  = []byte("raft_edge_id_hi") // next edge ID not yet reserved

	metaRaftPeerPrefix = "raft_peer:" // + member ID → HTTP address

	schemaIndexPrefix     = "idx\x00"
	schemaRangePrefix     = "ridx\x00"
	schemaCompositePrefix = "cidx\x00"
	schemaMarker          = []byte("schema_v1")
)

// errRetrySingly aborts a multi-command transaction so that the batch is
// re-applied one command per transaction.
var errRetrySingly = errors.New("graphdb: retry batch one command per transaction")

// ErrNotFound is returned (wrapped) when a write targets a node or edge that
// does not exist.
var ErrNotFound = errors.New("graphdb: not found")

// raftFSMState is the state machine's bookkeeping, embedded in DB.
type raftFSMState struct {
	mu      sync.Mutex // one apply at a time
	applied uint64     // guarded by mu; mirrored in bucketMeta
}

// RaftAppliedIndex returns the last Raft log index applied to this database.
func (db *DB) RaftAppliedIndex() uint64 {
	db.raftFSM.mu.Lock()
	defer db.raftFSM.mu.Unlock()
	return db.raftFSM.applied
}

func (db *DB) loadRaftApplied() {
	_ = db.shards[0].view(func(tx *bolt.Tx) error {
		if v := tx.Bucket(bucketMeta).Get(metaRaftApplied); v != nil {
			db.raftFSM.applied = decodeUint64(v)
		}
		return nil
	})
}

// ApplyRaftBatch applies committed log entries in order and returns one
// result per entry. Entries at or below the applied index (replay after
// restart) are skipped and get an empty result.
func (db *DB) ApplyRaftBatch(entries []RaftEntry) []RaftResult {
	if len(db.shards) != 1 {
		panic("graphdb: Raft mode requires ShardCount = 1")
	}
	st := &db.raftFSM
	st.mu.Lock()
	defer st.mu.Unlock()

	res := make([]RaftResult, len(entries))
	cmds := make([]RaftCommand, len(entries))
	var chunk []int
	flush := func() {
		if len(chunk) > 0 {
			db.raftApplyChunk(entries, cmds, chunk, res)
			chunk = chunk[:0]
		}
	}
	for i, e := range entries {
		res[i].Index = e.Index
		if e.Index <= st.applied {
			continue
		}
		cmd, err := decodeRaftCommand(e.Data)
		if err != nil {
			flush()
			res[i].Err = err
			db.raftCommitApplied(e.Index)
			continue
		}
		cmds[i] = cmd
		if isSchemaOp(cmd.Ops[0].Type) {
			flush()
			chunk = append(chunk, i)
			flush()
			continue
		}
		chunk = append(chunk, i)
	}
	flush()
	return res
}

func (db *DB) raftApplyChunk(entries []RaftEntry, cmds []RaftCommand, chunk []int, res []RaftResult) {
	if len(chunk) > 1 {
		last := entries[chunk[len(chunk)-1]].Index
		err := db.raftTx(last, func(f *fsmApply) error {
			for _, i := range chunk {
				r, err := f.applyCommand(cmds[i])
				if err != nil {
					return errRetrySingly
				}
				r.Index = entries[i].Index
				res[i] = r
			}
			return nil
		})
		if err == nil {
			return
		}
		if !errors.Is(err, errRetrySingly) {
			db.raftFatal(err)
		}
	}
	for _, i := range chunk {
		var r RaftResult
		var cmdErr error
		err := db.raftTx(entries[i].Index, func(f *fsmApply) error {
			var err error
			r, err = f.applyCommand(cmds[i])
			if err != nil {
				cmdErr = err
				return errRetrySingly
			}
			return nil
		})
		switch {
		case err == nil:
		case errors.Is(err, errRetrySingly):
			r = RaftResult{Err: cmdErr}
			db.raftCommitApplied(entries[i].Index)
		default:
			db.raftFatal(err)
		}
		r.Index = entries[i].Index
		res[i] = r
	}
}

// raftCommitApplied advances the applied index without changing data (the
// entry's command was rejected).
func (db *DB) raftCommitApplied(index uint64) {
	if err := db.raftTx(index, func(*fsmApply) error { return nil }); err != nil {
		db.raftFatal(err)
	}
}

func (db *DB) raftFatal(err error) {
	db.log.Error("raft state machine: storage failure, stopping", "error", err)
	panic(fmt.Sprintf("graphdb: raft state machine cannot persist applied entries: %v", err))
}

// raftTx runs fn in one bbolt write transaction that also records index as
// the applied Raft index. In-memory side effects are published only after a
// successful commit.
func (db *DB) raftTx(index uint64, fn func(f *fsmApply) error) error {
	s := db.shards[0]
	s.swapMu.RLock()
	defer s.swapMu.RUnlock()

	tx, err := s.bdb().Begin(true)
	if err != nil {
		return err
	}
	f := &fsmApply{db: db, tx: tx}
	if err := fn(f); err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := tx.Bucket(bucketMeta).Put(metaRaftApplied, encodeUint64(index)); err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	db.raftFSM.applied = index
	f.publish(s)
	return nil
}

// ---------------------------------------------------------------------------
// fsmApply: one bbolt transaction's worth of command application
// ---------------------------------------------------------------------------

type fsmApply struct {
	db *DB
	tx *bolt.Tx

	nodeDelta, edgeDelta int64
	touched              []NodeID
	newEdges             [][2]NodeID
	maxNode              NodeID
	maxEdge              EdgeID
	afterCommit          []func()
}

// publish updates in-memory state derived from the committed transaction.
func (f *fsmApply) publish(s *shard) {
	s.nodeCount.Add(uint64(f.nodeDelta))
	s.edgeCount.Add(uint64(f.edgeDelta))
	if f.maxNode > 0 {
		s.observeNodeID(f.maxNode)
	}
	if f.maxEdge > 0 {
		s.observeEdgeID(f.maxEdge)
	}
	for _, id := range f.touched {
		f.db.ncache.Invalidate(id)
	}
	if f.db.edgeBloom != nil {
		for _, e := range f.newEdges {
			f.db.edgeBloom.Add(e[0], e[1])
		}
	}
	for _, fn := range f.afterCommit {
		fn()
	}
}

func (f *fsmApply) applyCommand(cmd RaftCommand) (RaftResult, error) {
	var res RaftResult
	for _, op := range cmd.Ops {
		if err := f.applyOp(op, &res); err != nil {
			return RaftResult{}, err
		}
	}
	return res, nil
}

func (f *fsmApply) applyOp(op RaftOp, res *RaftResult) error {
	switch op.Type {
	case OpReserveIDs:
		var p WALReserveIDs
		return decodeThen(op.Payload, &p, func() error { return f.reserveIDs(p, res) })
	case OpSetClusterPeer:
		var p WALSetClusterPeer
		return decodeThen(op.Payload, &p, func() error {
			key := append([]byte(metaRaftPeerPrefix), p.ID...)
			if p.HTTPAddr == "" {
				return f.tx.Bucket(bucketMeta).Delete(key)
			}
			return f.tx.Bucket(bucketMeta).Put(key, []byte(p.HTTPAddr))
		})
	case OpAddNode:
		var p WALAddNode
		return decodeThen(op.Payload, &p, func() error { return f.addNode(p.ID, nil, p.Props) })
	case OpAddNodeWithLabels:
		var p WALAddNodeWithLabels
		return decodeThen(op.Payload, &p, func() error { return f.addNode(p.ID, p.Labels, p.Props) })
	case OpAddNodeBatch:
		var p WALAddNodeBatch
		return decodeThen(op.Payload, &p, func() error {
			for _, n := range p.Nodes {
				if err := f.addNode(n.ID, nil, n.Props); err != nil {
					return err
				}
			}
			return nil
		})
	case OpUpdateNode:
		var p WALUpdateNode
		return decodeThen(op.Payload, &p, func() error { return f.updateNode(p.ID, p.Props, true) })
	case OpSetNodeProps:
		var p WALSetNodeProps
		return decodeThen(op.Payload, &p, func() error { return f.updateNode(p.ID, p.Props, false) })
	case OpDeleteNode, OpDetachDeleteNode:
		var p WALDetachDeleteNode
		return decodeThen(op.Payload, &p, func() error { return f.detachDeleteNode(p.ID) })
	case OpAddEdge:
		var p WALAddEdge
		return decodeThen(op.Payload, &p, func() error {
			return f.addEdge(&Edge{ID: p.ID, From: p.From, To: p.To, Label: p.Label, Props: p.Props})
		})
	case OpAddEdgeBatch:
		var p WALAddEdgeBatch
		return decodeThen(op.Payload, &p, func() error {
			for _, e := range p.Edges {
				if err := f.addEdge(&Edge{ID: e.ID, From: e.From, To: e.To, Label: e.Label, Props: e.Props}); err != nil {
					return err
				}
			}
			return nil
		})
	case OpDeleteEdge:
		var p WALDeleteEdge
		return decodeThen(op.Payload, &p, func() error { return f.deleteEdge(p.ID) })
	case OpUpdateEdge:
		var p WALUpdateEdge
		return decodeThen(op.Payload, &p, func() error { return f.updateEdge(p.ID, p.Props) })
	case OpAddLabel:
		var p WALAddLabel
		return decodeThen(op.Payload, &p, func() error { return f.addLabels(p.ID, p.Labels) })
	case OpRemoveLabel:
		var p WALRemoveLabel
		return decodeThen(op.Payload, &p, func() error { return f.removeLabels(p.ID, p.Labels) })
	case OpCreateIndex:
		var p WALCreateIndex
		return decodeThen(op.Payload, &p, func() error { return f.createIndex(p.PropName) })
	case OpDropIndex:
		var p WALDropIndex
		return decodeThen(op.Payload, &p, func() error { return f.dropIndex(p.PropName) })
	case OpCreateCompositeIndex:
		var p WALCreateCompositeIndex
		return decodeThen(op.Payload, &p, func() error { return f.createCompositeIndex(p.PropNames) })
	case OpDropCompositeIndex:
		var p WALDropCompositeIndex
		return decodeThen(op.Payload, &p, func() error { return f.dropCompositeIndex(p.PropNames) })
	case OpCreateUniqueConstraint:
		var p WALCreateUniqueConstraint
		return decodeThen(op.Payload, &p, func() error { return f.createUniqueConstraint(p.Label, p.Property) })
	case OpDropUniqueConstraint:
		var p WALDropUniqueConstraint
		return decodeThen(op.Payload, &p, func() error { return f.dropUniqueConstraint(p.Label, p.Property) })
	}
	return fmt.Errorf("graphdb: unknown raft op %s", op.Type)
}

func decodeThen(payload []byte, v any, fn func() error) error {
	if err := msgpack.Unmarshal(payload, v); err != nil {
		return fmt.Errorf("graphdb: decode op payload: %w", err)
	}
	return fn()
}

// ---------------------------------------------------------------------------
// ID reservation
// ---------------------------------------------------------------------------

// reserveIDs hands out the next block of node and edge IDs. The high-water
// marks start above every ID already stored, so a database migrated from
// standalone mode keeps its IDs unique.
func (f *fsmApply) reserveIDs(p WALReserveIDs, res *RaftResult) error {
	meta := f.tx.Bucket(bucketMeta)
	nodeHi := uint64(1)
	if v := meta.Get(metaRaftNodeHi); v != nil {
		nodeHi = decodeUint64(v)
	} else if k, _ := f.tx.Bucket(bucketNodes).Cursor().Last(); k != nil {
		nodeHi = decodeUint64(k) + 1
	}
	edgeHi := uint64(1)
	if v := meta.Get(metaRaftEdgeHi); v != nil {
		edgeHi = decodeUint64(v)
	} else if k, _ := f.tx.Bucket(bucketEdges).Cursor().Last(); k != nil {
		edgeHi = decodeUint64(k) + 1
	}
	res.NodeIDStart = NodeID(nodeHi)
	res.EdgeIDStart = EdgeID(edgeHi)
	if err := meta.Put(metaRaftNodeHi, encodeUint64(nodeHi+uint64(p.Nodes))); err != nil {
		return err
	}
	return meta.Put(metaRaftEdgeHi, encodeUint64(edgeHi+uint64(p.Edges)))
}

// ---------------------------------------------------------------------------
// Nodes
// ---------------------------------------------------------------------------

func (f *fsmApply) nodeProps(id NodeID) (Props, error) {
	data := f.tx.Bucket(bucketNodes).Get(encodeNodeID(id))
	if data == nil {
		return nil, fmt.Errorf("%w: node %d", ErrNotFound, id)
	}
	return decodeProps(data)
}

func (f *fsmApply) touch(id NodeID) { f.touched = append(f.touched, id) }

func (f *fsmApply) addNode(id NodeID, labels []string, props Props) error {
	db, tx := f.db, f.tx
	if id == 0 {
		return fmt.Errorf("graphdb: node ID 0 is invalid")
	}
	key := encodeNodeID(id)
	if tx.Bucket(bucketNodes).Get(key) != nil {
		return fmt.Errorf("graphdb: node %d already exists", id)
	}
	if err := db.checkUniqueConstraintsInTx(tx, labels, props, 0); err != nil {
		return err
	}
	data, err := encodeProps(props)
	if err != nil {
		return err
	}
	if err := tx.Bucket(bucketNodes).Put(key, data); err != nil {
		return err
	}
	if err := db.indexNodeProps(tx, id, props); err != nil {
		return err
	}
	if len(labels) > 0 {
		labelData, err := marshalSorted(labels)
		if err != nil {
			return err
		}
		if err := tx.Bucket(bucketNodeLabels).Put(key, labelData); err != nil {
			return err
		}
		idx := tx.Bucket(bucketIdxNodeLabel)
		for _, l := range labels {
			if err := idx.Put(encodeLabelIndexKey(l, id), nil); err != nil {
				return err
			}
		}
		if err := db.indexUniqueConstraints(tx, id, labels, props); err != nil {
			return err
		}
	}
	f.nodeDelta++
	if id > f.maxNode {
		f.maxNode = id
	}
	f.touch(id)
	return nil
}

// updateNode merges props into the node (merge=true) or replaces them.
func (f *fsmApply) updateNode(id NodeID, props Props, merge bool) error {
	db, tx := f.db, f.tx
	oldProps, err := f.nodeProps(id)
	if err != nil {
		return err
	}
	newProps := props
	if merge {
		newProps = make(Props, len(oldProps)+len(props))
		for k, v := range oldProps {
			newProps[k] = v
		}
		for k, v := range props {
			newProps[k] = v
		}
	}
	labels := loadLabels(tx, id)
	if err := db.unindexNodeProps(tx, id, oldProps); err != nil {
		return err
	}
	if len(labels) > 0 {
		if err := db.unindexUniqueConstraints(tx, id, labels, oldProps); err != nil {
			return err
		}
		if err := db.checkUniqueConstraintsInTx(tx, labels, newProps, id); err != nil {
			return err
		}
	}
	data, err := encodeProps(newProps)
	if err != nil {
		return err
	}
	if err := tx.Bucket(bucketNodes).Put(encodeNodeID(id), data); err != nil {
		return err
	}
	if err := db.indexNodeProps(tx, id, newProps); err != nil {
		return err
	}
	if len(labels) > 0 {
		if err := db.indexUniqueConstraints(tx, id, labels, newProps); err != nil {
			return err
		}
	}
	f.touch(id)
	return nil
}

// detachDeleteNode deletes a node and every edge attached to it. Doing the
// cascade inside the state machine means an edge created concurrently with
// the delete is either removed with the node or rejected (missing endpoint).
func (f *fsmApply) detachDeleteNode(id NodeID) error {
	db, tx := f.db, f.tx
	props, err := f.nodeProps(id)
	if err != nil {
		return err
	}

	prefix := encodeNodeID(id)
	edgeIDs := map[EdgeID]struct{}{}
	for _, b := range [][]byte{bucketAdjOut, bucketAdjIn} {
		c := tx.Bucket(b).Cursor()
		for k, _ := c.Seek(prefix); k != nil && bytes.HasPrefix(k, prefix); k, _ = c.Next() {
			_, eid := decodeAdjKey(k)
			edgeIDs[eid] = struct{}{}
		}
	}
	for eid := range edgeIDs {
		if err := f.deleteEdge(eid); err != nil {
			return err
		}
	}

	if err := db.unindexNodeProps(tx, id, props); err != nil {
		return err
	}
	if labels := loadLabels(tx, id); len(labels) > 0 {
		if err := db.unindexUniqueConstraints(tx, id, labels, props); err != nil {
			return err
		}
		idx := tx.Bucket(bucketIdxNodeLabel)
		for _, l := range labels {
			if err := idx.Delete(encodeLabelIndexKey(l, id)); err != nil {
				return err
			}
		}
		if err := tx.Bucket(bucketNodeLabels).Delete(prefix); err != nil {
			return err
		}
	}
	if err := tx.Bucket(bucketNodes).Delete(prefix); err != nil {
		return err
	}
	f.nodeDelta--
	f.touch(id)
	return nil
}

// ---------------------------------------------------------------------------
// Labels
// ---------------------------------------------------------------------------

func (f *fsmApply) addLabels(id NodeID, labels []string) error {
	db, tx := f.db, f.tx
	props, err := f.nodeProps(id)
	if err != nil {
		return err
	}
	existing := loadLabels(tx, id)
	have := make(map[string]bool, len(existing))
	for _, l := range existing {
		have[l] = true
	}
	var added []string
	for _, l := range labels {
		if !have[l] {
			have[l] = true
			added = append(added, l)
		}
	}
	if len(added) == 0 {
		return nil
	}
	if err := db.checkUniqueConstraintsInTx(tx, added, props, id); err != nil {
		return err
	}
	data, err := marshalSorted(append(existing, added...))
	if err != nil {
		return err
	}
	if err := tx.Bucket(bucketNodeLabels).Put(encodeNodeID(id), data); err != nil {
		return err
	}
	idx := tx.Bucket(bucketIdxNodeLabel)
	for _, l := range added {
		if err := idx.Put(encodeLabelIndexKey(l, id), nil); err != nil {
			return err
		}
	}
	if err := db.indexUniqueConstraints(tx, id, added, props); err != nil {
		return err
	}
	f.touch(id)
	return nil
}

func (f *fsmApply) removeLabels(id NodeID, labels []string) error {
	db, tx := f.db, f.tx
	props, err := f.nodeProps(id)
	if err != nil {
		return err
	}
	existing := loadLabels(tx, id)
	remove := make(map[string]bool, len(labels))
	for _, l := range labels {
		remove[l] = true
	}
	var kept, removed []string
	for _, l := range existing {
		if remove[l] {
			removed = append(removed, l)
		} else {
			kept = append(kept, l)
		}
	}
	if len(removed) == 0 {
		return nil
	}
	// Unique constraints are scoped to a label: the node no longer holds the
	// values for labels it lost.
	if err := db.unindexUniqueConstraints(tx, id, removed, props); err != nil {
		return err
	}
	key := encodeNodeID(id)
	if len(kept) == 0 {
		if err := tx.Bucket(bucketNodeLabels).Delete(key); err != nil {
			return err
		}
	} else {
		data, err := marshalSorted(kept)
		if err != nil {
			return err
		}
		if err := tx.Bucket(bucketNodeLabels).Put(key, data); err != nil {
			return err
		}
	}
	idx := tx.Bucket(bucketIdxNodeLabel)
	for _, l := range removed {
		if err := idx.Delete(encodeLabelIndexKey(l, id)); err != nil {
			return err
		}
	}
	f.touch(id)
	return nil
}

// ---------------------------------------------------------------------------
// Edges
// ---------------------------------------------------------------------------

func (f *fsmApply) addEdge(e *Edge) error {
	tx := f.tx
	if e.ID == 0 {
		return fmt.Errorf("graphdb: edge ID 0 is invalid")
	}
	nodes := tx.Bucket(bucketNodes)
	if nodes.Get(encodeNodeID(e.From)) == nil {
		return fmt.Errorf("graphdb: source node: %w: node %d", ErrNotFound, e.From)
	}
	if nodes.Get(encodeNodeID(e.To)) == nil {
		return fmt.Errorf("graphdb: target node: %w: node %d", ErrNotFound, e.To)
	}
	key := encodeEdgeID(e.ID)
	if tx.Bucket(bucketEdges).Get(key) != nil {
		return fmt.Errorf("graphdb: edge %d already exists", e.ID)
	}
	data, err := encodeEdge(e)
	if err != nil {
		return err
	}
	if err := tx.Bucket(bucketEdges).Put(key, data); err != nil {
		return err
	}
	if err := tx.Bucket(bucketAdjOut).Put(encodeAdjKey(e.From, e.ID), encodeAdjValue(e.To, e.Label)); err != nil {
		return err
	}
	if err := tx.Bucket(bucketAdjIn).Put(encodeAdjKey(e.To, e.ID), encodeAdjValue(e.From, e.Label)); err != nil {
		return err
	}
	if err := tx.Bucket(bucketIdxEdgeTyp).Put(encodeIndexKey(e.Label, uint64(e.ID)), nil); err != nil {
		return err
	}
	f.edgeDelta++
	if e.ID > f.maxEdge {
		f.maxEdge = e.ID
	}
	f.newEdges = append(f.newEdges, [2]NodeID{e.From, e.To})
	return nil
}

func (f *fsmApply) loadEdge(id EdgeID) (*Edge, error) {
	data := f.tx.Bucket(bucketEdges).Get(encodeEdgeID(id))
	if data == nil {
		return nil, fmt.Errorf("%w: edge %d", ErrNotFound, id)
	}
	return decodeEdge(data)
}

func (f *fsmApply) deleteEdge(id EdgeID) error {
	tx := f.tx
	e, err := f.loadEdge(id)
	if err != nil {
		return err
	}
	if err := tx.Bucket(bucketEdges).Delete(encodeEdgeID(id)); err != nil {
		return err
	}
	if err := tx.Bucket(bucketAdjOut).Delete(encodeAdjKey(e.From, id)); err != nil {
		return err
	}
	if err := tx.Bucket(bucketAdjIn).Delete(encodeAdjKey(e.To, id)); err != nil {
		return err
	}
	if err := tx.Bucket(bucketIdxEdgeTyp).Delete(encodeIndexKey(e.Label, uint64(id))); err != nil {
		return err
	}
	f.edgeDelta--
	return nil
}

func (f *fsmApply) updateEdge(id EdgeID, props Props) error {
	e, err := f.loadEdge(id)
	if err != nil {
		return err
	}
	merged := make(Props, len(e.Props)+len(props))
	for k, v := range e.Props {
		merged[k] = v
	}
	for k, v := range props {
		merged[k] = v
	}
	e.Props = merged
	data, err := encodeEdge(e)
	if err != nil {
		return err
	}
	return f.tx.Bucket(bucketEdges).Put(encodeEdgeID(id), data)
}

// ---------------------------------------------------------------------------
// Schema. Each schema command runs in its own transaction (see
// ApplyRaftBatch); the in-memory registry changes after commit. Definitions
// are persisted in bucketSchema so that an index with no entries survives a
// restart (discoverIndexes alone would forget it and the node would stop
// indexing that property, diverging from its peers).
// ---------------------------------------------------------------------------

func (f *fsmApply) schemaBucket() (*bolt.Bucket, error) {
	return f.tx.Bucket(bucketSchema), nil
}

func (f *fsmApply) createIndex(prop string) error {
	if prop == "" {
		return fmt.Errorf("graphdb: index property name is empty")
	}
	sb, err := f.schemaBucket()
	if err != nil {
		return err
	}
	if err := sb.Put([]byte(schemaIndexPrefix+prop), nil); err != nil {
		return err
	}
	if err := sb.Put([]byte(schemaRangePrefix+prop), nil); err != nil {
		return err
	}
	if err := buildPropertyIndexInTx(f.tx, prop); err != nil {
		return err
	}
	f.afterCommit = append(f.afterCommit, func() {
		f.db.indexedProps.Store(prop, true)
		f.db.rangeIndexedProps.Store(prop, true)
	})
	return nil
}

func (f *fsmApply) dropIndex(prop string) error {
	sb, err := f.schemaBucket()
	if err != nil {
		return err
	}
	if err := sb.Delete([]byte(schemaIndexPrefix + prop)); err != nil {
		return err
	}
	if err := sb.Delete([]byte(schemaRangePrefix + prop)); err != nil {
		return err
	}
	if err := deletePrefix(f.tx.Bucket(bucketIdxProp), []byte(prop+":")); err != nil {
		return err
	}
	if err := deletePrefix(f.tx.Bucket(bucketIdxRange), rangeKeyPrefix(prop)); err != nil {
		return err
	}
	f.afterCommit = append(f.afterCommit, func() {
		f.db.indexedProps.Delete(prop)
		f.db.rangeIndexedProps.Delete(prop)
	})
	return nil
}

func (f *fsmApply) createCompositeIndex(props []string) error {
	if len(props) < 2 {
		return fmt.Errorf("graphdb: composite index requires at least 2 properties")
	}
	def := newCompositeIndexDef(props)
	sb, err := f.schemaBucket()
	if err != nil {
		return err
	}
	if err := sb.Put([]byte(schemaCompositePrefix+def.Key), nil); err != nil {
		return err
	}
	idx := f.tx.Bucket(bucketIdxComposite)
	err = f.tx.Bucket(bucketNodes).ForEach(func(k, v []byte) error {
		p, err := decodeProps(v)
		if err != nil {
			return nil
		}
		if key := buildCompositeKey(def, p, decodeNodeID(k)); key != nil {
			return idx.Put(key, nil)
		}
		return nil
	})
	if err != nil {
		return err
	}
	f.afterCommit = append(f.afterCommit, func() { f.db.compositeIndexes.Store(def.Key, def) })
	return nil
}

func (f *fsmApply) dropCompositeIndex(props []string) error {
	def := newCompositeIndexDef(props)
	sb, err := f.schemaBucket()
	if err != nil {
		return err
	}
	if err := sb.Delete([]byte(schemaCompositePrefix + def.Key)); err != nil {
		return err
	}
	if err := deletePrefix(f.tx.Bucket(bucketIdxComposite), compositeDefPrefix(def)); err != nil {
		return err
	}
	f.afterCommit = append(f.afterCommit, func() { f.db.compositeIndexes.Delete(def.Key) })
	return nil
}

func (f *fsmApply) createUniqueConstraint(label, property string) error {
	if label == "" || property == "" {
		return fmt.Errorf("graphdb: unique constraint needs a label and a property")
	}
	tx := f.tx
	uc := UniqueConstraint{Label: label, Property: property}
	if tx.Bucket(bucketUniqueMeta).Get(encodeConstraintMetaKey(label, property)) != nil {
		return nil // idempotent
	}
	seen := map[string]NodeID{}
	nodes := tx.Bucket(bucketNodes)
	prefix := encodeLabelIndexPrefix(label)
	c := tx.Bucket(bucketIdxNodeLabel).Cursor()
	for k, _ := c.Seek(prefix); k != nil && bytes.HasPrefix(k, prefix); k, _ = c.Next() {
		if len(k) < len(prefix)+8 {
			continue
		}
		id := decodeNodeID(k[len(prefix):])
		data := nodes.Get(encodeNodeID(id))
		if data == nil {
			continue
		}
		props, err := decodeProps(data)
		if err != nil {
			continue
		}
		val, ok := props[property]
		if !ok {
			continue
		}
		valStr := fmt.Sprintf("%v", val)
		if other, dup := seen[valStr]; dup {
			return fmt.Errorf("%w: label=%s property=%s value=%q (nodes %d and %d)",
				ErrUniqueConstraintViolation, label, property, valStr, other, id)
		}
		seen[valStr] = id
	}
	idx := tx.Bucket(bucketIdxUnique)
	for valStr, id := range seen {
		if err := idx.Put(encodeUniqueKey(label, property, valStr), encodeNodeID(id)); err != nil {
			return err
		}
	}
	if err := tx.Bucket(bucketUniqueMeta).Put(encodeConstraintMetaKey(label, property), nil); err != nil {
		return err
	}
	f.afterCommit = append(f.afterCommit, func() { f.db.uniqueConstraints.Store(uc.constraintKey(), uc) })
	return nil
}

func (f *fsmApply) dropUniqueConstraint(label, property string) error {
	tx := f.tx
	uc := UniqueConstraint{Label: label, Property: property}
	if err := deletePrefix(tx.Bucket(bucketIdxUnique), encodeUniquePrefix(label, property)); err != nil {
		return err
	}
	if err := tx.Bucket(bucketUniqueMeta).Delete(encodeConstraintMetaKey(label, property)); err != nil {
		return err
	}
	f.afterCommit = append(f.afterCommit, func() { f.db.uniqueConstraints.Delete(uc.constraintKey()) })
	return nil
}

func deletePrefix(b *bolt.Bucket, prefix []byte) error {
	c := b.Cursor()
	var keys [][]byte
	for k, _ := c.Seek(prefix); k != nil && bytes.HasPrefix(k, prefix); k, _ = c.Next() {
		keys = append(keys, append([]byte(nil), k...))
	}
	for _, k := range keys {
		if err := b.Delete(k); err != nil {
			return err
		}
	}
	return nil
}

// putSchema records (present=true) or removes an index definition in the
// primary shard's schema bucket (standalone write path).
func (db *DB) putSchema(key string, present bool) error {
	return db.primaryShard().writeUpdate(context.Background(), func(tx *bolt.Tx) error {
		b := tx.Bucket(bucketSchema)
		if present {
			return b.Put([]byte(key), nil)
		}
		return b.Delete([]byte(key))
	})
}

// discoverSchema restores the index registries on Open.
//
// Databases created by this version keep index definitions in bucketSchema
// (marked by schemaMarker) and load them from there only. Older databases
// fall back to inferring definitions from index entries; that inference
// misses indexes without entries and can invent composite indexes from
// value bytes, so it is never used once the marker exists.
func (db *DB) discoverSchema() {
	primary := db.primaryShard()
	authoritative := false
	_ = primary.bdb().Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucketSchema)
		if b.Get(schemaMarker) != nil {
			authoritative = true
			return nil
		}
		for _, s := range db.shards {
			if !s.isEmptyOfIndexes() {
				return nil // legacy database
			}
		}
		authoritative = true
		return b.Put(schemaMarker, nil) // fresh database
	})
	if !authoritative {
		db.discoverIndexes()
		db.discoverCompositeIndexes()
	}
	_ = primary.view(func(tx *bolt.Tx) error {
		return tx.Bucket(bucketSchema).ForEach(func(k, _ []byte) error {
			key := string(k)
			switch {
			case len(key) > len(schemaIndexPrefix) && key[:len(schemaIndexPrefix)] == schemaIndexPrefix:
				db.indexedProps.Store(key[len(schemaIndexPrefix):], true)
			case len(key) > len(schemaRangePrefix) && key[:len(schemaRangePrefix)] == schemaRangePrefix:
				db.rangeIndexedProps.Store(key[len(schemaRangePrefix):], true)
			case len(key) > len(schemaCompositePrefix) && key[:len(schemaCompositePrefix)] == schemaCompositePrefix:
				var props []string
				for _, p := range bytes.Split([]byte(key[len(schemaCompositePrefix):]), []byte{0}) {
					if len(p) > 0 {
						props = append(props, string(p))
					}
				}
				if len(props) >= 2 {
					def := newCompositeIndexDef(props)
					db.compositeIndexes.Store(def.Key, def)
				}
			}
			return nil
		})
	})
}

// StateChecksum returns a SHA-256 over the replicated contents of the
// database: every bucket except node-local bookkeeping in bucketMeta (only
// the Raft keys of bucketMeta are included). Replicas that applied the same
// Raft log prefix must return the same value.
func (db *DB) StateChecksum() (applied uint64, sum string, err error) {
	db.raftFSM.mu.Lock() // a consistent point: no apply in progress
	defer db.raftFSM.mu.Unlock()
	h := sha256.New()
	var lenBuf [8]byte
	write := func(b []byte) {
		binary.BigEndian.PutUint64(lenBuf[:], uint64(len(b)))
		h.Write(lenBuf[:])
		h.Write(b)
	}
	for _, s := range db.shards {
		err = s.view(func(tx *bolt.Tx) error {
			return tx.ForEach(func(name []byte, b *bolt.Bucket) error {
				write(name)
				return b.ForEach(func(k, v []byte) error {
					if bytes.Equal(name, bucketMeta) && !bytes.HasPrefix(k, []byte("raft_")) {
						return nil
					}
					write(k)
					write(v)
					return nil
				})
			})
		})
		if err != nil {
			return 0, "", err
		}
	}
	return db.raftFSM.applied, hex.EncodeToString(h.Sum(nil)), nil
}

// isEmptyOfIndexes reports whether the shard has no property or composite
// index entries (and so nothing a legacy discovery could find).
func (s *shard) isEmptyOfIndexes() bool {
	empty := true
	_ = s.view(func(tx *bolt.Tx) error {
		for _, name := range [][]byte{bucketIdxProp, bucketIdxRange, bucketIdxComposite} {
			if k, _ := tx.Bucket(name).Cursor().First(); k != nil {
				empty = false
			}
		}
		return nil
	})
	return empty
}
