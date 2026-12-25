package graphdb

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
)

// ---------------------------------------------------------------------------
// Raft-mode write path (design 0001, P1)
//
// When a RaftProposer is installed (cluster started with -replication=raft),
// every public write method builds a RaftCommand and proposes it instead of
// writing bbolt directly. The proposer returns once the command is committed
// by a majority and applied by this node's state machine (durability
// "majority"), or once the leader has accepted it (durability "async").
// The state machine (raft_fsm.go) is the only code that mutates data.
// ---------------------------------------------------------------------------

// WriteDurability selects when a write is acknowledged in Raft mode.
type WriteDurability uint8

const (
	// DurabilityDefault uses the cluster default (see Options).
	DurabilityDefault WriteDurability = iota
	// DurabilityMajority acknowledges after a majority stored the command
	// and this node applied it. Acknowledged writes survive any minority
	// failure, including the leader's.
	DurabilityMajority
	// DurabilityAsync acknowledges once the leader accepted the command.
	// The write can be lost if the leader fails before replicating it, and
	// state machine rejections (unique constraint, missing node) are not
	// reported to the caller.
	DurabilityAsync
)

// ParseWriteDurability parses "majority" / "async" ("" = default).
func ParseWriteDurability(s string) (WriteDurability, error) {
	switch s {
	case "":
		return DurabilityDefault, nil
	case "majority":
		return DurabilityMajority, nil
	case "async":
		return DurabilityAsync, nil
	}
	return 0, fmt.Errorf("graphdb: unknown write durability %q (want majority or async)", s)
}

func (d WriteDurability) String() string {
	switch d {
	case DurabilityMajority:
		return "majority"
	case DurabilityAsync:
		return "async"
	}
	return "default"
}

// ErrWriteOutcomeUnknown is returned when leadership was lost while a write
// was in flight: it may or may not have been committed.
var ErrWriteOutcomeUnknown = errors.New("graphdb: leadership lost while write was in flight; outcome unknown")

// RaftProposer replicates commands through Raft. Implemented by the
// replication package.
type RaftProposer interface {
	// Propose submits cmd and waits according to d. For DurabilityMajority
	// the result is the state machine's result for the command (its Err is
	// also returned as the error). Returns ErrReadOnlyReplica (wrapped) if
	// this node is not the leader.
	Propose(ctx context.Context, cmd []byte, d WriteDurability) (RaftResult, error)
}

type proposerBox struct{ p RaftProposer }

// SetRaftProposer switches the database to Raft-replicated writes. With nil it
// becomes a standalone database again, whose writes no other node gets: do not
// use that to stop a cluster member. Requires ShardCount = 1 and no WAL.
func (db *DB) SetRaftProposer(p RaftProposer) error {
	if p == nil {
		db.raftProposer.Store(nil)
		return nil
	}
	if len(db.shards) != 1 {
		return fmt.Errorf("graphdb: Raft replication requires ShardCount = 1 (have %d)", len(db.shards))
	}
	if db.wal != nil {
		return fmt.Errorf("graphdb: Raft replication replaces the WAL; open the database with EnableWAL = false")
	}
	db.raftProposer.Store(&proposerBox{p: p})
	return nil
}

func (db *DB) proposer() RaftProposer {
	if b := db.raftProposer.Load(); b != nil {
		return b.p
	}
	return nil
}

// RaftMode reports whether writes are replicated through Raft.
func (db *DB) RaftMode() bool { return db.proposer() != nil }

type durabilityKey struct{}

// WithWriteDurability returns a context that makes writes issued through
// db.Writer(ctx) use durability d.
func WithWriteDurability(ctx context.Context, d WriteDurability) context.Context {
	return context.WithValue(ctx, durabilityKey{}, d)
}

// DurabilityFrom returns the write durability carried by ctx.
func DurabilityFrom(ctx context.Context) WriteDurability {
	if d, ok := ctx.Value(durabilityKey{}).(WriteDurability); ok {
		return d
	}
	return DurabilityDefault
}

func (db *DB) propose(ctx context.Context, ops ...any) (RaftResult, error) {
	if db.isClosed() {
		return RaftResult{}, fmt.Errorf("graphdb: database is closed")
	}
	p := db.proposer()
	if p == nil {
		return RaftResult{}, fmt.Errorf("%w: Raft replication stopped", ErrReadOnlyReplica)
	}
	cmd, err := NewRaftCommand(ops...)
	if err != nil {
		return RaftResult{}, err
	}
	res, err := p.Propose(ctx, cmd, DurabilityFrom(ctx))
	if err == nil && res.Index > 0 {
		if t := WriteIndexFrom(ctx); t != nil {
			t.Observe(res.Index)
		}
	}
	return res, err
}

// ---------------------------------------------------------------------------
// Write index tokens (read-your-writes)
// ---------------------------------------------------------------------------

// WriteIndex collects the highest Raft log index of the writes issued with a
// context (see WithWriteIndex). A client that reads from another node can
// pass it along so that node waits until it has applied the write first.
type WriteIndex struct{ v atomic.Uint64 }

// Observe records index if it is higher than the current value.
func (w *WriteIndex) Observe(index uint64) {
	for {
		cur := w.v.Load()
		if index <= cur || w.v.CompareAndSwap(cur, index) {
			return
		}
	}
}

// Get returns the highest index observed (0 = none).
func (w *WriteIndex) Get() uint64 { return w.v.Load() }

type writeIndexKey struct{}

// WithWriteIndex returns a context whose Raft-mode writes record their log
// index in w. Writes acknowledged with async durability record nothing.
func WithWriteIndex(ctx context.Context, w *WriteIndex) context.Context {
	return context.WithValue(ctx, writeIndexKey{}, w)
}

// WriteIndexFrom returns the WriteIndex carried by ctx, or nil.
func WriteIndexFrom(ctx context.Context) *WriteIndex {
	w, _ := ctx.Value(writeIndexKey{}).(*WriteIndex)
	return w
}

// ---------------------------------------------------------------------------
// ID blocks
// ---------------------------------------------------------------------------

const raftIDBlockSize = 1024

// raftIDAlloc hands out IDs from blocks reserved through the Raft log. Every
// reservation is a committed log entry, so a block belongs to exactly one
// node forever: no barrier or reset is needed on leader change, and a former
// leader that still holds a block simply cannot propose with it any more.
type raftIDAlloc struct {
	mu                sync.Mutex
	nodeNext, nodeEnd uint64
	edgeNext, edgeEnd uint64
}

// raftAllocIDs returns n node IDs (edges=false) or edge IDs (edges=true).
func (db *DB) raftAllocIDs(ctx context.Context, n int, edges bool) ([]uint64, error) {
	a := &db.raftIDs
	a.mu.Lock()
	defer a.mu.Unlock()
	next, end := &a.nodeNext, &a.nodeEnd
	if edges {
		next, end = &a.edgeNext, &a.edgeEnd
	}
	ids := make([]uint64, 0, n)
	for len(ids) < n {
		if *next >= *end {
			want := max(raftIDBlockSize, n-len(ids))
			req := WALReserveIDs{Nodes: uint32(want)}
			if edges {
				req = WALReserveIDs{Edges: uint32(want)}
			}
			// Reservations must be durable before IDs are used.
			res, err := db.propose(WithWriteDurability(ctx, DurabilityMajority), OpReserveIDs, req)
			if err != nil {
				return nil, err
			}
			if edges {
				*next = uint64(res.EdgeIDStart)
			} else {
				*next = uint64(res.NodeIDStart)
			}
			*end = *next + uint64(want)
		}
		ids = append(ids, *next)
		*next++
	}
	return ids, nil
}

func (db *DB) raftNodeID(ctx context.Context) (NodeID, error) {
	ids, err := db.raftAllocIDs(ctx, 1, false)
	if err != nil {
		return 0, err
	}
	return NodeID(ids[0]), nil
}

func (db *DB) raftEdgeID(ctx context.Context) (EdgeID, error) {
	ids, err := db.raftAllocIDs(ctx, 1, true)
	if err != nil {
		return 0, err
	}
	return EdgeID(ids[0]), nil
}

// ---------------------------------------------------------------------------
// Operations
// ---------------------------------------------------------------------------

func (db *DB) raftAddNode(ctx context.Context, labels []string, props Props) (NodeID, error) {
	id, err := db.raftNodeID(ctx)
	if err != nil {
		return 0, err
	}
	if len(labels) > 0 {
		_, err = db.propose(ctx, OpAddNodeWithLabels, WALAddNodeWithLabels{ID: id, Labels: labels, Props: props})
	} else {
		_, err = db.propose(ctx, OpAddNode, WALAddNode{ID: id, Props: props})
	}
	if err != nil {
		return 0, err
	}
	if db.metrics != nil {
		db.metrics.NodesCreated.Add(1)
	}
	return id, nil
}

func (db *DB) raftAddNodeBatch(ctx context.Context, propsList []Props) ([]NodeID, error) {
	raw, err := db.raftAllocIDs(ctx, len(propsList), false)
	if err != nil {
		return nil, err
	}
	ids := make([]NodeID, len(raw))
	nodes := make([]WALBatchNode, len(raw))
	for i, id := range raw {
		ids[i] = NodeID(id)
		nodes[i] = WALBatchNode{ID: NodeID(id), Props: propsList[i]}
	}
	if _, err := db.propose(ctx, OpAddNodeBatch, WALAddNodeBatch{Nodes: nodes}); err != nil {
		return nil, err
	}
	return ids, nil
}

func (db *DB) raftAddEdge(ctx context.Context, from, to NodeID, label string, props Props) (EdgeID, error) {
	id, err := db.raftEdgeID(ctx)
	if err != nil {
		return 0, err
	}
	if _, err := db.propose(ctx, OpAddEdge, WALAddEdge{ID: id, From: from, To: to, Label: label, Props: props}); err != nil {
		return 0, err
	}
	if db.metrics != nil {
		db.metrics.EdgesCreated.Add(1)
	}
	return id, nil
}

func (db *DB) raftAddEdgeBatch(ctx context.Context, edges []Edge) ([]EdgeID, error) {
	raw, err := db.raftAllocIDs(ctx, len(edges), true)
	if err != nil {
		return nil, err
	}
	ids := make([]EdgeID, len(raw))
	batch := make([]WALBatchEdge, len(raw))
	for i, id := range raw {
		ids[i] = EdgeID(id)
		edges[i].ID = EdgeID(id)
		e := edges[i]
		batch[i] = WALBatchEdge{ID: e.ID, From: e.From, To: e.To, Label: e.Label, Props: e.Props}
	}
	if _, err := db.propose(ctx, OpAddEdgeBatch, WALAddEdgeBatch{Edges: batch}); err != nil {
		return nil, err
	}
	return ids, nil
}

func (db *DB) raftOp(ctx context.Context, op OpType, payload any) error {
	_, err := db.propose(ctx, op, payload)
	return err
}

// ---------------------------------------------------------------------------
// Writer: write API bound to a context (per-request durability)
// ---------------------------------------------------------------------------

// Writer issues writes with the options carried by its context (see
// WithWriteDurability). Outside Raft mode it behaves exactly like the DB's
// own write methods.
type Writer struct {
	db  *DB
	ctx context.Context
}

// Writer returns a write API bound to ctx.
func (db *DB) Writer(ctx context.Context) Writer { return Writer{db: db, ctx: ctx} }

func (w Writer) raft() bool { return w.db.RaftMode() && w.db.writeGuard() == nil }

func (w Writer) AddNode(props Props) (NodeID, error) {
	if w.raft() {
		return w.db.raftAddNode(w.ctx, nil, props)
	}
	return w.db.AddNode(props)
}

func (w Writer) AddNodeWithLabels(labels []string, props Props) (NodeID, error) {
	if w.raft() {
		return w.db.raftAddNode(w.ctx, labels, props)
	}
	return w.db.AddNodeWithLabels(labels, props)
}

func (w Writer) AddEdge(from, to NodeID, label string, props Props) (EdgeID, error) {
	if w.raft() {
		return w.db.raftAddEdge(w.ctx, from, to, label, props)
	}
	return w.db.AddEdge(from, to, label, props)
}

func (w Writer) UpdateNode(id NodeID, props Props) error {
	if w.raft() {
		return w.db.raftOp(w.ctx, OpUpdateNode, WALUpdateNode{ID: id, Props: props})
	}
	return w.db.UpdateNode(id, props)
}

func (w Writer) SetNodeProps(id NodeID, props Props) error {
	if w.raft() {
		return w.db.raftOp(w.ctx, OpSetNodeProps, WALSetNodeProps{ID: id, Props: props})
	}
	return w.db.SetNodeProps(id, props)
}

func (w Writer) RemoveLabel(id NodeID, labels ...string) error {
	if w.raft() {
		return w.db.raftOp(w.ctx, OpRemoveLabel, WALRemoveLabel{ID: id, Labels: labels})
	}
	return w.db.RemoveLabel(id, labels...)
}

func (w Writer) DeleteNode(id NodeID) error {
	if w.raft() {
		return w.db.raftOp(w.ctx, OpDetachDeleteNode, WALDetachDeleteNode{ID: id})
	}
	return w.db.DeleteNode(id)
}

func (w Writer) DeleteEdge(id EdgeID) error {
	if w.raft() {
		return w.db.raftOp(w.ctx, OpDeleteEdge, WALDeleteEdge{ID: id})
	}
	return w.db.DeleteEdge(id)
}

func (w Writer) UpdateEdge(id EdgeID, props Props) error {
	if w.raft() {
		return w.db.raftOp(w.ctx, OpUpdateEdge, WALUpdateEdge{ID: id, Props: props})
	}
	return w.db.UpdateEdge(id, props)
}

// raftProposerCell is embedded in DB.
type raftProposerCell = atomic.Pointer[proposerBox]

// WriteAPI is the node/edge write surface shared by Writer and cluster
// routers (which forward to the leader when this node is a follower).
type WriteAPI interface {
	AddNode(props Props) (NodeID, error)
	AddEdge(from, to NodeID, label string, props Props) (EdgeID, error)
	DeleteNode(id NodeID) error
	DeleteEdge(id EdgeID) error
	UpdateNode(id NodeID, props Props) error
	UpdateEdge(id EdgeID, props Props) error
}

var _ WriteAPI = Writer{}

// ShardCount returns the number of bbolt shards.
func (db *DB) ShardCount() int { return len(db.shards) }

// SetRaftPeer replicates a cluster member's HTTP API address (empty addr
// removes it). Leader only.
func (db *DB) SetRaftPeer(ctx context.Context, id, httpAddr string) error {
	if !db.RaftMode() {
		return fmt.Errorf("graphdb: not in Raft mode")
	}
	return db.raftOp(WithWriteDurability(ctx, DurabilityMajority), OpSetClusterPeer, WALSetClusterPeer{ID: id, HTTPAddr: httpAddr})
}

// RaftPeers returns the member HTTP addresses recorded with SetRaftPeer.
func (db *DB) RaftPeers() map[string]string {
	out := map[string]string{}
	_ = db.shards[0].view(func(tx *bolt.Tx) error {
		c := tx.Bucket(bucketMeta).Cursor()
		p := []byte(metaRaftPeerPrefix)
		for k, v := c.Seek(p); k != nil && bytes.HasPrefix(k, p); k, v = c.Next() {
			out[string(k[len(p):])] = string(v)
		}
		return nil
	})
	return out
}
