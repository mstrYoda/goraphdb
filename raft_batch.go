package graphdb

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
)

// ---------------------------------------------------------------------------
// Buffered writes (design 0001, P2 — atomic writes)
//
// In Raft mode a Tx or a Cypher write query does not touch bbolt while it
// runs. Its mutations are recorded in a raftBatch and proposed as ONE
// multi-op Raft command at commit. The state machine applies a command in
// one bbolt transaction and drops it entirely if any op fails, so on every
// node the request applies completely or not at all.
//
// Reads inside the batch see its own writes through an overlay of the nodes
// it created or changed. Validation here (missing node, ...) only gives an
// early error: the state machine validates again against the state at
// commit time (optimistic isolation), so a concurrent write that conflicts
// (deleted endpoint, unique-constraint clash) makes the commit fail without
// applying anything.
// ---------------------------------------------------------------------------

type raftBatch struct {
	db  *DB
	ctx context.Context

	ops       []any            // (OpType, payload) pairs
	view      map[NodeID]*Node // nodes created or changed by the batch
	gone      map[NodeID]bool  // nodes deleted by the batch
	goneEdges map[EdgeID]bool  // edges deleted by the batch
	newEdges  map[EdgeID]*Edge // edges created by the batch
	nodesAdd  int
	edgesAdd  int
}

func newRaftBatch(db *DB, ctx context.Context) *raftBatch {
	return &raftBatch{
		db:        db,
		ctx:       ctx,
		view:      map[NodeID]*Node{},
		gone:      map[NodeID]bool{},
		goneEdges: map[EdgeID]bool{},
		newEdges:  map[EdgeID]*Edge{},
	}
}

func (b *raftBatch) add(op OpType, payload any) { b.ops = append(b.ops, op, payload) }

func cloneNode(n *Node) *Node {
	return &Node{ID: n.ID, Labels: slices.Clone(n.Labels), Props: maps.Clone(n.Props)}
}

// node returns the batch's view of a node (a copy the caller may modify).
func (b *raftBatch) node(id NodeID) (*Node, error) {
	if b.gone[id] {
		return nil, fmt.Errorf("%w: node %d", ErrNotFound, id)
	}
	if n, ok := b.view[id]; ok {
		return cloneNode(n), nil
	}
	n, err := b.db.getNode(id)
	if err != nil {
		return nil, fmt.Errorf("%w: node %d", ErrNotFound, id)
	}
	return cloneNode(n), nil
}

func (b *raftBatch) addNode(labels []string, props Props) (*Node, error) {
	id, err := b.db.raftNodeID(b.ctx)
	if err != nil {
		return nil, err
	}
	props = maps.Clone(props)
	if props == nil {
		props = Props{}
	}
	if len(labels) > 0 {
		b.add(OpAddNodeWithLabels, WALAddNodeWithLabels{ID: id, Labels: labels, Props: props})
	} else {
		b.add(OpAddNode, WALAddNode{ID: id, Props: props})
	}
	n := &Node{ID: id, Labels: slices.Clone(labels), Props: props}
	b.view[id] = n
	b.nodesAdd++
	return cloneNode(n), nil
}

func (b *raftBatch) addEdge(from, to NodeID, label string, props Props) (*Edge, error) {
	for _, id := range []NodeID{from, to} {
		if _, err := b.node(id); err != nil {
			return nil, err
		}
	}
	id, err := b.db.raftEdgeID(b.ctx)
	if err != nil {
		return nil, err
	}
	props = maps.Clone(props)
	b.add(OpAddEdge, WALAddEdge{ID: id, From: from, To: to, Label: label, Props: props})
	e := &Edge{ID: id, From: from, To: to, Label: label, Props: props}
	b.newEdges[id] = e
	b.edgesAdd++
	return e, nil
}

// updateNode merges props into the node (merge) or replaces them.
func (b *raftBatch) updateNode(id NodeID, props Props, merge bool) error {
	n, err := b.node(id)
	if err != nil {
		return err
	}
	props = maps.Clone(props)
	if merge {
		b.add(OpUpdateNode, WALUpdateNode{ID: id, Props: props})
		n.Props = mergeProps(n.Props, props)
	} else {
		b.add(OpSetNodeProps, WALSetNodeProps{ID: id, Props: props})
		n.Props = maps.Clone(props)
	}
	b.view[id] = n
	return nil
}

func (b *raftBatch) addLabels(id NodeID, labels []string) error {
	n, err := b.node(id)
	if err != nil {
		return err
	}
	if len(labels) == 0 {
		return nil
	}
	b.add(OpAddLabel, WALAddLabel{ID: id, Labels: labels})
	for _, l := range labels {
		if !slices.Contains(n.Labels, l) {
			n.Labels = append(n.Labels, l)
		}
	}
	b.view[id] = n
	return nil
}

func (b *raftBatch) removeLabels(id NodeID, labels []string) error {
	n, err := b.node(id)
	if err != nil {
		return err
	}
	if len(labels) == 0 {
		return nil
	}
	b.add(OpRemoveLabel, WALRemoveLabel{ID: id, Labels: labels})
	n.Labels = slices.DeleteFunc(n.Labels, func(l string) bool { return slices.Contains(labels, l) })
	b.view[id] = n
	return nil
}

// setVector stores an encoded vector, or removes it if data is empty.
func (b *raftBatch) setVector(id NodeID, property string, data []byte) error {
	if _, err := b.node(id); err != nil {
		return err
	}
	b.add(OpSetVector, WALSetVector{ID: id, Property: property, Data: data})
	return nil
}

// deleteNode deletes a node and all its edges (detach delete). Deleting a
// node the batch already deleted is a no-op.
func (b *raftBatch) deleteNode(id NodeID) error {
	if b.gone[id] {
		return nil
	}
	if _, err := b.node(id); err != nil {
		return err
	}
	b.add(OpDetachDeleteNode, WALDetachDeleteNode{ID: id})
	b.gone[id] = true
	delete(b.view, id)
	return nil
}

// deleteEdge deletes an edge. Deleting an edge the batch already deleted,
// or whose endpoint it deleted (cascade), is a no-op.
func (b *raftBatch) deleteEdge(id EdgeID) error {
	if b.goneEdges[id] {
		return nil
	}
	e, ok := b.newEdges[id]
	if !ok {
		var err error
		if e, err = b.db.getEdge(id); err != nil {
			return fmt.Errorf("%w: edge %d", ErrNotFound, id)
		}
	}
	b.goneEdges[id] = true
	if b.gone[e.From] || b.gone[e.To] {
		return nil
	}
	b.add(OpDeleteEdge, WALDeleteEdge{ID: id})
	return nil
}

func (b *raftBatch) updateEdge(id EdgeID, props Props) error {
	if b.goneEdges[id] {
		return fmt.Errorf("%w: edge %d", ErrNotFound, id)
	}
	b.add(OpUpdateEdge, WALUpdateEdge{ID: id, Props: maps.Clone(props)})
	return nil
}

// empty reports whether the batch has no mutations.
func (b *raftBatch) empty() bool { return len(b.ops) == 0 }

// commit proposes the batch as one atomic command.
func (b *raftBatch) commit() (RaftResult, error) {
	if b.empty() {
		return RaftResult{}, nil
	}
	res, err := b.db.propose(b.ctx, b.ops...)
	if err != nil {
		if res.Err != nil && len(b.ops) > 2 {
			// The state machine rejected a multi-op command.
			return res, fmt.Errorf("%w: %w", ErrTxConflict, err)
		}
		return res, err
	}
	if m := b.db.metrics; m != nil {
		m.NodesCreated.Add(uint64(b.nodesAdd))
		m.EdgesCreated.Add(uint64(b.edgesAdd))
	}
	return res, nil
}

// ErrTxConflict is returned by Commit when the state machine rejected the
// transaction because the data changed since it was read (for example an
// endpoint was deleted or a unique value was taken). Nothing was applied.
var ErrTxConflict = errors.New("graphdb: transaction rejected at commit; nothing was applied")
