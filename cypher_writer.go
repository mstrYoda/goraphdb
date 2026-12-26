package graphdb

import (
	"context"
	"fmt"
)

// cypherWriter is the mutation surface used by Cypher write queries
// (CREATE, MERGE, MATCH ... SET / REMOVE / DELETE).
//
// In Raft mode it is a raftBatch: the whole query becomes one Raft command
// at commit, so a query that fails midway applies nothing on any node. In
// the other modes mutations are applied as they run (each one atomic on its
// own), as before.
//
// Both implementations make repeated deletes within one query no-ops: a node
// matched by several rows, or an edge already removed because its endpoint
// was deleted, does not fail the query.
type cypherWriter interface {
	addNode(labels []string, props Props) (*Node, error)
	addEdge(from, to NodeID, label string, props Props) (*Edge, error)
	updateNode(id NodeID, props Props) error
	updateEdge(id EdgeID, props Props) error
	addLabels(id NodeID, labels []string) error
	removeLabels(id NodeID, labels []string) error
	setVector(id NodeID, property string, v Vector) error
	deleteNode(id NodeID) error
	deleteEdge(id EdgeID) error
	commit() error
}

// atomicWrites reports whether a statement is stored in one step.
func (db *DB) atomicWrites() bool {
	return db.RaftMode() || len(db.shards) == 1 && db.wal == nil
}

func (db *DB) newCypherWriter(ctx context.Context) cypherWriter {
	if b, ok := ctx.Value(sharedCypherBatchKey{}).(*batchCypherWriter); ok && b != nil {
		return sharedBatchCypherWriter{b: b}
	}
	if db.RaftMode() {
		return raftCypherWriter{newRaftBatch(db, ctx)}
	}
	// Single-shard standalone writes are buffered and committed atomically in
	// one bbolt transaction. Multi-shard and replication-WAL modes retain the
	// sequential direct writer (WAL ordering and cross-shard routing).
	if db.atomicWrites() {
		return db.newBatchCypherWriter(ctx)
	}
	return &directCypherWriter{w: db.Writer(ctx), db: db}
}

type raftCypherWriter struct{ b *raftBatch }

func (w raftCypherWriter) addNode(labels []string, props Props) (*Node, error) {
	return w.b.addNode(labels, props)
}
func (w raftCypherWriter) addEdge(from, to NodeID, label string, props Props) (*Edge, error) {
	return w.b.addEdge(from, to, label, props)
}
func (w raftCypherWriter) updateNode(id NodeID, props Props) error {
	return w.b.updateNode(id, props, true)
}
func (w raftCypherWriter) updateEdge(id EdgeID, props Props) error { return w.b.updateEdge(id, props) }
func (w raftCypherWriter) addLabels(id NodeID, labels []string) error {
	return w.b.addLabels(id, labels)
}
func (w raftCypherWriter) removeLabels(id NodeID, labels []string) error {
	return w.b.removeLabels(id, labels)
}
func (w raftCypherWriter) setVector(id NodeID, property string, v Vector) error {
	data, err := encodeVector(v)
	if err != nil {
		return err
	}
	return w.b.setVector(id, property, data)
}
func (w raftCypherWriter) deleteNode(id NodeID) error { return w.b.deleteNode(id) }
func (w raftCypherWriter) deleteEdge(id EdgeID) error { return w.b.deleteEdge(id) }
func (w raftCypherWriter) commit() error {
	_, err := w.b.commit()
	return err
}

type directCypherWriter struct {
	w         Writer
	db        *DB
	gone      map[NodeID]bool
	goneEdges map[EdgeID]bool
}

func (d *directCypherWriter) addNode(labels []string, props Props) (*Node, error) {
	var id NodeID
	var err error
	if len(labels) > 0 {
		id, err = d.w.AddNodeWithLabels(labels, props)
	} else {
		id, err = d.w.AddNode(props)
	}
	if err != nil {
		return nil, err
	}
	// Avoid a redundant storage/cache read: we already know the exact node
	// that was just committed; return an isolated copy for query bindings.
	return cloneNode(&Node{ID: id, Labels: labels, Props: props}), nil
}

func (d *directCypherWriter) addEdge(from, to NodeID, label string, props Props) (*Edge, error) {
	id, err := d.w.AddEdge(from, to, label, props)
	if err != nil {
		return nil, err
	}
	return &Edge{ID: id, From: from, To: to, Label: label, Props: props}, nil
}

func (d *directCypherWriter) updateNode(id NodeID, props Props) error {
	return d.w.UpdateNode(id, props)
}

func (d *directCypherWriter) updateEdge(id EdgeID, props Props) error {
	return d.w.UpdateEdge(id, props)
}

func (d *directCypherWriter) addLabels(id NodeID, labels []string) error {
	return d.db.AddLabel(id, labels...)
}

func (d *directCypherWriter) removeLabels(id NodeID, labels []string) error {
	return d.w.RemoveLabel(id, labels...)
}

func (d *directCypherWriter) setVector(id NodeID, property string, v Vector) error {
	return d.db.SetVector(d.w.ctx, id, property, v)
}

func (d *directCypherWriter) deleteNode(id NodeID) error {
	if d.gone[id] {
		return nil
	}
	// DeleteNode removes the node's edges too; remember them so a later
	// DELETE of one of those edges in the same query is a no-op.
	edges, _ := d.db.getEdgesForNode(id, Both)
	if err := d.w.DeleteNode(id); err != nil {
		return err
	}
	if d.gone == nil {
		d.gone = make(map[NodeID]bool)
	}
	d.gone[id] = true
	if len(edges) > 0 {
		if d.goneEdges == nil {
			d.goneEdges = make(map[EdgeID]bool)
		}
		for _, e := range edges {
			d.goneEdges[e.ID] = true
		}
	}
	return nil
}

func (d *directCypherWriter) deleteEdge(id EdgeID) error {
	if d.goneEdges[id] {
		return nil
	}
	if err := d.w.DeleteEdge(id); err != nil {
		return fmt.Errorf("delete edge %d: %w", id, err)
	}
	if d.goneEdges == nil {
		d.goneEdges = make(map[EdgeID]bool)
	}
	d.goneEdges[id] = true
	return nil
}

func (d *directCypherWriter) commit() error { return nil }
