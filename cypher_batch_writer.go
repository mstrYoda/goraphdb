package graphdb

import (
	"bytes"
	"context"
	"fmt"
	"maps"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
	"github.com/vmihailenco/msgpack/v5"
)

// batchCypherWriter buffers every mutation of a standalone single-shard
// Cypher write query and commits them atomically in ONE bbolt transaction.
// This gives standalone Cypher writes the same all-or-nothing semantics as
// Raft mode and avoids one fsync per created/deleted entity.
type batchCypherWriter struct {
	db        *DB
	ctx       context.Context
	ops       []directWriteOp
	gone      map[NodeID]bool
	goneEdges map[EdgeID]bool
}

type directWriteOpKind uint8

const (
	directOpAddNode directWriteOpKind = iota
	directOpAddEdge
	directOpUpdateNode
	directOpUpdateEdge
	directOpAddLabels
	directOpRemoveLabels
	directOpSetVector
	directOpDeleteNode
	directOpDeleteEdge
)

type directWriteOp struct {
	kind      directWriteOpKind
	nodeID    NodeID
	edgeID    EdgeID
	from      NodeID
	to        NodeID
	labels    []string
	label     string
	props     Props
	nodeData  []byte // pre-encoded outside the write transaction
	labelData []byte
	edgeData  []byte
	vecData   []byte // vector stored under property label
}

type directWriteStats struct {
	nodeDelta    int64
	edgeDelta    int64
	nodesCreated int
	edgesCreated int
	nodesDeleted int
	edgesDeleted int

	touched      []NodeID
	updatedNodes []NodeID
	deletedNodes []NodeID
	deletedEdges map[EdgeID]bool
	createdNodes []*Node
	addedEdges   [][2]NodeID
}

func (db *DB) newBatchCypherWriter(ctx context.Context) *batchCypherWriter {
	if ctx == nil {
		ctx = context.Background()
	}
	return &batchCypherWriter{db: db, ctx: ctx}
}

func (d *batchCypherWriter) addNode(labels []string, props Props) (*Node, error) {
	id := d.db.primaryShard().allocNodeID()
	data, err := encodeProps(props)
	if err != nil {
		return nil, fmt.Errorf("graphdb: failed to encode node properties: %w", err)
	}
	var labelData []byte
	if len(labels) > 0 {
		labelData, err = msgpack.Marshal(labels)
		if err != nil {
			return nil, fmt.Errorf("graphdb: failed to encode labels: %w", err)
		}
	}
	d.ops = append(d.ops, directWriteOp{
		kind:      directOpAddNode,
		nodeID:    id,
		labels:    labels,
		props:     props,
		nodeData:  data,
		labelData: labelData,
	})
	return cloneNode(&Node{ID: id, Labels: labels, Props: props}), nil
}

func (d *batchCypherWriter) addEdge(from, to NodeID, label string, props Props) (*Edge, error) {
	id := d.db.primaryShard().allocEdgeID()
	edge := &Edge{ID: id, From: from, To: to, Label: label, Props: props}
	edgeData, err := encodeEdge(edge)
	if err != nil {
		return nil, err
	}
	d.ops = append(d.ops, directWriteOp{
		kind:     directOpAddEdge,
		edgeID:   id,
		from:     from,
		to:       to,
		label:    label,
		edgeData: edgeData,
	})
	return &Edge{ID: id, From: from, To: to, Label: label, Props: clonePropsMap(props)}, nil
}

func (d *batchCypherWriter) updateNode(id NodeID, props Props) error {
	d.ops = append(d.ops, directWriteOp{
		kind:   directOpUpdateNode,
		nodeID: id,
		props:  props,
	})
	return nil
}

func (d *batchCypherWriter) updateEdge(id EdgeID, props Props) error {
	if d.goneEdges[id] {
		return fmt.Errorf("graphdb: edge %d not found", id)
	}
	d.ops = append(d.ops, directWriteOp{kind: directOpUpdateEdge, edgeID: id, props: maps.Clone(props)})
	return nil
}

func (d *batchCypherWriter) addLabels(id NodeID, labels []string) error {
	d.ops = append(d.ops, directWriteOp{kind: directOpAddLabels, nodeID: id, labels: labels})
	return nil
}

func (d *batchCypherWriter) removeLabels(id NodeID, labels []string) error {
	d.ops = append(d.ops, directWriteOp{kind: directOpRemoveLabels, nodeID: id, labels: labels})
	return nil
}

func (d *batchCypherWriter) setVector(id NodeID, property string, v Vector) error {
	data, err := encodeVector(v)
	if err != nil {
		return err
	}
	d.ops = append(d.ops, directWriteOp{kind: directOpSetVector, nodeID: id, label: property, vecData: data})
	return nil
}

func (d *batchCypherWriter) deleteNode(id NodeID) error {
	if d.gone[id] {
		return nil
	}
	if d.gone == nil {
		d.gone = make(map[NodeID]bool)
	}
	d.gone[id] = true
	d.ops = append(d.ops, directWriteOp{kind: directOpDeleteNode, nodeID: id})
	return nil
}

func (d *batchCypherWriter) deleteEdge(id EdgeID) error {
	if d.goneEdges[id] {
		return nil
	}
	if d.goneEdges == nil {
		d.goneEdges = make(map[EdgeID]bool)
	}
	d.goneEdges[id] = true
	d.ops = append(d.ops, directWriteOp{kind: directOpDeleteEdge, edgeID: id})
	return nil
}

func (d *batchCypherWriter) commit() error {
	if len(d.ops) == 0 {
		return nil
	}
	if d.db.isClosed() {
		return fmt.Errorf("graphdb: database is closed")
	}
	if err := d.db.writeGuard(); err != nil {
		return err
	}
	defer d.db.lockWriteOrder()()
	s := d.db.shards[0]
	var stats directWriteStats
	err := s.writeUpdate(d.ctx, func(tx *bolt.Tx) error {
		for i := range d.ops {
			if err := d.db.applyDirectWriteOp(tx, &d.ops[i], &stats); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}

	// Publish derived in-memory state only after the transaction committed.
	if stats.nodeDelta != 0 {
		s.nodeCount.Add(uint64(stats.nodeDelta))
	}
	if stats.edgeDelta != 0 {
		s.edgeCount.Add(uint64(stats.edgeDelta))
	}
	for _, id := range stats.touched {
		d.db.ncache.Invalidate(id)
	}
	if len(stats.createdNodes) > 0 {
		var skip map[NodeID]bool
		if len(stats.deletedNodes) > 0 || len(stats.updatedNodes) > 0 {
			skip = make(map[NodeID]bool, len(stats.deletedNodes)+len(stats.updatedNodes))
			for _, id := range stats.deletedNodes {
				skip[id] = true
			}
			for _, id := range stats.updatedNodes {
				skip[id] = true
			}
		}
		for _, n := range stats.createdNodes {
			if !skip[n.ID] {
				d.db.ncache.Put(n)
			}
		}
	}
	if d.db.edgeBloom != nil {
		for _, e := range stats.addedEdges {
			d.db.edgeBloom.Add(e[0], e[1])
		}
	}
	if d.db.metrics != nil {
		if stats.nodesCreated > 0 {
			d.db.metrics.NodesCreated.Add(uint64(stats.nodesCreated))
		}
		if stats.edgesCreated > 0 {
			d.db.metrics.EdgesCreated.Add(uint64(stats.edgesCreated))
		}
		if stats.nodesDeleted > 0 {
			d.db.metrics.NodesDeleted.Add(uint64(stats.nodesDeleted))
		}
		if stats.edgesDeleted > 0 {
			d.db.metrics.EdgesDeleted.Add(uint64(stats.edgesDeleted))
		}
	}
	d.db.log.Debug("cypher write committed", "ops", len(d.ops))
	return nil
}

func (db *DB) applyDirectWriteOp(tx *bolt.Tx, op *directWriteOp, stats *directWriteStats) error {
	switch op.kind {
	case directOpAddNode:
		if err := db.checkUniqueConstraintsInTx(tx, op.labels, op.props, 0); err != nil {
			return err
		}
		if err := tx.Bucket(bucketNodes).Put(encodeNodeID(op.nodeID), op.nodeData); err != nil {
			return err
		}
		if err := db.indexNodeProps(tx, op.nodeID, op.props); err != nil {
			return err
		}
		if len(op.labelData) > 0 {
			if err := tx.Bucket(bucketNodeLabels).Put(encodeNodeID(op.nodeID), op.labelData); err != nil {
				return err
			}
			idxBucket := tx.Bucket(bucketIdxNodeLabel)
			for _, label := range op.labels {
				if err := idxBucket.Put(encodeLabelIndexKey(label, op.nodeID), nil); err != nil {
					return err
				}
			}
		}
		if err := db.indexUniqueConstraints(tx, op.nodeID, op.labels, op.props); err != nil {
			return err
		}
		stats.nodeDelta++
		stats.nodesCreated++
		stats.createdNodes = append(stats.createdNodes, &Node{ID: op.nodeID, Labels: op.labels, Props: op.props})

	case directOpAddEdge:
		nodeBucket := tx.Bucket(bucketNodes)
		if nodeBucket.Get(encodeNodeID(op.from)) == nil {
			return fmt.Errorf("graphdb: failed to add edge: source node: node %d not found", op.from)
		}
		if nodeBucket.Get(encodeNodeID(op.to)) == nil {
			return fmt.Errorf("graphdb: failed to add edge: target node: node %d not found", op.to)
		}
		if err := tx.Bucket(bucketEdges).Put(encodeEdgeID(op.edgeID), op.edgeData); err != nil {
			return err
		}
		if err := tx.Bucket(bucketAdjOut).Put(
			encodeAdjKey(op.from, op.edgeID), encodeAdjValue(op.to, op.label),
		); err != nil {
			return err
		}
		if err := tx.Bucket(bucketAdjIn).Put(
			encodeAdjKey(op.to, op.edgeID), encodeAdjValue(op.from, op.label),
		); err != nil {
			return err
		}
		if err := tx.Bucket(bucketIdxEdgeTyp).Put(
			encodeIndexKey(op.label, uint64(op.edgeID)), nil,
		); err != nil {
			return err
		}
		stats.edgeDelta++
		stats.edgesCreated++
		stats.addedEdges = append(stats.addedEdges, [2]NodeID{op.from, op.to})

	case directOpUpdateNode:
		nodeBucket := tx.Bucket(bucketNodes)
		key := encodeNodeID(op.nodeID)
		existing := nodeBucket.Get(key)
		if existing == nil {
			return fmt.Errorf("graphdb: node %d not found", op.nodeID)
		}
		oldProps, err := decodeProps(existing)
		if err != nil {
			return err
		}
		labels := loadLabels(tx, op.nodeID)
		if err := deleteNilVectors(tx, op.nodeID, op.props); err != nil {
			return err
		}
		newProps := mergeProps(oldProps, op.props)
		if len(labels) > 0 {
			if err := db.checkUniqueConstraintsInTx(tx, labels, newProps, op.nodeID); err != nil {
				return err
			}
		}
		data, err := encodeProps(newProps)
		if err != nil {
			return err
		}
		if err := nodeBucket.Put(key, data); err != nil {
			return err
		}
		if err := db.updateNodePropsAndIndexes(tx, op.nodeID, labels, oldProps, newProps); err != nil {
			return err
		}
		stats.touched = append(stats.touched, op.nodeID)
		stats.updatedNodes = append(stats.updatedNodes, op.nodeID)

	case directOpUpdateEdge:
		edgeBucket := tx.Bucket(bucketEdges)
		data := edgeBucket.Get(encodeEdgeID(op.edgeID))
		if data == nil {
			return fmt.Errorf("graphdb: edge %d not found", op.edgeID)
		}
		edge, err := decodeEdge(data)
		if err != nil {
			return err
		}
		edge.Props = mergeProps(edge.Props, op.props)
		if data, err = encodeEdge(edge); err != nil {
			return err
		}
		return edgeBucket.Put(encodeEdgeID(op.edgeID), data)

	case directOpSetVector:
		return setVectorInTx(tx, op.nodeID, op.label, op.vecData)

	case directOpAddLabels:
		if _, err := db.addLabelsInTx(tx, op.nodeID, op.labels); err != nil {
			return err
		}
		stats.touched = append(stats.touched, op.nodeID)
		stats.updatedNodes = append(stats.updatedNodes, op.nodeID)

	case directOpRemoveLabels:
		if _, err := db.removeLabelsInTx(tx, op.nodeID, op.labels); err != nil {
			return err
		}
		stats.touched = append(stats.touched, op.nodeID)
		stats.updatedNodes = append(stats.updatedNodes, op.nodeID)

	case directOpDeleteEdge:
		if stats.deletedEdges[op.edgeID] {
			return nil
		}
		return db.deleteEdgeByIDInTx(tx, op.edgeID, stats)

	case directOpDeleteNode:
		nodeBucket := tx.Bucket(bucketNodes)
		key := encodeNodeID(op.nodeID)
		existing := nodeBucket.Get(key)
		if existing == nil {
			return fmt.Errorf("graphdb: node %d not found", op.nodeID)
		}

		// Detach-delete all remaining edges connected to this node. Collect
		// adjacency edge IDs first because we mutate the same buckets below.
		prefix := encodeNodeID(op.nodeID)
		var edgeIDs []EdgeID
		collect := func(bucketName []byte) error {
			b := tx.Bucket(bucketName)
			if b == nil {
				return nil
			}
			c := b.Cursor()
			for k, _ := c.Seek(prefix); k != nil && bytes.HasPrefix(k, prefix); k, _ = c.Next() {
				if len(k) < 16 {
					continue
				}
				_, eid := decodeAdjKey(k[:16])
				edgeIDs = append(edgeIDs, eid)
			}
			return nil
		}
		if err := collect(bucketAdjOut); err != nil {
			return err
		}
		if err := collect(bucketAdjIn); err != nil {
			return err
		}
		for _, eid := range edgeIDs {
			if stats.deletedEdges[eid] {
				continue
			}
			if tx.Bucket(bucketEdges).Get(encodeEdgeID(eid)) == nil {
				continue
			}
			if err := db.deleteEdgeByIDInTx(tx, eid, stats); err != nil {
				return err
			}
		}

		props, _ := decodeProps(existing)
		if err := db.unindexNodeProps(tx, op.nodeID, props); err != nil {
			return err
		}
		labels := loadLabels(tx, op.nodeID)
		if len(labels) > 0 {
			if len(props) > 0 {
				_ = db.unindexUniqueConstraints(tx, op.nodeID, labels, props)
			}
			idxBucket := tx.Bucket(bucketIdxNodeLabel)
			for _, l := range labels {
				_ = idxBucket.Delete(encodeLabelIndexKey(l, op.nodeID))
			}
			_ = tx.Bucket(bucketNodeLabels).Delete(key)
		}
		if err := deleteNodeVectors(tx, op.nodeID); err != nil {
			return err
		}
		if err := nodeBucket.Delete(key); err != nil {
			return err
		}
		stats.nodeDelta--
		stats.nodesDeleted++
		stats.touched = append(stats.touched, op.nodeID)
		stats.deletedNodes = append(stats.deletedNodes, op.nodeID)

	default:
		return fmt.Errorf("graphdb: unknown buffered write op %d", op.kind)
	}
	return nil
}

func (db *DB) deleteEdgeByIDInTx(tx *bolt.Tx, id EdgeID, stats *directWriteStats) error {
	edgeBucket := tx.Bucket(bucketEdges)
	data := edgeBucket.Get(encodeEdgeID(id))
	if data == nil {
		return fmt.Errorf("graphdb: edge %d not found", id)
	}
	edge, err := decodeEdge(data)
	if err != nil {
		return err
	}
	if err := edgeBucket.Delete(encodeEdgeID(id)); err != nil {
		return err
	}
	if err := tx.Bucket(bucketAdjOut).Delete(encodeAdjKey(edge.From, id)); err != nil {
		return err
	}
	if err := tx.Bucket(bucketAdjIn).Delete(encodeAdjKey(edge.To, id)); err != nil {
		return err
	}
	if err := tx.Bucket(bucketIdxEdgeTyp).Delete(encodeIndexKey(edge.Label, uint64(id))); err != nil {
		return err
	}
	if stats.deletedEdges == nil {
		stats.deletedEdges = make(map[EdgeID]bool)
	}
	stats.deletedEdges[id] = true
	stats.edgeDelta--
	stats.edgesDeleted++
	return nil
}
