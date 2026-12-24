package graphdb

import (
	"bytes"
	"fmt"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
	"github.com/vmihailenco/msgpack/v5"
)

// txReader caches bucket handles and cursors for one read transaction.
//
// bbolt read-only transactions do not cache nested buckets, and Bucket.Get
// allocates a fresh Cursor (plus its search stack) on every call. Traversal
// loops that read many nodes/adjacency entries from the same snapshot were
// therefore dominated by per-lookup allocations. A txReader reuses one
// cursor per bucket for the lifetime of the transaction.
//
// A txReader is not safe for nested use of the same cursor (for example,
// calling forEachAdj from inside a forEachAdj callback); callers that need
// nested traversal should use separate readers.
type txReader struct {
	tx *bolt.Tx

	nodes  *bolt.Bucket
	labels *bolt.Bucket
	edges  *bolt.Bucket
	adjOut *bolt.Bucket
	adjIn  *bolt.Bucket

	nodeCursor   *bolt.Cursor
	labelCursor  *bolt.Cursor
	edgeCursor   *bolt.Cursor
	adjOutCursor *bolt.Cursor
	adjInCursor  *bolt.Cursor

	nodeKey  [8]byte
	labelKey [8]byte
	edgeKey  [8]byte
}

func newTxReader(tx *bolt.Tx) *txReader {
	return &txReader{tx: tx}
}

func (r *txReader) nodeData(id NodeID) []byte {
	if r.nodeCursor == nil {
		if r.nodes == nil {
			r.nodes = r.tx.Bucket(bucketNodes)
		}
		if r.nodes == nil {
			return nil
		}
		r.nodeCursor = r.nodes.Cursor()
	}
	target := putNodeID(r.nodeKey[:], id)
	k, v := r.nodeCursor.Seek(target)
	if k != nil && bytes.Equal(k, target) {
		return v
	}
	return nil
}

func (r *txReader) labelData(id NodeID) []byte {
	if r.labelCursor == nil {
		if r.labels == nil {
			r.labels = r.tx.Bucket(bucketNodeLabels)
		}
		if r.labels == nil {
			return nil
		}
		r.labelCursor = r.labels.Cursor()
	}
	target := putNodeID(r.labelKey[:], id)
	k, v := r.labelCursor.Seek(target)
	if k != nil && bytes.Equal(k, target) {
		return v
	}
	return nil
}

func (r *txReader) edgeData(id EdgeID) []byte {
	if r.edgeCursor == nil {
		if r.edges == nil {
			r.edges = r.tx.Bucket(bucketEdges)
		}
		if r.edges == nil {
			return nil
		}
		r.edgeCursor = r.edges.Cursor()
	}
	target := putEdgeID(r.edgeKey[:], id)
	k, v := r.edgeCursor.Seek(target)
	if k != nil && bytes.Equal(k, target) {
		return v
	}
	return nil
}

// node decodes a node using the reader's cached node/label cursors.
func (r *txReader) node(id NodeID, needProps, needLabels bool, projectProps map[string]bool) (*Node, error) {
	data := r.nodeData(id)
	if data == nil {
		return nil, fmt.Errorf("graphdb: node %d not found", id)
	}
	n := &Node{ID: id}
	if needProps {
		var props Props
		var err error
		if projectProps != nil {
			props, err = decodePropsSelective(data, projectProps)
		} else {
			props, err = decodeProps(data)
		}
		if err != nil {
			return nil, err
		}
		n.Props = props
	}
	if needLabels {
		if ldata := r.labelData(id); ldata != nil {
			_ = msgpack.Unmarshal(ldata, &n.Labels)
		}
	}
	return n, nil
}

// nodeInto is node with reusable Node/Props storage. The caller must consume
// the returned node synchronously and must not retain the pointer.
func (r *txReader) nodeInto(id NodeID, needProps, needLabels bool, projectProps map[string]bool, dst *Node, props Props) (*Node, Props, error) {
	data := r.nodeData(id)
	if data == nil {
		return nil, props, fmt.Errorf("graphdb: node %d not found", id)
	}
	if dst == nil {
		dst = &Node{}
	}
	labels := dst.Labels
	*dst = Node{ID: id}
	if needProps {
		var err error
		if projectProps != nil {
			props, err = decodePropsSelectiveInto(data, projectProps, props)
		} else {
			props, err = decodeProps(data)
		}
		if err != nil {
			return nil, props, err
		}
		dst.Props = props
	}
	if needLabels {
		if ldata := r.labelData(id); ldata != nil {
			_ = msgpack.Unmarshal(ldata, &labels)
		}
		dst.Labels = labels
	}
	return dst, props, nil
}

// forEachAdj iterates a node's adjacency entries using cached bucket cursors.
func (r *txReader) forEachAdj(id NodeID, dir Direction, fn func(edgeID EdgeID, from, to NodeID, label []byte) bool) {
	var prefix [8]byte
	putNodeID(prefix[:], id)
	scan := func(bucketName []byte, bucket **bolt.Bucket, cursor **bolt.Cursor, incoming bool) bool {
		if *cursor == nil {
			if *bucket == nil {
				*bucket = r.tx.Bucket(bucketName)
			}
			if *bucket == nil {
				return true
			}
			*cursor = (*bucket).Cursor()
		}
		c := *cursor
		for k, v := c.Seek(prefix[:]); k != nil && bytes.HasPrefix(k, prefix[:]); k, v = c.Next() {
			if len(k) < 16 || len(v) < 8 {
				continue
			}
			edgeID := EdgeID(decodeUint64(k[8:16]))
			other := NodeID(decodeUint64(v[:8]))
			from, to := id, other
			if incoming {
				from, to = other, id
			}
			if !fn(edgeID, from, to, v[8:]) {
				return false
			}
		}
		return true
	}
	if dir == Outgoing || dir == Both {
		if !scan(bucketAdjOut, &r.adjOut, &r.adjOutCursor, false) {
			return
		}
	}
	if dir == Incoming || dir == Both {
		scan(bucketAdjIn, &r.adjIn, &r.adjInCursor, true)
	}
}

// lightEdges builds Edge values from adjacency entries without reading edge
// data; Props are nil.
func (r *txReader) lightEdges(id NodeID, dir Direction) []*Edge {
	var edges []*Edge
	r.forEachAdj(id, dir, func(edgeID EdgeID, from, to NodeID, label []byte) bool {
		edges = append(edges, &Edge{ID: edgeID, From: from, To: to, Label: string(label)})
		return true
	})
	return edges
}

// edgesForNode decodes full Edge values for a node using cached cursors.
func (r *txReader) edgesForNode(id NodeID, dir Direction) []*Edge {
	var edges []*Edge
	r.forEachAdj(id, dir, func(edgeID EdgeID, from, to NodeID, _ []byte) bool {
		data := r.edgeData(edgeID)
		if data == nil {
			return true
		}
		edge, err := decodeEdge(data)
		if err != nil {
			return true
		}
		edges = append(edges, edge)
		return true
	})
	return edges
}
