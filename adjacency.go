package graphdb

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"strings"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
)

// forEachAdjEdgeTx iterates a node's adjacency entries using only the adj_out /
// adj_in buckets. Adjacency values already contain (otherNodeID, edgeLabel),
// so traversals that do not observe edge properties avoid reading and
// decoding the edge bucket entirely. label bytes are valid only for the
// duration of the callback. Returning false stops iteration early.
func forEachAdjEdgeTx(tx *bolt.Tx, id NodeID, dir Direction, fn func(edgeID EdgeID, from, to NodeID, label []byte) bool) {
	var prefix [8]byte
	putNodeID(prefix[:], id)
	scan := func(bucketName []byte, incoming bool) bool {
		b := tx.Bucket(bucketName)
		if b == nil {
			return true
		}
		c := b.Cursor()
		for k, v := c.Seek(prefix[:]); k != nil && bytes.HasPrefix(k, prefix[:]); k, v = c.Next() {
			if len(k) < 16 || len(v) < 8 {
				continue
			}
			edgeID := EdgeID(binary.BigEndian.Uint64(k[8:16]))
			other := NodeID(binary.BigEndian.Uint64(v[:8]))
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
		if !scan(bucketAdjOut, false) {
			return
		}
	}
	if dir == Incoming || dir == Both {
		scan(bucketAdjIn, true)
	}
}

// getLightEdgesForNodeTx builds Edge values from adjacency entries without
// reading the edge data bucket. Edge Props are nil; callers must only use it
// when edge properties cannot be observed by the query.
func getLightEdgesForNodeTx(tx *bolt.Tx, id NodeID, dir Direction) []*Edge {
	var edges []*Edge
	forEachAdjEdgeTx(tx, id, dir, func(edgeID EdgeID, from, to NodeID, label []byte) bool {
		edges = append(edges, &Edge{ID: edgeID, From: from, To: to, Label: string(label)})
		return true
	})
	return edges
}

// labelBytesEqualFold compares an adjacency label byte slice to a query label
// without allocating for the common ASCII case.
func labelBytesEqualFold(b []byte, s string) bool {
	if len(b) != len(s) {
		return false
	}
	for i := range b {
		c1, c2 := b[i], s[i]
		if c1 >= 0x80 || c2 >= 0x80 {
			return strings.EqualFold(string(b), s)
		}
		if 'A' <= c1 && c1 <= 'Z' {
			c1 += 'a' - 'A'
		}
		if 'A' <= c2 && c2 <= 'Z' {
			c2 += 'a' - 'A'
		}
		if c1 != c2 {
			return false
		}
	}
	return true
}

func decodeEdgeInTx(tx *bolt.Tx, id EdgeID) (*Edge, error) {
	var key [8]byte
	putEdgeID(key[:], id)
	data := tx.Bucket(bucketEdges).Get(key[:])
	if data == nil {
		return nil, fmt.Errorf("graphdb: edge %d not found", id)
	}
	return decodeEdge(data)
}
