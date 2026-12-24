package graphdb

import (
	"bytes"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
)

// orderedLookupSequentialGap is the largest ID gap for which a reused cursor
// advances with Next instead of seeking. Adjacent dense IDs avoid a B-tree
// search, while sparse label members or adjacency edge IDs with large gaps do
// not force a linear walk over unrelated bucket entries.
const orderedLookupSequentialGap = 64

// orderedNodeLookup looks up node IDs supplied in ascending order using one
// bbolt cursor. bbolt's Bucket.Get allocates a fresh Cursor (and stack) plus
// page-check assertions on every call, which dominates full label scans.
//
// The caller must supply non-decreasing NodeIDs. The returned value slice is
// valid for the lifetime of the underlying transaction, matching Bucket.Get.
type orderedNodeLookup struct {
	c       *bolt.Cursor
	key     []byte
	val     []byte
	started bool
	lastID  uint64
	keyBuf  [8]byte
}

func newOrderedNodeLookup(b *bolt.Bucket) *orderedNodeLookup {
	if b == nil {
		return nil
	}
	return &orderedNodeLookup{c: b.Cursor()}
}

// orderedEdgeLookup is the EdgeID counterpart for adjacency scans, where
// edge IDs appear in ascending order within each node's adjacency prefix.
type orderedEdgeLookup struct {
	c       *bolt.Cursor
	key     []byte
	val     []byte
	started bool
	lastID  uint64
	keyBuf  [8]byte
}

func newOrderedEdgeLookup(b *bolt.Bucket) *orderedEdgeLookup {
	if b == nil {
		return nil
	}
	return &orderedEdgeLookup{c: b.Cursor()}
}

func (l *orderedEdgeLookup) get(id EdgeID) []byte {
	if l == nil {
		return nil
	}
	target := putEdgeID(l.keyBuf[:], id)
	if !l.started || uint64(id) <= l.lastID || uint64(id)-l.lastID > orderedLookupSequentialGap {
		l.key, l.val = l.c.Seek(target)
		l.started = true
	} else {
		for l.key != nil && bytes.Compare(l.key, target) < 0 {
			l.key, l.val = l.c.Next()
		}
	}
	l.lastID = uint64(id)
	if l.key != nil && bytes.Equal(l.key, target) {
		return l.val
	}
	return nil
}

func (l *orderedNodeLookup) get(id NodeID) []byte {
	if l == nil {
		return nil
	}
	target := putNodeID(l.keyBuf[:], id)
	if !l.started || uint64(id) <= l.lastID || uint64(id)-l.lastID > orderedLookupSequentialGap {
		l.key, l.val = l.c.Seek(target)
		l.started = true
	} else {
		for l.key != nil && bytes.Compare(l.key, target) < 0 {
			l.key, l.val = l.c.Next()
		}
	}
	l.lastID = uint64(id)
	if l.key != nil && bytes.Equal(l.key, target) {
		return l.val
	}
	return nil
}
