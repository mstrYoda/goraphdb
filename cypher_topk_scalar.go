package graphdb

import (
	"container/heap"
	"sort"
)

// scalarTopKHeap is a bounded top-K heap for a single property ORDER BY key.
// It compares scalar values directly (no per-candidate []any allocation) and
// breaks equal-key ties by ascending node ID so serial and parallel scans
// select the same deterministic subset.
type scalarTopKHeap struct {
	items []scalarTopKItem
	desc  bool
	limit int
}

type scalarTopKItem struct {
	key  any
	node *Node
}

func newScalarTopKHeap(desc bool, limit int) *scalarTopKHeap {
	return &scalarTopKHeap{
		items: make([]scalarTopKItem, 0, limit),
		desc:  desc,
		limit: limit,
	}
}

func (h *scalarTopKHeap) Len() int { return len(h.items) }
func (h *scalarTopKHeap) Swap(i, j int) {
	h.items[i], h.items[j] = h.items[j], h.items[i]
}

// Less puts the worst item at the heap root (min-heap semantics via Less):
// for DESC the smallest key is worst; for ASC the largest key is worst.
func (h *scalarTopKHeap) Less(i, j int) bool {
	cmp := compareValues(h.items[i].key, h.items[j].key)
	if cmp == 0 {
		// Larger node ID is worse (keep earliest IDs on ties).
		return h.items[i].node.ID > h.items[j].node.ID
	}
	if h.desc {
		return cmp < 0
	}
	return cmp > 0
}

func (h *scalarTopKHeap) Push(x any) {
	h.items = append(h.items, x.(scalarTopKItem))
}

func (h *scalarTopKHeap) Pop() any {
	n := len(h.items)
	item := h.items[n-1]
	h.items = h.items[:n-1]
	return item
}

func (h *scalarTopKHeap) isBetter(newKey any, newID NodeID, rootKey any, rootID NodeID) bool {
	cmp := compareValues(newKey, rootKey)
	if cmp == 0 {
		return newID < rootID
	}
	if h.desc {
		return cmp > 0
	}
	return cmp < 0
}

// offerClone offers a node that may be reused by the caller; the node is
// cloned only if it enters the top-K set.
func (h *scalarTopKHeap) offerClone(key any, node *Node) {
	if h.limit <= 0 {
		return
	}
	if len(h.items) >= h.limit && !h.isBetter(key, node.ID, h.items[0].key, h.items[0].node.ID) {
		return
	}
	item := scalarTopKItem{key: key, node: cloneNode(node)}
	if len(h.items) < h.limit {
		heap.Push(h, item)
		return
	}
	h.items[0] = item
	heap.Fix(h, 0)
}

// offerID offers a selected node ID without retaining a property map; used by
// parallel scalar scans where only the ordering key and node ID are needed
// until the final top-K nodes are hydrated for projection.
func (h *scalarTopKHeap) offerID(key any, id NodeID) {
	if h.limit <= 0 {
		return
	}
	if len(h.items) >= h.limit && !h.isBetter(key, id, h.items[0].key, h.items[0].node.ID) {
		return
	}
	item := scalarTopKItem{key: key, node: &Node{ID: id}}
	if len(h.items) < h.limit {
		heap.Push(h, item)
		return
	}
	h.items[0] = item
	heap.Fix(h, 0)
}

// offerOwned offers a node whose ownership transfers to the heap if selected.
func (h *scalarTopKHeap) offerOwned(key any, node *Node) {
	if h.limit <= 0 {
		return
	}
	if len(h.items) >= h.limit && !h.isBetter(key, node.ID, h.items[0].key, h.items[0].node.ID) {
		return
	}
	item := scalarTopKItem{key: key, node: node}
	if len(h.items) < h.limit {
		heap.Push(h, item)
		return
	}
	h.items[0] = item
	heap.Fix(h, 0)
}

func (h *scalarTopKHeap) sortedNodes() []*Node {
	items := append([]scalarTopKItem(nil), h.items...)
	sort.Slice(items, func(i, j int) bool {
		cmp := compareValues(items[i].key, items[j].key)
		if cmp != 0 {
			if h.desc {
				return cmp > 0
			}
			return cmp < 0
		}
		return items[i].node.ID < items[j].node.ID
	})
	nodes := make([]*Node, len(items))
	for i := range items {
		nodes[i] = items[i].node
	}
	return nodes
}

func (db *DB) projectScalarTopK(q *CypherQuery, h *scalarTopKHeap, varName string) (*CypherResult, error) {
	nodes := h.sortedNodes()
	if q.Skip > 0 {
		if q.Skip >= len(nodes) {
			nodes = nil
		} else {
			nodes = nodes[q.Skip:]
		}
	}
	outQ := *q
	outQ.OrderBy = nil
	outQ.Skip = 0
	outQ.Limit = 0
	return db.projectResults(&outQ, nodes, nil, varName, "")
}
