package graphdb

import (
	"fmt"
	"strings"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
)

// BFS performs a breadth-first search starting from the given node.
// It visits nodes level by level, calling the visitor for each discovered node.
//
// **Fully concurrent** — multiple BFS/DFS/Query calls can run simultaneously
// from different goroutines without blocking each other.
//
// Parameters:
//   - startID: the starting node
//   - maxDepth: maximum traversal depth (-1 for unlimited)
//   - direction: which edges to follow (Outgoing, Incoming, Both)
//   - edgeFilter: optional filter to select which edges to traverse (nil = all edges)
//   - visitor: called for each discovered node; return false to stop traversal
//
// Example:
//
//	db.BFS(aliceID, 3, Outgoing, nil, func(r *TraversalResult) bool {
//	    fmt.Printf("Found %v at depth %d\n", r.Node.Props["name"], r.Depth)
//	    return true // continue
//	})
func (db *DB) BFS(startID NodeID, maxDepth int, direction Direction, edgeFilter EdgeFilter, visitor Visitor) error {
	if db.isClosed() {
		return fmt.Errorf("graphdb: database is closed")
	}
	if len(db.shards) == 1 {
		return db.shards[0].view(func(tx *bolt.Tx) error {
			return db.bfsInTx(tx, startID, maxDepth, direction, edgeFilter, visitor)
		})
	}
	return db.bfsMultiShard(startID, maxDepth, direction, edgeFilter, visitor)
}

func (db *DB) bfsInTx(tx *bolt.Tx, startID NodeID, maxDepth int, direction Direction, edgeFilter EdgeFilter, visitor Visitor) error {
	startNode, err := getNodeInTx(tx, startID)
	if err != nil {
		return err
	}
	visited := make(map[NodeID]bool)
	visited[startID] = true
	pathTo := make(map[NodeID][]*Edge)
	pathTo[startID] = nil

	if !visitor(&TraversalResult{Node: startNode, Depth: 0, Path: nil}) {
		return nil
	}

	type queueEntry struct {
		nodeID NodeID
		depth  int
	}
	queue := make([]queueEntry, 0, 64)
	queue = append(queue, queueEntry{nodeID: startID, depth: 0})
	for head := 0; head < len(queue); head++ {
		entry := queue[head]
		if maxDepth >= 0 && entry.depth >= maxDepth {
			continue
		}
		edges := db.getEdgesForNodeTx(tx, entry.nodeID, direction)
		for _, edge := range edges {
			if edgeFilter != nil && !edgeFilter(edge) {
				continue
			}
			targetID := edge.To
			if direction == Incoming {
				targetID = edge.From
			} else if direction == Both {
				if edge.To == entry.nodeID {
					targetID = edge.From
				}
			}
			if visited[targetID] {
				continue
			}
			visited[targetID] = true
			parentPath := pathTo[entry.nodeID]
			edgePath := make([]*Edge, len(parentPath)+1)
			copy(edgePath, parentPath)
			edgePath[len(parentPath)] = edge
			pathTo[targetID] = edgePath

			targetNode, err := getNodeInTx(tx, targetID)
			if err != nil {
				continue
			}
			newDepth := entry.depth + 1
			if !visitor(&TraversalResult{Node: targetNode, Depth: newDepth, Path: edgePath}) {
				return nil
			}
			queue = append(queue, queueEntry{nodeID: targetID, depth: newDepth})
		}
	}
	return nil
}

func (db *DB) bfsMultiShard(startID NodeID, maxDepth int, direction Direction, edgeFilter EdgeFilter, visitor Visitor) error {
	startNode, err := db.getNode(startID)
	if err != nil {
		return err
	}
	visited := make(map[NodeID]bool)
	visited[startID] = true
	pathTo := make(map[NodeID][]*Edge)
	pathTo[startID] = nil
	if !visitor(&TraversalResult{Node: startNode, Depth: 0, Path: nil}) {
		return nil
	}
	type queueEntry struct {
		nodeID NodeID
		depth  int
	}
	queue := make([]queueEntry, 0, 64)
	queue = append(queue, queueEntry{nodeID: startID, depth: 0})
	for head := 0; head < len(queue); head++ {
		entry := queue[head]
		if maxDepth >= 0 && entry.depth >= maxDepth {
			continue
		}
		edges, err := db.getEdgesForNode(entry.nodeID, direction)
		if err != nil {
			return err
		}
		for _, edge := range edges {
			if edgeFilter != nil && !edgeFilter(edge) {
				continue
			}
			targetID := edge.To
			if direction == Incoming {
				targetID = edge.From
			} else if direction == Both {
				if edge.To == entry.nodeID {
					targetID = edge.From
				}
			}
			if visited[targetID] {
				continue
			}
			visited[targetID] = true
			parentPath := pathTo[entry.nodeID]
			edgePath := make([]*Edge, len(parentPath)+1)
			copy(edgePath, parentPath)
			edgePath[len(parentPath)] = edge
			pathTo[targetID] = edgePath
			targetNode, err := db.getNode(targetID)
			if err != nil {
				continue
			}
			newDepth := entry.depth + 1
			if !visitor(&TraversalResult{Node: targetNode, Depth: newDepth, Path: edgePath}) {
				return nil
			}
			queue = append(queue, queueEntry{nodeID: targetID, depth: newDepth})
		}
	}
	return nil
}

// bfsNoPaths is a path-free BFS used by variable-length Cypher matches.
// On single-shard databases it runs in one read transaction, walks adjacency
// values without reading the edge data bucket (unless relationship property
// filters require it), and avoids allocating a path slice per visited node.
func (db *DB) bfsNoPaths(startID NodeID, maxDepth, minDepth int, direction Direction, relLabel string, relProps map[string]any, needProps, needLabels bool, projectProps map[string]bool, reuseNode bool, visitor func(*Node, int) bool) error {
	if db.isClosed() {
		return fmt.Errorf("graphdb: database is closed")
	}
	if len(db.shards) == 1 {
		return db.shards[0].view(func(tx *bolt.Tx) error {
			reader := newTxReader(tx)
			var reuseNodeVal Node
			var reuseProps Props
			decodeNode := func(id NodeID) (*Node, error) {
				if reuseNode {
					n, props, err := reader.nodeInto(id, needProps, needLabels, projectProps, &reuseNodeVal, reuseProps)
					reuseProps = props
					return n, err
				}
				return reader.node(id, needProps, needLabels, projectProps)
			}
			if minDepth <= 0 {
				startNode, err := decodeNode(startID)
				if err != nil {
					return err
				}
				if !visitor(startNode, 0) {
					return nil
				}
			}
			type queueEntry struct {
				nodeID NodeID
				depth  int
			}
			visited := make(map[NodeID]bool)
			visited[startID] = true
			queue := make([]queueEntry, 0, 16)
			queue = append(queue, queueEntry{nodeID: startID, depth: 0})
			for head := 0; head < len(queue); head++ {
				entry := queue[head]
				if maxDepth >= 0 && entry.depth >= maxDepth {
					continue
				}
				stopped := false
				reader.forEachAdj(entry.nodeID, direction, func(edgeID EdgeID, from, to NodeID, label []byte) bool {
					if relLabel != "" && !labelBytesEqualFold(label, relLabel) {
						return true
					}
					if len(relProps) > 0 {
						data := reader.edgeData(edgeID)
						if data == nil {
							return true
						}
						edge, err := decodeEdge(data)
						if err != nil || !matchProps(edge.Props, relProps) {
							return true
						}
					}
					var targetID NodeID
					switch direction {
					case Outgoing:
						targetID = to
					case Incoming:
						targetID = from
					default:
						if to == entry.nodeID {
							targetID = from
						} else {
							targetID = to
						}
					}
					if visited[targetID] {
						return true
					}
					visited[targetID] = true
					newDepth := entry.depth + 1
					if newDepth >= minDepth {
						targetNode, err := decodeNode(targetID)
						if err != nil {
							return true
						}
						if !visitor(targetNode, newDepth) {
							stopped = true
							return false
						}
					}
					queue = append(queue, queueEntry{nodeID: targetID, depth: newDepth})
					return true
				})
				if stopped {
					return nil
				}
			}
			return nil
		})
	}
	edgeFilter := func(e *Edge) bool {
		if relLabel != "" && !strings.EqualFold(e.Label, relLabel) {
			return false
		}
		if len(relProps) > 0 && !matchProps(e.Props, relProps) {
			return false
		}
		return true
	}
	return db.BFS(startID, maxDepth, direction, edgeFilter, func(tr *TraversalResult) bool {
		return visitor(tr.Node, tr.Depth)
	})
}

// DFS performs a depth-first search starting from the given node.
// It explores as deep as possible along each branch before backtracking.
//
// **Fully concurrent** — multiple BFS/DFS/Query calls can run simultaneously.
//
// Parameters:
//   - startID: the starting node
//   - maxDepth: maximum traversal depth (-1 for unlimited)
//   - direction: which edges to follow (Outgoing, Incoming, Both)
//   - edgeFilter: optional filter to select which edges to traverse (nil = all edges)
//   - visitor: called for each discovered node; return false to stop traversal
func (db *DB) DFS(startID NodeID, maxDepth int, direction Direction, edgeFilter EdgeFilter, visitor Visitor) error {
	if db.isClosed() {
		return fmt.Errorf("graphdb: database is closed")
	}

	startNode, err := db.getNode(startID)
	if err != nil {
		return err
	}

	visited := make(map[NodeID]bool)
	visited[startID] = true

	// Visit start node.
	if !visitor(&TraversalResult{Node: startNode, Depth: 0, Path: nil}) {
		return nil
	}

	// DFS stack entries.
	type stackEntry struct {
		nodeID NodeID
		depth  int
		path   []*Edge
	}

	stack := []stackEntry{{nodeID: startID, depth: 0, path: nil}}

	for len(stack) > 0 {
		// Pop from stack.
		top := stack[len(stack)-1]
		stack = stack[:len(stack)-1]

		// Check depth limit.
		if maxDepth >= 0 && top.depth >= maxDepth {
			continue
		}

		// Get edges.
		edges, err := db.getEdgesForNode(top.nodeID, direction)
		if err != nil {
			return err
		}

		// Process edges in reverse order so that the first edge
		// is processed first (pushed last onto the stack).
		for i := len(edges) - 1; i >= 0; i-- {
			edge := edges[i]

			if edgeFilter != nil && !edgeFilter(edge) {
				continue
			}

			targetID := edge.To
			if direction == Incoming {
				targetID = edge.From
			} else if direction == Both {
				targetID = edge.To
				if edge.To == top.nodeID {
					targetID = edge.From
				}
			}

			if visited[targetID] {
				continue
			}
			visited[targetID] = true

			// Build path.
			edgePath := make([]*Edge, len(top.path)+1)
			copy(edgePath, top.path)
			edgePath[len(top.path)] = edge

			targetNode, err := db.getNode(targetID)
			if err != nil {
				continue
			}

			newDepth := top.depth + 1
			result := &TraversalResult{
				Node:  targetNode,
				Depth: newDepth,
				Path:  edgePath,
			}

			if !visitor(result) {
				return nil
			}

			stack = append(stack, stackEntry{
				nodeID: targetID,
				depth:  newDepth,
				path:   edgePath,
			})
		}
	}

	return nil
}

// BFSCollect performs BFS and returns all discovered nodes up to maxDepth.
// This is a convenience wrapper around BFS for simple use cases.
func (db *DB) BFSCollect(startID NodeID, maxDepth int, direction Direction) ([]*TraversalResult, error) {
	var results []*TraversalResult

	err := db.BFS(startID, maxDepth, direction, nil, func(r *TraversalResult) bool {
		results = append(results, r)
		return true
	})

	return results, err
}

// DFSCollect performs DFS and returns all discovered nodes up to maxDepth.
func (db *DB) DFSCollect(startID NodeID, maxDepth int, direction Direction) ([]*TraversalResult, error) {
	var results []*TraversalResult

	err := db.DFS(startID, maxDepth, direction, nil, func(r *TraversalResult) bool {
		results = append(results, r)
		return true
	})

	return results, err
}

// BFSFiltered performs BFS with both node and edge filters.
func (db *DB) BFSFiltered(startID NodeID, maxDepth int, direction Direction, edgeFilter EdgeFilter, nodeFilter NodeFilter) ([]*TraversalResult, error) {
	var results []*TraversalResult

	err := db.BFS(startID, maxDepth, direction, edgeFilter, func(r *TraversalResult) bool {
		if nodeFilter == nil || nodeFilter(r.Node) {
			results = append(results, r)
		}
		return true
	})

	return results, err
}

// DFSFiltered performs DFS with both node and edge filters.
func (db *DB) DFSFiltered(startID NodeID, maxDepth int, direction Direction, edgeFilter EdgeFilter, nodeFilter NodeFilter) ([]*TraversalResult, error) {
	var results []*TraversalResult

	err := db.DFS(startID, maxDepth, direction, edgeFilter, func(r *TraversalResult) bool {
		if nodeFilter == nil || nodeFilter(r.Node) {
			results = append(results, r)
		}
		return true
	})

	return results, err
}
