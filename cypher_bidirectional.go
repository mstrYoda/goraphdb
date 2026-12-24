package graphdb

import (
	"context"
	"fmt"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
)

type bidirEdgeRef struct {
	id       EdgeID
	from, to NodeID
	label    []byte
}

type bidirFwdState struct {
	depth     int
	parent    NodeID
	hasParent bool
	edge      bidirEdgeRef
}

type bidirBwdState struct {
	depth   int
	next    NodeID
	hasNext bool
	edge    bidirEdgeRef
}

func oppositeDirection(dir Direction) Direction {
	switch dir {
	case Outgoing:
		return Incoming
	case Incoming:
		return Outgoing
	default:
		return Both
	}
}

func bidirTargetID(dir Direction, current, from, to NodeID) NodeID {
	switch dir {
	case Outgoing:
		return to
	case Incoming:
		return from
	default:
		if to != current {
			return to
		}
		return from
	}
}

// findShortestPathBidirectionalTx performs an unweighted bidirectional BFS
// inside a single read transaction when minHops <= 1. It is valid for
// Outgoing, Incoming and Both relationships and preserves edge-property and
// label filters; paths bound by minHops > 1 fall back to the single-sided BFS.
func (db *DB) findShortestPathBidirectionalTx(
	ctx context.Context,
	tx *bolt.Tx,
	startNode, endNode *Node,
	rel RelPattern,
	maxHops int,
	fullPath bool,
) (*PathValue, error) {
	fwd := map[NodeID]bidirFwdState{startNode.ID: {depth: 0}}
	bwd := map[NodeID]bidirBwdState{endNode.ID: {depth: 0}}
	frontierF := []NodeID{startNode.ID}
	frontierB := []NodeID{endNode.ID}
	nodeBucket := tx.Bucket(bucketNodes)
	var nodeKey [8]byte
	revDir := oppositeDirection(rel.Dir)
	var meet NodeID
	found := false

	nodeExists := func(id NodeID) bool {
		return nodeBucket.Get(putNodeID(nodeKey[:], id)) != nil
	}

	for len(frontierF) > 0 && len(frontierB) > 0 && !found {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if len(frontierF) <= len(frontierB) {
			next := make([]NodeID, 0, len(frontierF)*2)
			for _, current := range frontierF {
				if found {
					break
				}
				cs := fwd[current]
				if cs.depth >= maxHops {
					continue
				}
				var cbErr error
				forEachAdjEdgeTx(tx, current, rel.Dir, func(edgeID EdgeID, from, to NodeID, label []byte) bool {
					if rel.Label != "" && !labelBytesEqualFold(label, rel.Label) {
						return true
					}
					if len(rel.Props) > 0 {
						edge, err := decodeEdgeInTx(tx, edgeID)
						if err != nil || !matchProps(edge.Props, rel.Props) {
							return true
						}
					}
					target := bidirTargetID(rel.Dir, current, from, to)
					if target == current {
						return true
					}
					if _, seen := fwd[target]; seen {
						return true
					}
					nextDepth := cs.depth + 1
					if nextDepth > maxHops {
						return true
					}
					if !nodeExists(target) {
						cbErr = fmt.Errorf("graphdb: node %d not found", target)
						return false
					}
					fwd[target] = bidirFwdState{
						depth:     nextDepth,
						parent:    current,
						hasParent: true,
						edge:      bidirEdgeRef{id: edgeID, from: from, to: to, label: label},
					}
					if bs, ok := bwd[target]; ok {
						if total := nextDepth + bs.depth; total <= maxHops {
							meet = target
							found = true
							return false
						}
					}
					next = append(next, target)
					return true
				})
				if cbErr != nil {
					return nil, cbErr
				}
			}
			frontierF = next
			continue
		}

		next := make([]NodeID, 0, len(frontierB)*2)
		for _, current := range frontierB {
			if found {
				break
			}
			cs := bwd[current]
			if cs.depth >= maxHops {
				continue
			}
			var cbErr error
			forEachAdjEdgeTx(tx, current, revDir, func(edgeID EdgeID, from, to NodeID, label []byte) bool {
				if rel.Label != "" && !labelBytesEqualFold(label, rel.Label) {
					return true
				}
				if len(rel.Props) > 0 {
					edge, err := decodeEdgeInTx(tx, edgeID)
					if err != nil || !matchProps(edge.Props, rel.Props) {
						return true
					}
				}
				target := bidirTargetID(revDir, current, from, to)
				if target == current {
					return true
				}
				if _, seen := bwd[target]; seen {
					return true
				}
				nextDepth := cs.depth + 1
				if nextDepth > maxHops {
					return true
				}
				if !nodeExists(target) {
					cbErr = fmt.Errorf("graphdb: node %d not found", target)
					return false
				}
				bwd[target] = bidirBwdState{
					depth:   nextDepth,
					next:    current,
					hasNext: true,
					edge:    bidirEdgeRef{id: edgeID, from: from, to: to, label: label},
				}
				if fs, ok := fwd[target]; ok {
					if total := nextDepth + fs.depth; total <= maxHops {
						meet = target
						found = true
						return false
					}
				}
				next = append(next, target)
				return true
			})
			if cbErr != nil {
				return nil, cbErr
			}
		}
		frontierB = next
	}
	if !found {
		return nil, nil
	}
	return db.reconstructBidirPath(tx, startNode, meet, fwd, bwd, fullPath)
}

func (db *DB) reconstructBidirPath(
	tx *bolt.Tx,
	startNode *Node,
	meet NodeID,
	fwd map[NodeID]bidirFwdState,
	bwd map[NodeID]bidirBwdState,
	fullPath bool,
) (*PathValue, error) {
	var nodeIDs []NodeID
	nodeIDs = append(nodeIDs, meet)
	for cur := meet; ; {
		st := fwd[cur]
		if !st.hasParent {
			break
		}
		nodeIDs = append(nodeIDs, st.parent)
		cur = st.parent
	}
	// reverse forward node IDs so path starts at startNode
	for i, j := 0, len(nodeIDs)-1; i < j; i, j = i+1, j-1 {
		nodeIDs[i], nodeIDs[j] = nodeIDs[j], nodeIDs[i]
	}
	var edges []bidirEdgeRef
	for cur := meet; ; {
		st := fwd[cur]
		if !st.hasParent {
			break
		}
		edges = append(edges, st.edge)
		cur = st.parent
	}
	for i, j := 0, len(edges)-1; i < j; i, j = i+1, j-1 {
		edges[i], edges[j] = edges[j], edges[i]
	}
	for cur := meet; ; {
		bs := bwd[cur]
		if !bs.hasNext {
			break
		}
		nodeIDs = append(nodeIDs, bs.next)
		edges = append(edges, bs.edge)
		cur = bs.next
	}

	pathNodes := make([]*Node, len(nodeIDs))
	pathEdges := make([]*Edge, len(edges))
	if fullPath {
		for i, id := range nodeIDs {
			if i == 0 {
				pathNodes[i] = startNode
				continue
			}
			n, err := getNodeInTxProjected(tx, id, true, true, nil)
			if err != nil {
				return nil, err
			}
			pathNodes[i] = n
		}
		for i := range edges {
			e, err := decodeEdgeInTx(tx, edges[i].id)
			if err != nil {
				return nil, err
			}
			pathEdges[i] = e
		}
	} else {
		for i, id := range nodeIDs {
			if i == 0 {
				pathNodes[i] = startNode
			} else {
				pathNodes[i] = &Node{ID: id}
			}
		}
		for i := range edges {
			er := &edges[i]
			pathEdges[i] = &Edge{ID: er.id, From: er.from, To: er.to, Label: string(er.label)}
		}
	}
	return &PathValue{Nodes: pathNodes, Edges: pathEdges}, nil
}
