package graphdb

import (
	"context"
	"fmt"
	"strings"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
)

// execMultiPartMatch executes MATCH clauses with comma-separated patterns
// and/or path assignments:
//
//	MATCH (a:Person {name: "A"}), (b:Person {name: "B"}),
//	      p = shortestPath((a)-[:FOLLOWS*..5]->(b))
//
// Parts are evaluated left to right as a join over the accumulated bindings.
func (db *DB) execMultiPartMatch(ctx context.Context, q *CypherQuery) (*CypherResult, error) {
	return db.execMultiStageMatch(ctx, q)
}

func copyBindings(b map[string]any) map[string]any {
	nb := make(map[string]any, len(b)+1)
	for k, v := range b {
		nb[k] = v
	}
	return nb
}

// resolveEndpointCandidates resolves one endpoint of a shortestPath pattern
// against an existing binding. If the variable is already bound, the bound
// node is validated and returned without scanning indexes/labels.
func (db *DB) resolveEndpointCandidates(b map[string]any, np NodePattern) ([]*Node, bool, error) {
	if np.Variable != "" {
		if val, ok := b[np.Variable]; ok {
			n, isNode := val.(*Node)
			if !isNode || n == nil {
				return nil, true, nil
			}
			if !matchLabels(n.Labels, np.Labels) || !matchProps(n.Props, np.Props) {
				return nil, true, nil
			}
			return []*Node{n}, true, nil
		}
	}
	candidates, err := db.findCandidates(np)
	if err != nil {
		return nil, false, err
	}
	return candidates, false, nil
}

// expandShortestPathPart binds the path variable for one input binding.
func (db *DB) expandShortestPathPart(ctx context.Context, b map[string]any, part MatchPart, q *CypherQuery) ([]map[string]any, error) {
	pat := part.Pattern
	if len(pat.Nodes) != 2 || len(pat.Rels) != 1 {
		return nil, fmt.Errorf("cypher exec: shortestPath requires a two-node relationship pattern")
	}
	startNP := pat.Nodes[0]
	endNP := pat.Nodes[1]
	rel := pat.Rels[0]
	fullPath := pathVarNeedsFullMaterialization(q, part.PathVar)

	startCandidates, _, err := db.resolveEndpointCandidates(b, startNP)
	if err != nil {
		return nil, err
	}
	endCandidates, _, err := db.resolveEndpointCandidates(b, endNP)
	if err != nil {
		return nil, err
	}
	if len(startCandidates) == 0 || len(endCandidates) == 0 {
		return nil, nil
	}

	var out []map[string]any
	for _, startNode := range startCandidates {
		for _, endNode := range endCandidates {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			// If both endpoints reference the same unbound variable, they must be equal.
			if startNP.Variable != "" && startNP.Variable == endNP.Variable && startNode.ID != endNode.ID {
				continue
			}
			path, err := db.findShortestPathValue(ctx, startNode, endNode, rel, fullPath)
			if err != nil {
				return nil, err
			}
			if path == nil {
				continue
			}
			nb := copyBindings(b)
			if startNP.Variable != "" {
				nb[startNP.Variable] = startNode
			}
			if endNP.Variable != "" {
				nb[endNP.Variable] = endNode
			}
			if part.PathVar != "" {
				nb[part.PathVar] = path
			}
			out = append(out, nb)
		}
	}
	return out, nil
}

// pathVarNeedsFullMaterialization reports whether a path variable is observed
// as anything other than the direct argument of length(path). When only
// length(path) is used, BFS can keep lightweight node/edge stubs instead of
// decoding properties/labels for every visited node.
func pathVarNeedsFullMaterialization(q *CypherQuery, pathVar string) bool {
	if pathVar == "" {
		return false
	}
	if q == nil {
		return true
	}
	usesFully := func(e *Expression) bool { return exprUsesPathFully(e, pathVar) }
	if usesFully(q.Where) || usesFully(q.OptionalWhere) {
		return true
	}
	if q.With != nil {
		for i := range q.With.Items {
			if usesFully(&q.With.Items[i].Expr) {
				return true
			}
		}
		if usesFully(q.With.Where) {
			return true
		}
		for i := range q.With.OrderBy {
			if usesFully(&q.With.OrderBy[i].Expr) {
				return true
			}
		}
	}
	for _, w := range q.ExtraWiths {
		if w == nil {
			continue
		}
		for i := range w.Items {
			if usesFully(&w.Items[i].Expr) {
				return true
			}
		}
		if usesFully(w.Where) {
			return true
		}
		for i := range w.OrderBy {
			if usesFully(&w.OrderBy[i].Expr) {
				return true
			}
		}
	}
	if q.Unwind != nil && usesFully(&q.Unwind.Expr) {
		return true
	}
	for i := range q.Return.Items {
		if usesFully(&q.Return.Items[i].Expr) {
			return true
		}
	}
	for i := range q.OrderBy {
		if usesFully(&q.OrderBy[i].Expr) {
			return true
		}
	}
	for i := range q.ExtraMatches {
		if usesFully(q.ExtraMatches[i].Where) {
			return true
		}
	}
	return false
}

func exprUsesPathFully(e *Expression, pathVar string) bool {
	if e == nil {
		return false
	}
	switch e.Kind {
	case ExprVarRef:
		return e.Variable == pathVar
	case ExprPropAccess:
		return e.Object == pathVar
	case ExprFuncCall:
		if len(e.Args) == 1 && strings.EqualFold(e.FuncName, "length") &&
			e.Args[0].Kind == ExprVarRef && e.Args[0].Variable == pathVar {
			return false
		}
		for i := range e.Args {
			if exprUsesPathFully(&e.Args[i], pathVar) {
				return true
			}
		}
		return false
	case ExprComparison:
		return exprUsesPathFully(e.Left, pathVar) || exprUsesPathFully(e.Right, pathVar)
	case ExprAnd, ExprOr, ExprList:
		for i := range e.Operands {
			if exprUsesPathFully(&e.Operands[i], pathVar) {
				return true
			}
		}
		return false
	case ExprNot:
		if exprUsesPathFully(e.Inner, pathVar) {
			return true
		}
	case ExprCase:
		if exprUsesPathFully(e.CaseOperand, pathVar) || exprUsesPathFully(e.CaseElse, pathVar) {
			return true
		}
		for i := range e.CaseWhens {
			if exprUsesPathFully(&e.CaseWhens[i].When, pathVar) || exprUsesPathFully(&e.CaseWhens[i].Then, pathVar) {
				return true
			}
		}
	}
	return false
}

// shortestPathSafetyMaxHops caps unbounded shortestPath BFS traversals.
const shortestPathSafetyMaxHops = 64

// findShortestPathValue performs BFS from startNode to endNode following rel
// (direction, label, props, min/max hops) and returns the path edges/nodes.
// Single-shard databases run the whole BFS inside one read transaction so a
// multi-hop search does not open one bbolt snapshot per visited node.
func (db *DB) findShortestPathValue(ctx context.Context, startNode, endNode *Node, rel RelPattern, fullPath bool) (*PathValue, error) {
	minHops := rel.MinHops
	if minHops < 0 {
		minHops = 0
	}
	maxHops := rel.MaxHops
	if maxHops < 0 {
		maxHops = shortestPathSafetyMaxHops
	}
	if startNode.ID == endNode.ID {
		if minHops == 0 && maxHops >= 0 {
			return &PathValue{Nodes: []*Node{startNode}}, nil
		}
		return nil, nil
	}
	if len(db.shards) == 1 {
		var path *PathValue
		err := db.shards[0].view(func(tx *bolt.Tx) error {
			var err error
			if minHops <= 1 {
				path, err = db.findShortestPathBidirectionalTx(ctx, tx, startNode, endNode, rel, maxHops, fullPath)
			} else {
				path, err = db.findShortestPathCoreTx(ctx, tx, startNode, endNode, rel, minHops, maxHops, fullPath)
			}
			return err
		})
		return path, err
	}
	return db.findShortestPathCore(ctx, startNode, endNode, rel, minHops, maxHops, db.getEdgesForNode, db.getNode)
}

// findShortestPathCoreTx is the single-shard shortest-path BFS. It walks
// adjacency values directly (avoiding edge data reads unless rel.Props needs
// them) and decodes node data only for the final path when the query actually
// observes the path value instead of just length(path).
func (db *DB) findShortestPathCoreTx(
	ctx context.Context,
	tx *bolt.Tx,
	startNode, endNode *Node,
	rel RelPattern,
	minHops, maxHops int,
	fullPath bool,
) (*PathValue, error) {
	type spState struct {
		id     NodeID
		depth  int
		parent int
		edgeID EdgeID
		from   NodeID
		to     NodeID
		label  []byte
	}
	visited := map[NodeID]bool{startNode.ID: true}
	states := make([]spState, 1, 64)
	states[0] = spState{id: startNode.ID, depth: 0, parent: -1}
	var nodeKey [8]byte

	for cur := 0; cur < len(states); cur++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		state := states[cur]
		if state.depth >= maxHops {
			continue
		}
		var found *PathValue
		var cbErr error
		forEachAdjEdgeTx(tx, state.id, rel.Dir, func(edgeID EdgeID, from, to NodeID, label []byte) bool {
			if rel.Label != "" && !labelBytesEqualFold(label, rel.Label) {
				return true
			}
			if len(rel.Props) > 0 {
				edge, err := decodeEdgeInTx(tx, edgeID)
				if err != nil || !matchProps(edge.Props, rel.Props) {
					return true
				}
			}
			var targetID NodeID
			switch rel.Dir {
			case Outgoing:
				targetID = to
			case Incoming:
				targetID = from
			default: // Both
				if to != state.id {
					targetID = to
				} else {
					targetID = from
				}
			}
			if targetID == state.id {
				return true
			}
			nextDepth := state.depth + 1
			if nextDepth > maxHops {
				return true
			}
			isTarget := targetID == endNode.ID
			if isTarget && nextDepth < minHops {
				return true
			}
			if visited[targetID] {
				return true
			}
			visited[targetID] = true
			if tx.Bucket(bucketNodes).Get(putNodeID(nodeKey[:], targetID)) == nil {
				cbErr = fmt.Errorf("graphdb: node %d not found", targetID)
				return false
			}
			states = append(states, spState{
				id:     targetID,
				depth:  nextDepth,
				parent: cur,
				edgeID: edgeID,
				from:   from,
				to:     to,
				label:  label,
			})
			if !isTarget {
				return true
			}
			nextIdx := len(states) - 1
			pathEdges := make([]*Edge, nextDepth)
			pathNodes := make([]*Node, nextDepth+1)
			pathNodes[0] = startNode
			for idx, d := nextIdx, nextDepth; d > 0; d-- {
				st := states[idx]
				if fullPath {
					edge, err := decodeEdgeInTx(tx, st.edgeID)
					if err != nil {
						cbErr = err
						return false
					}
					pathEdges[d-1] = edge
					node, err := getNodeInTxProjected(tx, st.id, true, true, nil)
					if err != nil {
						cbErr = err
						return false
					}
					pathNodes[d] = node
				} else {
					pathEdges[d-1] = &Edge{ID: st.edgeID, From: st.from, To: st.to, Label: string(st.label)}
					pathNodes[d] = &Node{ID: st.id}
				}
				idx = st.parent
			}
			found = &PathValue{Nodes: pathNodes, Edges: pathEdges}
			return false
		})
		if cbErr != nil {
			return nil, cbErr
		}
		if found != nil {
			return found, nil
		}
	}
	return nil, nil
}

func (db *DB) findShortestPathCore(
	ctx context.Context,
	startNode, endNode *Node,
	rel RelPattern,
	minHops, maxHops int,
	getEdges func(NodeID, Direction) ([]*Edge, error),
	getNode func(NodeID) (*Node, error),
) (*PathValue, error) {
	type spState struct {
		id     NodeID
		depth  int
		parent int
		edge   *Edge
		node   *Node
	}

	visited := map[NodeID]bool{startNode.ID: true}
	states := make([]spState, 1, 64)
	states[0] = spState{id: startNode.ID, depth: 0, parent: -1, node: startNode}

	for cur := 0; cur < len(states); cur++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		state := states[cur]

		if state.depth >= maxHops {
			continue
		}

		edges, err := getEdges(state.id, rel.Dir)
		if err != nil {
			return nil, err
		}
		for _, edge := range edges {
			if rel.Label != "" && !strings.EqualFold(edge.Label, rel.Label) {
				continue
			}
			if len(rel.Props) > 0 && !matchProps(edge.Props, rel.Props) {
				continue
			}

			var targetID NodeID
			switch rel.Dir {
			case Outgoing:
				targetID = edge.To
			case Incoming:
				targetID = edge.From
			default: // Both
				if edge.To != state.id {
					targetID = edge.To
				} else {
					targetID = edge.From
				}
			}
			if targetID == state.id {
				continue
			}

			nextDepth := state.depth + 1
			if nextDepth > maxHops {
				continue
			}
			isTarget := targetID == endNode.ID
			if isTarget && nextDepth < minHops {
				// Too short for minHops: do not mark the target visited, so a
				// longer valid path can still reach it.
				continue
			}
			if visited[targetID] {
				continue
			}
			visited[targetID] = true

			targetNode, err := getNode(targetID)
			if err != nil {
				return nil, err
			}
			states = append(states, spState{
				id:     targetID,
				depth:  nextDepth,
				parent: cur,
				edge:   edge,
				node:   targetNode,
			})
			if isTarget {
				nextIdx := len(states) - 1
				pathEdges := make([]*Edge, nextDepth)
				pathNodes := make([]*Node, nextDepth+1)
				for idx, d := nextIdx, nextDepth; d > 0; d-- {
					st := states[idx]
					pathNodes[d] = st.node
					pathEdges[d-1] = st.edge
					idx = st.parent
					pathNodes[d-1] = states[idx].node
				}
				return &PathValue{Nodes: pathNodes, Edges: pathEdges}, nil
			}
		}
	}
	return nil, nil
}
