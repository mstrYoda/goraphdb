package graphdb

import (
	"context"
	"fmt"
	"strings"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
)

// ---------------------------------------------------------------------------
// Fixed-length chain and multi-stage MATCH execution.
//
// Matching is expressed as a streaming nested-loop join: every pattern part
// expands the current binding one row at a time and invokes a visitor. This
// lets LIMIT stop traversal early (including under the row governor) and lets
// each MATCH ... WHERE stage prune rows before the next stage runs.
// ---------------------------------------------------------------------------

// matchRowVisitor receives one matched binding. Returning stop=true unwinds
// the traversal without error.
type matchRowVisitor func(b map[string]any) (stop bool, err error)

// execChainMatch executes a single fixed chain pattern with 3+ nodes.
func (db *DB) execChainMatch(ctx context.Context, q *CypherQuery) (*CypherResult, error) {
	return db.execMultiStageMatch(ctx, q)
}

// execMultiStageMatch executes one or more MATCH ... [WHERE ...] stages,
// joining each stage against the bindings produced by earlier stages.
func (db *DB) execMultiStageMatch(ctx context.Context, q *CypherQuery) (*CypherResult, error) {
	// LIMIT push-down: stop collecting once enough rows exist for SKIP+LIMIT.
	// Disabled when ORDER BY, aggregations, DISTINCT, WITH or UNWIND need the
	// complete row set before projecting.
	earlyLimit := 0
	if q.Limit > 0 && len(q.OrderBy) == 0 && !q.hasRowPipeline() {
		earlyLimit = q.Limit
		if q.Skip > 0 {
			earlyLimit += q.Skip
		}
	}

	var bindings []map[string]any
	err := db.walkMatchBindings(ctx, q, func(b map[string]any) (bool, error) {
		if err := db.governor.checkRowCount(len(bindings) + 1); err != nil {
			return true, ErrResultTooLarge
		}
		bindings = append(bindings, b)
		if earlyLimit > 0 && len(bindings) >= earlyLimit {
			return true, nil
		}
		return false, nil
	})
	if err != nil {
		return nil, err
	}
	return db.projectQueryRows(q, bindings)
}

// walkMatchBindings evaluates all MATCH stages of q against an initially empty
// binding, invoking visit for every surviving row.
func (db *DB) walkMatchBindings(ctx context.Context, q *CypherQuery, visit matchRowVisitor) error {
	stages := make([]MatchStage, 0, 1+len(q.ExtraMatches))
	stages = append(stages, MatchStage{Match: q.Match, Where: q.Where})
	stages = append(stages, q.ExtraMatches...)
	_, err := db.walkMatchStage(ctx, q, stages, 0, map[string]any{}, visit)
	return err
}

func (db *DB) walkMatchStage(ctx context.Context, q *CypherQuery, stages []MatchStage, idx int, b map[string]any, visit matchRowVisitor) (bool, error) {
	if idx >= len(stages) {
		return visit(b)
	}
	if err := ctx.Err(); err != nil {
		return true, err
	}
	stage := stages[idx]
	emit := func(eb map[string]any) (bool, error) {
		if stage.Where != nil {
			ok, err := evalBool(stage.Where, eb)
			if err != nil {
				return true, err
			}
			if !ok {
				return false, nil
			}
		}
		return db.walkMatchStage(ctx, q, stages, idx+1, eb, visit)
	}
	return db.walkMatchClause(ctx, q, b, stage.Match, emit)
}

// walkMatchClause expands one MATCH clause (comma-separated parts and/or a
// single pattern) over an incoming binding.
func (db *DB) walkMatchClause(ctx context.Context, q *CypherQuery, in map[string]any, mc MatchClause, visit matchRowVisitor) (bool, error) {
	if len(mc.Parts) > 0 {
		return db.walkMatchParts(ctx, q, in, mc.Parts, 0, visit)
	}
	return db.walkPatternFromBinding(ctx, in, mc.Pattern, visit)
}

func (db *DB) walkMatchParts(ctx context.Context, q *CypherQuery, in map[string]any, parts []MatchPart, idx int, visit matchRowVisitor) (bool, error) {
	if idx >= len(parts) {
		return visit(in)
	}
	if err := ctx.Err(); err != nil {
		return true, err
	}
	part := parts[idx]
	emit := func(eb map[string]any) (bool, error) {
		return db.walkMatchParts(ctx, q, eb, parts, idx+1, visit)
	}
	if part.IsShortestPath {
		expanded, err := db.expandShortestPathPart(ctx, in, part, q)
		if err != nil {
			return true, err
		}
		for _, eb := range expanded {
			stop, err := emit(eb)
			if err != nil || stop {
				return stop, err
			}
		}
		return false, nil
	}
	return db.walkPatternFromBinding(ctx, in, part.Pattern, emit)
}

// collectMatchBindings evaluates the MATCH stages of q and returns all
// surviving variable bindings without projecting RETURN.
func (db *DB) collectMatchBindings(ctx context.Context, q *CypherQuery) ([]map[string]any, error) {
	var bindings []map[string]any
	err := db.walkMatchBindings(ctx, q, func(b map[string]any) (bool, error) {
		if err := db.governor.checkRowCount(len(bindings) + 1); err != nil {
			return true, ErrResultTooLarge
		}
		bindings = append(bindings, b)
		return false, nil
	})
	if err != nil {
		return nil, err
	}
	return bindings, nil
}

// expandMatchClauseBindings expands a MatchClause (including comma-separated
// parts and shortestPath assignments) over the incoming bindings.
func (db *DB) expandMatchClauseBindings(ctx context.Context, in []map[string]any, mc MatchClause) ([]map[string]any, error) {
	if len(mc.Parts) > 0 {
		cur := in
		for _, part := range mc.Parts {
			var next []map[string]any
			for _, b := range cur {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				var (
					expanded []map[string]any
					err      error
				)
				if part.IsShortestPath {
					expanded, err = db.expandShortestPathPart(ctx, b, part, nil)
				} else {
					expanded, err = db.expandPatternFromBinding(ctx, b, part.Pattern)
				}
				if err != nil {
					return nil, err
				}
				next = append(next, expanded...)
			}
			cur = next
			if len(cur) == 0 {
				break
			}
		}
		return cur, nil
	}

	var out []map[string]any
	for _, b := range in {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		expanded, err := db.expandPatternFromBinding(ctx, b, mc.Pattern)
		if err != nil {
			return nil, err
		}
		out = append(out, expanded...)
	}
	return out, nil
}

// expandPatternBindings expands a pattern over a set of incoming bindings.
func (db *DB) expandPatternBindings(ctx context.Context, in []map[string]any, pat Pattern) ([]map[string]any, error) {
	var out []map[string]any
	for _, b := range in {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		expanded, err := db.expandPatternFromBinding(ctx, b, pat)
		if err != nil {
			return nil, err
		}
		out = append(out, expanded...)
	}
	return out, nil
}

// expandPatternFromBinding matches one pattern against an existing binding
// and collects the resulting bindings.
func (db *DB) expandPatternFromBinding(ctx context.Context, b map[string]any, pat Pattern) ([]map[string]any, error) {
	var out []map[string]any
	_, err := db.walkPatternFromBinding(ctx, b, pat, func(row map[string]any) (bool, error) {
		if err := db.governor.checkRowCount(len(out) + 1); err != nil {
			return true, ErrResultTooLarge
		}
		out = append(out, row)
		return false, nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// walkPatternFromBinding streams one pattern match from an existing binding.
func (db *DB) walkPatternFromBinding(ctx context.Context, b map[string]any, pat Pattern, visit matchRowVisitor) (bool, error) {
	if err := ctx.Err(); err != nil {
		return true, err
	}
	if len(pat.Nodes) == 0 {
		return visit(b)
	}
	if len(pat.Rels) != len(pat.Nodes)-1 {
		return true, fmt.Errorf("cypher exec: pattern has %d nodes and %d relationships",
			len(pat.Nodes), len(pat.Rels))
	}

	// Single-node pattern.
	if len(pat.Rels) == 0 {
		np := pat.Nodes[0]
		if np.Variable != "" {
			if val, ok := b[np.Variable]; ok {
				n, isNode := val.(*Node)
				if !isNode || n == nil {
					return false, nil
				}
				if !matchLabels(n.Labels, np.Labels) || !matchProps(n.Props, np.Props) {
					return false, nil
				}
				return visit(b)
			}
		}
		candidates, err := db.findCandidates(np)
		if err != nil {
			return true, err
		}
		for _, n := range candidates {
			if err := ctx.Err(); err != nil {
				return true, err
			}
			nb := copyBindings(b)
			if np.Variable != "" {
				nb[np.Variable] = n
			}
			stop, err := visit(nb)
			if err != nil || stop {
				return stop, err
			}
		}
		return false, nil
	}

	// Fixed relationship chains only in the generic matcher; variable-length
	// relationships are handled by their dedicated executors.
	for _, rel := range pat.Rels {
		if rel.VarLength {
			return true, fmt.Errorf("cypher exec: variable-length relationship in multi-stage chain is not supported")
		}
	}

	first := pat.Nodes[0]
	var startCandidates []*Node
	if first.Variable != "" {
		if val, ok := b[first.Variable]; ok {
			n, isNode := val.(*Node)
			if !isNode || n == nil {
				return false, nil
			}
			if !matchLabels(n.Labels, first.Labels) || !matchProps(n.Props, first.Props) {
				return false, nil
			}
			startCandidates = []*Node{n}
		}
	}
	if startCandidates == nil {
		candidates, err := db.findCandidates(first)
		if err != nil {
			return true, err
		}
		startCandidates = candidates
	}

	if len(db.shards) == 1 {
		var stop bool
		err := db.shards[0].view(func(tx *bolt.Tx) error {
			reader := newTxReader(tx)
			for _, start := range startCandidates {
				if err := ctx.Err(); err != nil {
					return err
				}
				nb := copyBindings(b)
				if first.Variable != "" {
					nb[first.Variable] = start
				}
				var err error
				stop, err = db.walkChainAtTx(ctx, reader, nb, pat, 0, start, nil, visit)
				if err != nil || stop {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return true, err
		}
		return stop, nil
	}

	for _, start := range startCandidates {
		if err := ctx.Err(); err != nil {
			return true, err
		}
		nb := copyBindings(b)
		if first.Variable != "" {
			nb[first.Variable] = start
		}
		stop, err := db.walkChainAt(ctx, nb, pat, 0, start, nil, visit)
		if err != nil || stop {
			return stop, err
		}
	}
	return false, nil
}

// walkChainAtTx is the single-shard fixed-chain walker: adjacency and node
// reads share one read transaction instead of opening a snapshot per hop.
func (db *DB) walkChainAtTx(
	ctx context.Context,
	reader *txReader,
	b map[string]any,
	pat Pattern,
	idx int,
	current *Node,
	usedEdges []EdgeID,
	visit matchRowVisitor,
) (bool, error) {
	if idx >= len(pat.Rels) {
		return visit(b)
	}
	if err := ctx.Err(); err != nil {
		return true, err
	}

	rel := pat.Rels[idx]
	nextNP := pat.Nodes[idx+1]
	handleTarget := func(edgeID EdgeID, targetID NodeID, e *Edge, nextReader *txReader) (bool, error) {
		if nextNP.Variable != "" {
			if existingVal, exists := b[nextNP.Variable]; exists {
				existingNode, ok := existingVal.(*Node)
				if !ok || existingNode == nil || existingNode.ID != targetID {
					return false, nil
				}
				if !matchLabels(existingNode.Labels, nextNP.Labels) || !matchProps(existingNode.Props, nextNP.Props) {
					return false, nil
				}
				nb := copyBindings(b)
				if !bindRelVariable(nb, rel.Variable, e) {
					return false, nil
				}
				newUsed := appendEdgeID(usedEdges, edgeID)
				return db.walkChainAtTx(ctx, nextReader, nb, pat, idx+1, existingNode, newUsed, visit)
			}
		}
		targetNode, err := reader.node(targetID, true, true, nil)
		if err != nil {
			return false, nil
		}
		if !matchLabels(targetNode.Labels, nextNP.Labels) || !matchProps(targetNode.Props, nextNP.Props) {
			return false, nil
		}
		nb := copyBindings(b)
		if !bindRelVariable(nb, rel.Variable, e) {
			return false, nil
		}
		if nextNP.Variable != "" {
			nb[nextNP.Variable] = targetNode
		}
		newUsed := appendEdgeID(usedEdges, edgeID)
		return db.walkChainAtTx(ctx, nextReader, nb, pat, idx+1, targetNode, newUsed, visit)
	}

	// Without an edge variable or relationship property filter, adjacency
	// values already carry everything the chain needs. Iterating them directly
	// avoids decoding an Edge per hop.
	if rel.Variable == "" && len(rel.Props) == 0 {
		nextReader := reader
		if idx+1 < len(pat.Rels) {
			// The parent adjacency cursor is still iterating during recursion;
			// use a separate reader so nested hops do not clobber it.
			nextReader = newTxReader(reader.tx)
		}
		var stop bool
		var walkErr error
		reader.forEachAdj(current.ID, rel.Dir, func(edgeID EdgeID, from, to NodeID, label []byte) bool {
			if rel.Label != "" && !labelBytesEqualFold(label, rel.Label) {
				return true
			}
			if edgeAlreadyUsed(usedEdges, edgeID) {
				return true
			}
			targetID := adjTargetID(from, to, current.ID, rel.Dir)
			stop, walkErr = handleTarget(edgeID, targetID, nil, nextReader)
			return walkErr == nil && !stop
		})
		return stop, walkErr
	}

	edges := reader.edgesForNode(current.ID, rel.Dir)
	for _, e := range edges {
		if rel.Label != "" && !strings.EqualFold(e.Label, rel.Label) {
			continue
		}
		if len(rel.Props) > 0 && !matchProps(e.Props, rel.Props) {
			continue
		}
		if edgeAlreadyUsed(usedEdges, e.ID) {
			continue
		}
		targetID := chainTargetID(e, current.ID, rel.Dir)
		stop, err := handleTarget(e.ID, targetID, e, reader)
		if err != nil || stop {
			return stop, err
		}
	}
	return false, nil
}

// walkChainAt recursively streams fixed relationships from node index idx.
func (db *DB) walkChainAt(
	ctx context.Context,
	b map[string]any,
	pat Pattern,
	idx int,
	current *Node,
	usedEdges []EdgeID,
	visit matchRowVisitor,
) (bool, error) {
	if idx >= len(pat.Rels) {
		return visit(b)
	}
	if err := ctx.Err(); err != nil {
		return true, err
	}

	rel := pat.Rels[idx]
	nextNP := pat.Nodes[idx+1]

	edges, err := db.getEdgesForNode(current.ID, rel.Dir)
	if err != nil {
		return true, err
	}
	for _, e := range edges {
		if rel.Label != "" && !strings.EqualFold(e.Label, rel.Label) {
			continue
		}
		if len(rel.Props) > 0 && !matchProps(e.Props, rel.Props) {
			continue
		}
		if edgeAlreadyUsed(usedEdges, e.ID) {
			continue
		}

		targetID := chainTargetID(e, current.ID, rel.Dir)

		// If the next variable is already bound, enforce equality.
		if nextNP.Variable != "" {
			if existingVal, exists := b[nextNP.Variable]; exists {
				existingNode, ok := existingVal.(*Node)
				if !ok || existingNode == nil || existingNode.ID != targetID {
					continue
				}
				if !matchLabels(existingNode.Labels, nextNP.Labels) || !matchProps(existingNode.Props, nextNP.Props) {
					continue
				}
				nb := copyBindings(b)
				if !bindRelVariable(nb, rel.Variable, e) {
					continue
				}
				newUsed := appendEdgeID(usedEdges, e.ID)
				stop, err := db.walkChainAt(ctx, nb, pat, idx+1, existingNode, newUsed, visit)
				if err != nil || stop {
					return stop, err
				}
				continue
			}
		}

		targetNode, err := db.getNode(targetID)
		if err != nil {
			continue // node may have been deleted concurrently
		}
		if !matchLabels(targetNode.Labels, nextNP.Labels) || !matchProps(targetNode.Props, nextNP.Props) {
			continue
		}

		nb := copyBindings(b)
		if !bindRelVariable(nb, rel.Variable, e) {
			continue
		}
		if nextNP.Variable != "" {
			nb[nextNP.Variable] = targetNode
		}
		newUsed := appendEdgeID(usedEdges, e.ID)
		stop, err := db.walkChainAt(ctx, nb, pat, idx+1, targetNode, newUsed, visit)
		if err != nil || stop {
			return stop, err
		}
	}
	return false, nil
}

func bindRelVariable(nb map[string]any, varName string, e *Edge) bool {
	if varName == "" {
		return true
	}
	if existing, ok := nb[varName]; ok {
		ee, ok := existing.(*Edge)
		return ok && ee != nil && ee.ID == e.ID
	}
	nb[varName] = e
	return true
}

func chainTargetID(e *Edge, current NodeID, dir Direction) NodeID {
	return adjTargetID(e.From, e.To, current, dir)
}

func adjTargetID(from, to, current NodeID, dir Direction) NodeID {
	switch dir {
	case Incoming:
		return from
	case Both:
		if from == current && to != current {
			return to
		}
		if to == current && from != current {
			return from
		}
		if from == current {
			return to
		}
		return from
	default: // Outgoing
		return to
	}
}

func edgeAlreadyUsed(used []EdgeID, id EdgeID) bool {
	for _, u := range used {
		if u == id {
			return true
		}
	}
	return false
}

func appendEdgeID(used []EdgeID, id EdgeID) []EdgeID {
	next := make([]EdgeID, len(used)+1)
	copy(next, used)
	next[len(used)] = id
	return next
}
