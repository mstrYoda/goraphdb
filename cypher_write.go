package graphdb

import (
	"context"
	"fmt"
	"strings"
	"time"
)

// ---------------------------------------------------------------------------
// Cypher Write Executor — handles CREATE statements.
//
// Supported:
//   CREATE (n:Label {props})                          — create a single node
//   CREATE (a:L1 {p1})-[:REL {p2}]->(b:L2 {p3})     — create two nodes + edge
//   CREATE (a)-[:REL]->(b), (c:Label {props})         — multiple patterns
//   CREATE ... RETURN n, a, b                         — return created entities
//
// Variable bindings: each named node variable (e.g. "n" in "(n:Person)")
// is bound to the created *Node so that later patterns and RETURN can
// reference it.
// ---------------------------------------------------------------------------

// CypherCreateResult holds the result of a CREATE query execution.
type CypherCreateResult struct {
	Columns []string         // column names if RETURN was specified
	Rows    []map[string]any // projected rows if RETURN was specified
	Stats   CreateStats      // mutation statistics
}

// CreateStats tracks what was created by a CREATE statement.
type CreateStats struct {
	NodesCreated int `json:"nodes_created"`
	EdgesCreated int `json:"edges_created"`
	LabelsSet    int `json:"labels_set"`
	PropsSet     int `json:"props_set"`
}

// executeCreate executes a parsed CypherWrite (CREATE) against the database.
func (db *DB) executeCreate(ctx context.Context, w *CypherWrite) (*CypherCreateResult, error) {
	if db.isClosed() {
		return nil, fmt.Errorf("graphdb: database is closed")
	}
	// A follower may hold stale data: it must never conclude from it that the
	// write has nothing to do, but leave the statement to the leader.
	if err := db.writeGuard(); err != nil {
		return nil, err
	}

	// Determine the match rows supplying endpoint bindings for CREATE.
	// Standalone CREATE executes once with an empty binding map.
	execBindings := []map[string]any{{}}
	if w.Match != nil {
		matched, err := db.collectMatchBindings(ctx, w.Match)
		if err != nil {
			return nil, err
		}
		execBindings = matched
	}

	result := &CypherCreateResult{}

	// All mutations of the query go through one writer; in Raft mode they
	// are proposed together at commit (all or nothing).
	cw := db.newCypherWriter(ctx)
	rowBindings := make([]map[string]any, 0, len(execBindings))
	for _, base := range execBindings {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		bindings := copyBindings(base)
		for _, cp := range w.Creates {
			if err := db.executeCreatePattern(ctx, cw, cp, bindings, &result.Stats); err != nil {
				return nil, err
			}
		}
		rowBindings = append(rowBindings, bindings)
	}
	if err := cw.commit(); err != nil {
		return nil, err
	}

	// Project RETURN if present.
	if w.Return != nil {
		for _, item := range w.Return.Items {
			result.Columns = append(result.Columns, returnItemName(item))
		}

		for _, bindings := range rowBindings {
			row := make(map[string]any, len(w.Return.Items))
			for _, item := range w.Return.Items {
				colName := item.Alias
				if colName == "" {
					colName = returnItemName(item)
				}
				val, _ := evalExpr(&item.Expr, bindings)
				row[colName] = val
			}
			result.Rows = append(result.Rows, row)
		}
	}

	return result, nil
}

// executeCreatePattern creates nodes and edges for a single CREATE pattern.
func (db *DB) executeCreatePattern(ctx context.Context, cw cypherWriter, cp CreatePattern, bindings map[string]any, stats *CreateStats) error {
	if len(cp.Nodes) == 0 {
		return fmt.Errorf("cypher exec: CREATE pattern has no nodes")
	}

	// Create (or resolve) each node in the pattern.
	nodeIDs := make([]NodeID, len(cp.Nodes))
	for i, np := range cp.Nodes {
		if err := ctx.Err(); err != nil {
			return err
		}

		// If the variable is already bound (from a previous pattern), reuse it.
		if np.Variable != "" {
			if existing, ok := bindings[np.Variable]; ok {
				if n, ok := existing.(*Node); ok {
					nodeIDs[i] = n.ID
					continue
				}
			}
		}

		// Build props from the node pattern.
		props := make(Props)
		for k, v := range np.Props {
			props[k] = v
			stats.PropsSet++
		}

		// Labelled nodes are checked against unique constraints.
		props, vectors := splitVectors(props)
		node, err := cw.addNode(np.Labels, props)
		if err == nil {
			err = writeVectors(cw, node.ID, vectors)
		}
		if err != nil {
			return fmt.Errorf("cypher exec: CREATE node failed: %w", err)
		}
		stats.LabelsSet += len(np.Labels)
		nodeIDs[i] = node.ID
		stats.NodesCreated++

		// Bind the variable.
		if np.Variable != "" {
			bindings[np.Variable] = node
		}
	}

	// Create edges between consecutive node pairs.
	for i, rp := range cp.Rels {
		if err := ctx.Err(); err != nil {
			return err
		}

		fromID := nodeIDs[i]
		toID := nodeIDs[i+1]

		// Respect direction: if incoming (<-[]-), swap from/to.
		if rp.Dir == Incoming {
			fromID, toID = toID, fromID
		}

		label := rp.Label
		if label == "" {
			return fmt.Errorf("cypher exec: CREATE relationship requires a label (type)")
		}

		// Edge properties.
		var edgeProps Props
		if len(rp.Props) > 0 {
			if _, vectors := splitVectors(rp.Props); len(vectors) > 0 {
				return errEdgeVector
			}
			edgeProps = Props(rp.Props)
		}
		edge, err := cw.addEdge(fromID, toID, label, edgeProps)
		if err != nil {
			return fmt.Errorf("cypher exec: CREATE edge failed: %w", err)
		}
		stats.EdgesCreated++

		// Bind edge variable if named.
		if rp.Variable != "" {
			bindings[rp.Variable] = edge
		}
	}

	return nil
}

// ---------------------------------------------------------------------------
// MERGE executor — match-or-create semantics.
//
// MERGE (n:Label {key: value}) tries to find an existing node with the given
// labels and properties. If found, it binds the node. If not found, it creates
// a new node with those labels and properties.
//
// When a unique constraint exists on (Label, key), the lookup is O(1) per shard
// via the unique index. Without a constraint, it falls back to a label scan
// with property filtering.
// ---------------------------------------------------------------------------

// executeMerge executes a parsed CypherMerge against the database.
//
// Supports node MERGE (standalone or after MATCH) and relationship MERGE
// between bound endpoint variables. Each matched binding is merged in order.
func (db *DB) executeMerge(ctx context.Context, m *CypherMerge) (*CypherResult, error) {
	if db.isClosed() {
		return nil, fmt.Errorf("graphdb: database is closed")
	}
	// A follower may hold stale data: it must never conclude from it that the
	// write has nothing to do, but leave the statement to the leader.
	if err := db.writeGuard(); err != nil {
		return nil, err
	}

	// Null equals nothing, so such a MERGE would create a copy every time.
	merged := []map[string]any{m.Pattern.Props}
	if r := m.Relationship; r != nil {
		merged = append(merged, r.From.Props, r.Rel.Props, r.To.Props)
	}
	for _, props := range merged {
		for name, v := range props {
			if isNull(v) {
				return nil, fmt.Errorf("cypher exec: MERGE cannot use null for property %q", name)
			}
		}
	}

	baseBindings := []map[string]any{{}}
	if m.Match != nil {
		matched, err := db.collectMatchBindings(ctx, m.Match)
		if err != nil {
			return nil, err
		}
		baseBindings = matched
	}

	outBindings := make([]map[string]any, 0, len(baseBindings))
	for _, base := range baseBindings {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		binding := copyBindings(base)
		if m.Relationship != nil {
			if err := db.executeMergeRelationship(ctx, m, binding); err != nil {
				return nil, err
			}
		} else {
			if err := db.executeMergeNode(ctx, m, binding); err != nil {
				return nil, err
			}
		}
		outBindings = append(outBindings, binding)
	}

	// Build result.
	result := &CypherResult{}
	if m.Return != nil {
		for _, item := range m.Return.Items {
			result.Columns = append(result.Columns, returnItemName(item))
		}
		for _, bindings := range outBindings {
			row := make(map[string]any, len(m.Return.Items))
			for _, item := range m.Return.Items {
				colName := item.Alias
				if colName == "" {
					colName = returnItemName(item)
				}
				val, _ := evalExpr(&item.Expr, bindings)
				row[colName] = val
			}
			result.Rows = append(result.Rows, row)
		}
	}

	return result, nil
}

// executeMergeNode matches or creates a single node and applies ON CREATE /
// ON MATCH SET items to the binding.
func (db *DB) executeMergeNode(ctx context.Context, m *CypherMerge, bindings map[string]any) error {
	return mergeRetry(ctx, bindings, func(b map[string]any) error { return db.mergeNodeOnce(ctx, m, b) })
}

func (db *DB) mergeNodeOnce(ctx context.Context, m *CypherMerge, bindings map[string]any) error {
	mp := m.Pattern

	// A variable already bound by a preceding MATCH is used directly.
	if mp.Variable != "" {
		if existingVal, ok := bindings[mp.Variable]; ok {
			existingNode, isNode := existingVal.(*Node)
			if !isNode || existingNode == nil {
				return fmt.Errorf("cypher exec: MERGE variable %q is not a node", mp.Variable)
			}
			if !matchLabels(existingNode.Labels, mp.Labels) || !matchProps(existingNode.Props, mp.Props) {
				return fmt.Errorf("cypher exec: bound node %q does not match MERGE pattern", mp.Variable)
			}
			matched := cloneNode(existingNode)
			bindings[mp.Variable] = matched
			cw := db.newCypherWriter(ctx)
			if err := db.applyMergeSetItems(cw, m.OnMatchSet, bindings); err != nil {
				return err
			}
			if err := cw.commit(); err != nil {
				return fmt.Errorf("cypher exec: MERGE failed: %w", err)
			}
			return nil
		}
	}

	if !db.constraintDecides(mp.Labels, mp.Props) {
		defer db.lockMergeNodes(ctx, mergeNodeKey(mp.Labels, mp.Props))()
	}

	// Step 1: Try to find an existing node matching all labels and properties.
	var matched *Node
	uniqueLookup, taken := false, false
	if len(mp.Labels) > 0 && len(mp.Props) > 0 {
	lookup:
		for _, label := range mp.Labels {
			for propKey, propVal := range mp.Props {
				if !db.HasUniqueConstraint(label, propKey) {
					continue
				}
				uniqueLookup = true
				found, err := db.FindByUniqueConstraint(label, propKey, propVal)
				if err != nil {
					return fmt.Errorf("cypher exec: MERGE lookup failed: %w", err)
				}
				if found != nil {
					taken = true
					// Verify all labels and all properties match.
					if matchLabels(found.Labels, mp.Labels) && matchProps(found.Props, mp.Props) {
						matched = found
					}
				}
				break lookup // Only need to check one constrained property.
			}
		}
	}

	// Fallback: label scan with property filtering. When a unique constraint
	// already resolved the lookup, a nil result guarantees no matching node
	// exists, so scanning the whole label is unnecessary.
	if matched == nil && !uniqueLookup && len(mp.Labels) > 0 {
		candidates, err := db.FindByLabel(mp.Labels[0])
		if err != nil {
			return fmt.Errorf("cypher exec: MERGE label scan failed: %w", err)
		}
		for _, n := range candidates {
			if matchLabels(n.Labels, mp.Labels) && matchProps(n.Props, mp.Props) {
				matched = n
				break
			}
		}
	}

	// Step 2: If no match found, create the node.
	// Create + ON CREATE/MATCH SET are one atomic write in Raft mode.
	cw := db.newCypherWriter(ctx)
	wasCreated := false
	if matched == nil {
		if err := db.writeGuard(); err != nil {
			return err
		}

		props := make(Props, len(mp.Props))
		for k, v := range mp.Props {
			props[k] = v
		}

		var err error
		matched, err = cw.addNode(mp.Labels, props)
		if err != nil {
			err = fmt.Errorf("cypher exec: MERGE create failed: %w", err)
			if !taken {
				err = raceIfTaken(err)
			}
			return err
		}
		wasCreated = true
	} else {
		matched = cloneNode(matched)
	}

	// Bind the variable.
	if mp.Variable != "" {
		bindings[mp.Variable] = matched
	}

	// Step 3: Apply ON CREATE SET / ON MATCH SET clauses.
	var setItems []SetItem
	if wasCreated {
		setItems = m.OnCreateSet
	} else {
		setItems = m.OnMatchSet
	}
	if err := db.applyMergeSetItems(cw, setItems, bindings); err != nil {
		return err
	}
	if err := cw.commit(); err != nil {
		err = fmt.Errorf("cypher exec: MERGE failed: %w", err)
		if wasCreated && !taken {
			err = raceIfTaken(err)
		}
		return err
	}
	return nil
}

// applyMergeSetItems evaluates SET items against bindings and buffers node
// updates on cw (caller commits).
func (db *DB) applyMergeSetItems(cw cypherWriter, setItems []SetItem, bindings map[string]any) error {
	if len(setItems) == 0 {
		return nil
	}
	if err := db.writeGuard(); err != nil {
		return err
	}
	perTarget := make(map[any]Props) // by *Node or *Edge
	var order []any
	for _, si := range setItems {
		val, err := evalExpr(&si.Value, bindings)
		if err != nil {
			return fmt.Errorf("cypher exec: MERGE SET value eval: %w", err)
		}
		target, err := setTarget(bindings, si.Variable)
		if err != nil {
			return err
		}
		if target == nil {
			continue
		}
		if perTarget[target] == nil {
			perTarget[target] = make(Props)
			order = append(order, target)
		}
		perTarget[target][si.Property] = val
	}
	for _, target := range order {
		if err := writeSet(cw, target, perTarget[target]); err != nil {
			return fmt.Errorf("cypher exec: MERGE SET failed: %w", err)
		}
	}
	return nil
}

// setTarget returns the *Node or *Edge that a SET or REMOVE item changes, or nil if
// the variable is null, as after an OPTIONAL MATCH without a match.
func setTarget(row map[string]any, variable string) (any, error) {
	val, ok := row[variable]
	if !ok {
		return nil, fmt.Errorf("cypher exec: SET/REMOVE variable %q is not defined", variable)
	}
	switch v := val.(type) {
	case nil:
		return nil, nil
	case *Node:
		if v == nil {
			return nil, nil
		}
		return v, nil
	case *Edge:
		if v == nil {
			return nil, nil
		}
		return v, nil
	}
	return nil, fmt.Errorf("cypher exec: SET/REMOVE variable %q is not a node or relationship", variable)
}

// executeMergeRelationship matches or creates a relationship between the
// pattern's endpoints and binds the relationship variable.
func (db *DB) executeMergeRelationship(ctx context.Context, m *CypherMerge, bindings map[string]any) error {
	return mergeRetry(ctx, bindings, func(b map[string]any) error { return db.mergeRelationshipOnce(ctx, m, b) })
}

// lockMergeEndpoints finds the nodes at both ends of a relationship and locks
// what the MERGE may create: the relationship if both exist, and otherwise the
// missing nodes (nobody else can link to a node that is not there yet).
func (db *DB) lockMergeEndpoints(ctx context.Context, rel *MergeRelPattern, bindings map[string]any) (left, right *Node, unlock func(), err error) {
	find := func() error {
		if left == nil {
			if left, err = db.resolveMergeEndpoint(rel.From, bindings); err != nil {
				return err
			}
		}
		if right == nil {
			right, err = db.resolveMergeEndpoint(rel.To, bindings)
		}
		return err
	}
	if err := find(); err != nil {
		return nil, nil, nil, err
	}
	for {
		hadLeft, hadRight := left != nil, right != nil
		var keys []string
		if !hadLeft {
			keys = append(keys, mergeNodeKey(rel.From.Labels, rel.From.Props))
		}
		if !hadRight {
			keys = append(keys, mergeNodeKey(rel.To.Labels, rel.To.Props))
		}
		unlock = db.lockMergeNodes(ctx, keys...)
		if err := find(); err != nil {
			unlock()
			return nil, nil, nil, err
		}
		if hadLeft == (left != nil) && hadRight == (right != nil) {
			if hadLeft && hadRight {
				unlockNodes, unlockEdge := unlock, db.lockMergeEdge(ctx, left.ID, right.ID)
				unlock = func() { unlockEdge(); unlockNodes() }
			}
			return left, right, unlock, nil
		}
		unlock() // someone else created a node meanwhile: lock what is left to do
	}
}

// findMergeEdge returns a relationship between two nodes that matches the
// pattern, or nil.
func (db *DB) findMergeEdge(rel *MergeRelPattern, left, right *Node) (*Edge, error) {
	dir := rel.Rel.Dir
	if dir != Incoming && dir != Both {
		dir = Outgoing
	}
	edges, err := db.getEdgesForNode(left.ID, dir)
	if err != nil {
		return nil, fmt.Errorf("cypher exec: MERGE relationship lookup failed: %w", err)
	}
	for _, e := range edges {
		if rel.Rel.Label != "" && !strings.EqualFold(e.Label, rel.Rel.Label) {
			continue
		}
		if len(rel.Rel.Props) > 0 && !matchProps(e.Props, rel.Rel.Props) {
			continue
		}
		other := e.To
		if dir == Incoming || (dir == Both && e.From != left.ID) {
			other = e.From
		}
		if other == right.ID {
			return e, nil
		}
	}
	return nil, nil
}

func (db *DB) mergeRelationshipOnce(ctx context.Context, m *CypherMerge, bindings map[string]any) error {
	rel := m.Relationship
	leftNode, rightNode, unlock, err := db.lockMergeEndpoints(ctx, rel, bindings)
	if err != nil {
		return err
	}
	defer unlock()

	cw := db.newCypherWriter(ctx)
	matched := func(existing *Edge) error {
		if rel.Rel.Variable != "" {
			bindings[rel.Rel.Variable] = existing
		}
		if err := db.applyMergeSetItems(cw, m.OnMatchSet, bindings); err != nil {
			return err
		}
		if err := cw.commit(); err != nil {
			return fmt.Errorf("cypher exec: MERGE failed: %w", err)
		}
		return nil
	}
	newEndpoint := leftNode == nil || rightNode == nil
	if !newEndpoint {
		existing, err := db.findMergeEdge(rel, leftNode, rightNode)
		if err != nil {
			return err
		}
		if existing != nil {
			return matched(existing)
		}
	}

	// Create missing endpoints and/or the relationship.
	createEndpoint := func(np NodePattern, existingNode *Node) (*Node, error) {
		if existingNode != nil {
			return existingNode, nil
		}
		// resolveMergeEndpoint already searched for an existing match; if we
		// reach here none exists and the endpoint is created.
		if err := db.writeGuard(); err != nil {
			return nil, err
		}
		props := make(Props, len(np.Props))
		for k, v := range np.Props {
			props[k] = v
		}
		n, err := cw.addNode(np.Labels, props)
		if err != nil {
			return nil, raceIfTaken(fmt.Errorf("cypher exec: MERGE endpoint create failed: %w", err))
		}
		return n, nil
	}
	leftNode, err = createEndpoint(rel.From, leftNode)
	if err != nil {
		return err
	}
	rightNode, err = createEndpoint(rel.To, rightNode)
	if err != nil {
		return err
	}
	if rel.From.Variable != "" {
		bindings[rel.From.Variable] = leftNode
	}
	if rel.To.Variable != "" {
		bindings[rel.To.Variable] = rightNode
	}

	if _, direct := cw.(*directCypherWriter); direct && newEndpoint {
		// This writer has already stored the nodes, so others may have found
		// them and linked them.
		defer db.lockMergeEdge(ctx, leftNode.ID, rightNode.ID)()
		existing, err := db.findMergeEdge(rel, leftNode, rightNode)
		if err != nil {
			return err
		}
		if existing != nil {
			return matched(existing)
		}
	}

	if err := db.writeGuard(); err != nil {
		return err
	}
	fromID, toID := leftNode.ID, rightNode.ID
	if rel.Rel.Dir == Incoming {
		fromID, toID = toID, fromID
	}
	var edgeProps Props
	if len(rel.Rel.Props) > 0 {
		edgeProps = make(Props, len(rel.Rel.Props))
		for k, v := range rel.Rel.Props {
			edgeProps[k] = v
		}
	}
	edge, err := cw.addEdge(fromID, toID, rel.Rel.Label, edgeProps)
	if err != nil {
		return fmt.Errorf("cypher exec: MERGE relationship create failed: %w", err)
	}
	if rel.Rel.Variable != "" {
		bindings[rel.Rel.Variable] = edge
	}
	if err := db.applyMergeSetItems(cw, m.OnCreateSet, bindings); err != nil {
		return err
	}
	if err := cw.commit(); err != nil {
		return raceIfTaken(fmt.Errorf("cypher exec: MERGE relationship failed: %w", err))
	}
	return nil
}

// resolveMergeEndpoint resolves a relationship MERGE endpoint from existing
// bindings or returns nil when the endpoint still needs to be found/created.
func (db *DB) resolveMergeEndpoint(np NodePattern, bindings map[string]any) (*Node, error) {
	if np.Variable != "" {
		if val, ok := bindings[np.Variable]; ok {
			n, isNode := val.(*Node)
			if !isNode || n == nil {
				return nil, fmt.Errorf("cypher exec: MERGE endpoint %q is not a node", np.Variable)
			}
			if !matchLabels(n.Labels, np.Labels) || !matchProps(n.Props, np.Props) {
				return nil, fmt.Errorf("cypher exec: bound node %q does not match MERGE relationship endpoint", np.Variable)
			}
			return n, nil
		}
	}
	if len(np.Labels) > 0 || len(np.Props) > 0 {
		candidates, err := db.findCandidates(np)
		if err != nil {
			return nil, err
		}
		if len(candidates) > 0 {
			return candidates[0], nil
		}
	}
	return nil, nil
}

// CypherCreate executes a CREATE Cypher query string.
// Accepts a context.Context for timeout/cancellation.
// Returns the result with creation statistics and optional RETURN data.
func (db *DB) CypherCreate(ctx context.Context, query string) (*CypherCreateResult, error) {
	if db.isClosed() {
		return nil, fmt.Errorf("graphdb: database is closed")
	}

	return safeExecuteResult(func() (*CypherCreateResult, error) {
		parsed, err := db.parseCached(query)
		if err != nil {
			return nil, err
		}
		if parsed.write == nil {
			return nil, fmt.Errorf("cypher exec: expected a CREATE query")
		}
		bound, err := parsed.bind(db, nil)
		if err != nil {
			return nil, err
		}
		w := bound.write
		if w.Explain == ExplainOnly {
			return &CypherCreateResult{}, nil
		}

		start := time.Now()
		result, err := db.executeCreate(ctx, w)
		rows := 0
		if result != nil {
			rows = len(result.Rows)
		}
		db.observeQuery(ctx, query, parsed, start, rows, err)
		return result, err
	})
}
