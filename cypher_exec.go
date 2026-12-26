package graphdb

import (
	"container/heap"
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
	"unicode/utf8"
)

// errLimitReached is a sentinel used to stop ForEachNode early when LIMIT is satisfied.
var errLimitReached = errors.New("graphdb: limit reached")

// --------------------------------------------------------------------------
// Cypher Executor — runs a parsed CypherQuery against the graph database.
//
// Public API:
//   result, err := db.Cypher("MATCH (a {name: 'Alice'})-[:FOLLOWS]->(b) RETURN b")
//   for _, row := range result.Rows { ... }
// --------------------------------------------------------------------------

// CypherResult holds the result of a Cypher query execution.
type CypherResult struct {
	Columns []string         // column names in RETURN order
	Rows    []map[string]any // each row is a map of column→value
	Plan    *QueryPlan       // non-nil when EXPLAIN or PROFILE was used
}

// Cypher parses and executes a Cypher query string against the database.
// Accepts a context.Context for timeout/cancellation — the context is checked
// at key iteration points; a cancelled context returns immediately with the
// context error.
//
// Supports both read (MATCH) and write (CREATE) queries. For CREATE queries,
// the result contains the created entities in Rows and creation statistics
// are tracked via metrics.
//
// Identical read query strings are cached after the first parse (lock-free).
// Safe for concurrent use.
//
// A query that uses $parameters must be run with CypherWithParams.
func (db *DB) Cypher(ctx context.Context, query string) (*CypherResult, error) {
	return db.CypherWithParams(ctx, query, nil)
}

// runParsed is the single execution path for a parsed statement: it binds
// parameters and dispatches to the read or write executor.
func (db *DB) runParsed(ctx context.Context, query string, parsed *parsedCypher, params map[string]any) (*CypherResult, error) {
	start := time.Now()
	result, err := db.dispatchParsed(ctx, parsed, params)
	rows := 0
	if result != nil {
		rows = len(result.Rows)
	}
	db.observeQuery(ctx, query, parsed, start, rows, err)
	return result, err
}

func (db *DB) dispatchParsed(ctx context.Context, parsed *parsedCypher, params map[string]any) (*CypherResult, error) {
	if !parsed.fast(db, params) {
		if parsed.isWrite() && !parsed.explainOnly() && IsReadOnly(ctx) {
			return nil, ErrWriteNotAllowed
		}
		if parsed.topK && !db.noFastReads && parsed.full.explain == ExplainNone {
			bound, err := parsed.bind(db, params)
			if err != nil {
				return nil, err
			}
			if res, handled, err := db.tryTopK(ctx, bound.read); handled || err != nil {
				return plainRows(res), err
			}
		}
		return db.runStatement(ctx, parsed.full, params)
	}
	parsed, err := parsed.bind(db, params)
	if err != nil {
		return nil, err
	}
	res, err := db.executeCypher(ctx, parsed.read)
	return plainRows(res), err
}

// plainRows gives stored numbers in a result the types that compiled statements
// return: int64 and float64, whatever size they are stored with.
func plainRows(res *CypherResult) *CypherResult {
	if res != nil {
		for _, row := range res.Rows {
			plainRow(row)
		}
	}
	return res
}

func plainRow(row map[string]any) map[string]any {
	for k, v := range row {
		switch v.(type) {
		case nil, string, int64, float64, bool, *Node, *Edge:
		default:
			row[k] = plainValue(v)
		}
	}
	return row
}

// CypherWithParams parses and executes a parameterized Cypher query.
// Accepts a context.Context for timeout/cancellation.
// Parameters are referenced in the query as $name and resolved from the params
// map, in reads and writes alike. A $name missing from params is an error.
//
// Example:
//
//	db.CypherWithParams(ctx,
//	    "MATCH (n {name: $name}) WHERE n.age > $minAge RETURN n",
//	    map[string]any{"name": "Alice", "minAge": 25},
//	)
func (db *DB) CypherWithParams(ctx context.Context, query string, params map[string]any) (*CypherResult, error) {
	if db.isClosed() {
		return nil, fmt.Errorf("graphdb: database is closed")
	}

	// Panic recovery: any panic inside query execution is caught and
	// returned as an error wrapping ErrQueryPanic, keeping the DB operational.
	return safeExecuteResult(func() (*CypherResult, error) {
		// Apply default query timeout if the caller didn't set a deadline.
		ctx, cancel := db.governor.wrapContext(ctx)
		defer cancel()

		parsed, err := db.parseCached(query)
		if err != nil {
			return nil, err
		}
		return db.runParsed(ctx, query, parsed, params)
	})
}

// executeCypher runs a read that fastRead accepted. All other statements are
// compiled, see cypher_compile.go.
func (db *DB) executeCypher(ctx context.Context, q *CypherQuery) (*CypherResult, error) {
	// LIMIT 0: nothing to read. Handled here once, before any fast path.
	if q.ZeroLimit {
		return q.noRows(), nil
	}

	return db.execNodeMatch(ctx, q)
}

// annotateProfileStats fills in actual row counts and timing on a plan tree.
func annotateProfileStats(node *PlanNode, totalRows int, elapsed time.Duration) {
	// Walk the plan tree and set the actual rows/time on the root.
	// A more sophisticated implementation would instrument each operator separately.
	node.ActualRows = totalRows
	node.ElapsedTime = elapsed
	for _, child := range node.Children {
		child.ActualRows = totalRows
	}
}

// ---------------------------------------------------------------------------
// Strategy 1: Simple node match — MATCH (n) / MATCH (n {name: "Alice"})
// ---------------------------------------------------------------------------

var errContextDone = errors.New("graphdb: context done")

func (db *DB) execNodeMatch(ctx context.Context, q *CypherQuery) (*CypherResult, error) {
	nodePat := q.Match.Pattern.Nodes[0]
	varName := nodePat.Variable
	if varName == "" {
		varName = "_n" // anonymous
	}

	hasOrderBy := len(q.OrderBy) > 0
	limit := q.Limit
	pipeline := q.hasRowPipeline()
	earlyLimit := 0
	if limit > 0 && !hasOrderBy && !pipeline {
		earlyLimit = limit + q.Skip
	}

	// Fast path for MATCH (p:Label) RETURN count(*) / count(p).
	if res, handled, err := db.tryFastLabelCount(ctx, q, nodePat, varName); handled {
		return res, err
	}

	// ------------------------------------------------------------------
	// Optimization 0: index-first candidate lookup.
	// Any indexed equality — unique constraint, composite index, inline
	// property, or WHERE equality — is resolved BEFORE a label scan.
	// This keeps labeled point lookups O(1) instead of materializing every
	// member of the label.
	// ------------------------------------------------------------------
	sharedRead := !varNeedsWholeNode(q, varName)
	if nodes, handled, err := db.indexedNodeCandidatesMode(nodePat, q.Where, varName, sharedRead); handled {
		if err != nil {
			return nil, err
		}
		return db.projectResults(q, nodes, nil, varName, "")
	}

	// ------------------------------------------------------------------
	// Optimization 2: indexed range predicate.
	//   MATCH (n) WHERE n.age >= 30 AND n.age <= 35 → ordered index seek.
	// ------------------------------------------------------------------
	for _, rp := range extractWhereRanges(q.Where, varName) {
		if db.HasRangeIndex(rp.prop) {
			return db.execNodeMatchByRange(ctx, q, nodePat, varName, rp)
		}
	}

	// ------------------------------------------------------------------
	// Optimization 3: ORDER BY an indexed property → walk ordered index
	// in the requested direction (stopping early when LIMIT is present).
	// ------------------------------------------------------------------
	if prop, desc, ok := db.orderByIndexProp(q, varName); ok {
		if res, handled, err := db.execNodeMatchByOrderedIndex(ctx, q, nodePat, varName, prop, desc); handled {
			return res, err
		}
	}

	// ------------------------------------------------------------------
	// Optimization 4: Streaming label scan (only when no index applies).
	//   Nodes are decoded one at a time; with LIMIT and no ORDER BY the
	//   scan stops as soon as enough rows are collected.
	// ------------------------------------------------------------------
	if len(nodePat.Labels) > 0 {
		projector, streamNode := db.newNodeStreamProjector(q, varName)
		usage := analyzeVarUsage(q, varName)
		needProps := len(nodePat.Props) > 0 || usage.needsProps
		needLabels := len(nodePat.Labels) > 1 || usage.needsLabels
		var projectProps map[string]bool
		if needProps {
			projectProps = projectedPropsFor(usage, nodePat.Props)
		}
		scalarTop := false
		var scalarProp string
		var scalarDesc bool
		if hasOrderBy && limit > 0 && !pipeline && len(q.OrderBy) == 1 &&
			q.OrderBy[0].Expr.Kind == ExprPropAccess && q.OrderBy[0].Expr.Object == varName {
			scalarTop = true
			scalarProp = q.OrderBy[0].Expr.Property
			scalarDesc = q.OrderBy[0].Desc
		}
		var nodes []*Node
		var topK *topKHeap
		var scalarHeap *scalarTopKHeap
		if scalarTop {
			scalarHeap = newScalarTopKHeap(scalarDesc, limit+q.Skip)
		} else if hasOrderBy && limit > 0 && !pipeline {
			topK = newTopKHeap(q.OrderBy, limit+q.Skip)
		}
		projectorOK := projector == nil || !projector.simple
		canParallel := len(db.shards) == 1 && len(nodePat.Labels) == 1 &&
			len(nodePat.Props) == 0 && q.Where == nil && needProps && !needLabels &&
			projectProps != nil && db.opts.MaxResultRows == 0 && projectorOK &&
			parallelScanWorkers() > 1 && db.shards[0].nextNodeID.Load() >= parallelLabelScanThreshold
		if streamNode && canParallel && projector.canReuseNode() {
			res, err := db.parallelStreamingLabelScan(ctx, q, varName, nodePat.Labels[0], parallelScanWorkers(), projectProps)
			if err != nil {
				return nil, err
			}
			return res, nil
		}
		if scalarTop && canParallel {
			h, err := db.parallelScalarTopK(ctx, nodePat.Labels[0], scalarProp, scalarDesc, limit+q.Skip, parallelScanWorkers())
			if err != nil {
				return nil, err
			}
			return db.projectScalarTopK(q, h, varName)
		}
		streamReuse := streamNode && !needLabels && needProps && projectProps != nil &&
			len(nodePat.Labels) == 1 && projector.canReuseNode()
		topKReuse := scalarTop && !needLabels && needProps && projectProps != nil && len(nodePat.Labels) == 1
		var filterPropsSet, matchPropsSet map[string]bool
		splitFilterScan := streamReuse && projector.simple && q.Where != nil
		if splitFilterScan {
			whereQ := *q
			whereQ.Return = ReturnClause{}
			whereQ.OrderBy = nil
			filterPropsSet = projectedPropsFor(analyzeVarUsage(&whereQ, varName), nodePat.Props)
			returnQ := *q
			returnQ.Where = nil
			returnQ.OrderBy = nil
			matchPropsSet = projectedPropsFor(analyzeVarUsage(&returnQ, varName), nil)
		}
		matched := 0
		filterNode := func(n *Node) (bool, error) {
			if needProps && !matchProps(n.Props, nodePat.Props) {
				return false, nil
			}
			if q.Where != nil {
				ok, err := evalBoolNode(q.Where, varName, n)
				if err != nil {
					return false, err
				}
				if !ok {
					return false, nil
				}
			}
			return true, nil
		}
		matchNode := func(n *Node) error {
			matched++
			if err := projector.add(n); err != nil {
				return err
			}
			if earlyLimit > 0 && matched >= earlyLimit {
				return errLimitReached
			}
			if err := db.governor.checkRowCount(matched); err != nil {
				return errRowLimitReached
			}
			return nil
		}
		scanNode := func(n *Node) error {
			if len(nodePat.Labels) > 1 && !matchLabels(n.Labels, nodePat.Labels) {
				return nil
			}
			if needProps && !matchProps(n.Props, nodePat.Props) {
				return nil
			}
			if q.Where != nil {
				ok, err := evalBoolNode(q.Where, varName, n)
				if err != nil {
					return err
				}
				if !ok {
					return nil
				}
			}
			matched++
			if streamNode {
				if err := projector.add(n); err != nil {
					return err
				}
			} else if scalarHeap != nil {
				val := getProperty(n, scalarProp)
				if topKReuse {
					scalarHeap.offerClone(val, n)
				} else {
					scalarHeap.offerOwned(val, n)
				}
			} else if topK != nil {
				topK.offer(topKItem{sortKey: evalSortKeyNode(q.OrderBy, n, varName), source: n})
			} else {
				nodes = append(nodes, n)
			}
			if earlyLimit > 0 && matched >= earlyLimit {
				return errLimitReached
			}
			// Governor: abort if we've accumulated more rows than MaxResultRows.
			if err := db.governor.checkRowCount(matched); err != nil {
				return errRowLimitReached
			}
			return nil
		}
		var err error
		if splitFilterScan {
			err = db.forEachByLabelFilteredReuse(ctx, nodePat.Labels[0], filterPropsSet, matchPropsSet, filterNode, matchNode)
		} else if streamReuse || topKReuse {
			err = db.forEachByLabelProjectedReuse(ctx, nodePat.Labels[0], needProps, needLabels, projectProps, scanNode)
		} else {
			err = db.forEachByLabelProjected(ctx, nodePat.Labels[0], needProps, needLabels, projectProps, scanNode)
		}
		if errors.Is(err, errRowLimitReached) {
			return nil, ErrResultTooLarge
		}
		if err != nil && !errors.Is(err, errLimitReached) {
			return nil, err
		}
		if streamNode {
			return projector.finish()
		}
		if scalarHeap != nil {
			return db.projectScalarTopK(q, scalarHeap, varName)
		}
		if topK != nil {
			return db.projectNodeTopK(q, topK, varName)
		}
		return db.projectResults(q, nodes, nil, varName, "")
	}

	// ------------------------------------------------------------------
	// Fallback: full scan with inline filter + LIMIT push-down.
	// ------------------------------------------------------------------
	var nodes []*Node
	var topK *topKHeap
	if hasOrderBy && limit > 0 && !pipeline {
		topK = newTopKHeap(q.OrderBy, limit+q.Skip)
	}
	projector, streamNode := db.newNodeStreamProjector(q, varName)
	matched := 0
	err := db.forEachNode(func(n *Node) error {
		// Check context cancellation periodically.
		if err := ctx.Err(); err != nil {
			return errContextDone
		}
		// Inline property filter.
		if !matchProps(n.Props, nodePat.Props) {
			return nil
		}
		// WHERE clause filter.
		if q.Where != nil {
			ok, err := evalBoolNode(q.Where, varName, n)
			if err != nil {
				return err
			}
			if !ok {
				return nil
			}
		}
		matched++
		if streamNode {
			if err := projector.add(n); err != nil {
				return err
			}
		} else if topK != nil {
			topK.offer(topKItem{sortKey: evalSortKeyNode(q.OrderBy, n, varName), source: n})
		} else {
			nodes = append(nodes, n)
		}

		// Early exit: if LIMIT with no ORDER BY (and no pipeline), stop once we have enough.
		if earlyLimit > 0 && matched >= earlyLimit {
			return errLimitReached
		}

		// Governor: abort if we've accumulated more rows than MaxResultRows.
		// This prevents OOM on unbounded full scans without a LIMIT clause.
		if err := db.governor.checkRowCount(matched); err != nil {
			return errRowLimitReached
		}
		return nil
	})
	if errors.Is(err, errContextDone) {
		return nil, ctx.Err()
	}
	if errors.Is(err, errRowLimitReached) {
		return nil, ErrResultTooLarge
	}
	if err != nil && !errors.Is(err, errLimitReached) {
		return nil, err
	}
	if streamNode {
		return projector.finish()
	}
	if topK != nil {
		return db.projectNodeTopK(q, topK, varName)
	}

	return db.projectResults(q, nodes, nil, varName, "")
}

// tryFastLabelCount handles the common aggregate shape
// MATCH (n:Label) RETURN count(*) / count(n) by counting label-index keys
// without decoding node properties or materializing nodes.
func (db *DB) tryFastLabelCount(ctx context.Context, q *CypherQuery, nodePat NodePattern, varName string) (*CypherResult, bool, error) {
	if q.Return.Distinct ||
		len(q.Return.Items) != 1 || len(q.OrderBy) != 0 || q.Where != nil ||
		len(nodePat.Props) != 0 || len(nodePat.Labels) != 1 || q.Limit != 0 || q.Skip != 0 {
		return nil, false, nil
	}
	item := q.Return.Items[0]
	if item.Expr.Kind != ExprFuncCall || !strings.EqualFold(item.Expr.FuncName, "count") || len(item.Expr.Args) != 1 || item.Expr.FuncDistinct {
		return nil, false, nil
	}
	arg := item.Expr.Args[0]
	if arg.Kind != ExprStar {
		if arg.Kind != ExprVarRef || arg.Variable != varName {
			return nil, false, nil
		}
	}
	count, err := db.countByLabel(ctx, nodePat.Labels[0])
	if err != nil {
		return nil, true, err
	}
	col := returnItemName(item)
	return &CypherResult{
		Columns: []string{col},
		Rows:    []map[string]any{{col: count}},
	}, true, nil
}

// evalSortKeyNode is evalSortKey with a fast path for a single property or
// variable ORDER BY that avoids allocating a binding map per scanned node.
func evalSortKeyNode(orderBy []OrderItem, n *Node, varName string) []any {
	if len(orderBy) == 1 {
		e := &orderBy[0].Expr
		switch e.Kind {
		case ExprPropAccess:
			if e.Object == varName {
				return []any{n.Props[e.Property]}
			}
		case ExprVarRef:
			if e.Variable == varName {
				return []any{n}
			}
		}
	}
	return evalSortKey(orderBy, map[string]any{varName: n})
}

// projectNodeTopK projects nodes already selected/sorted by a top-K heap,
// applying SKIP before projection.
func (db *DB) projectNodeTopK(q *CypherQuery, h *topKHeap, varName string) (*CypherResult, error) {
	sorted := h.sorted()
	if q.Skip > 0 {
		if q.Skip >= len(sorted) {
			sorted = nil
		} else {
			sorted = sorted[q.Skip:]
		}
	}
	nodes := make([]*Node, len(sorted))
	for i, item := range sorted {
		nodes[i] = item.source.(*Node)
	}
	outQ := *q
	outQ.OrderBy = nil
	outQ.Skip = 0
	outQ.Limit = 0
	return db.projectResults(&outQ, nodes, nil, varName, "")
}

// indexedNodeCandidates resolves a single-node pattern through the best
// available index and applies all remaining label/property/WHERE filters.
//
// handled is false when no index can serve the pattern; the caller must then
// fall back to a label scan or full scan. A handled=true result is final,
// including when it is empty.
func (db *DB) indexedNodeCandidates(np NodePattern, where *Expression, varName string) (nodes []*Node, handled bool, err error) {
	return db.indexedNodeCandidatesMode(np, where, varName, false)
}

func (db *DB) indexedNodeCandidatesMode(np NodePattern, where *Expression, varName string, shared bool) (nodes []*Node, handled bool, err error) {
	var candidates []*Node

	// 1. Unique constraint: exact (label, property) point lookup.
	for _, label := range np.Labels {
		for prop, val := range np.Props {
			if !db.HasUniqueConstraint(label, prop) {
				continue
			}
			n, err := db.findByUniqueConstraint(label, prop, val, shared)
			if err != nil {
				return nil, true, err
			}
			if n != nil {
				candidates = []*Node{n}
			}
			handled = true
			break
		}
		if handled {
			break
		}
	}

	// 2. WHERE equality against a unique constraint.
	if !handled && where != nil {
		if prop, val, ok := extractWhereEquality(where, varName); ok {
			for _, label := range np.Labels {
				if !db.HasUniqueConstraint(label, prop) {
					continue
				}
				n, err := db.findByUniqueConstraint(label, prop, val, shared)
				if err != nil {
					return nil, true, err
				}
				if n != nil {
					candidates = []*Node{n}
				}
				handled = true
				break
			}
		}
	}

	// 3. Composite index for multi-property patterns.
	if !handled && len(np.Props) >= 2 {
		propNames := make([]string, 0, len(np.Props))
		for k := range np.Props {
			propNames = append(propNames, k)
		}
		if db.HasCompositeIndex(propNames...) {
			filters := make(map[string]any, len(np.Props))
			for k, v := range np.Props {
				filters[k] = v
			}
			candidates, err = db.FindByCompositeIndex(filters)
			if err != nil {
				return nil, true, err
			}
			handled = true
		}
	}

	// 4. Secondary property index for an inline equality.
	if !handled && len(np.Props) > 0 {
		for key, val := range np.Props {
			if !db.HasIndex(key) {
				continue
			}
			candidates, err = db.findByProperty(key, val, shared)
			if err != nil {
				return nil, true, err
			}
			handled = true
			break
		}
	}

	// 5. Secondary property index for a WHERE equality.
	if !handled && where != nil {
		if prop, val, ok := extractWhereEquality(where, varName); ok && db.HasIndex(prop) {
			candidates, err = db.findByProperty(prop, val, shared)
			if err != nil {
				return nil, true, err
			}
			handled = true
		}
	}

	if !handled {
		return nil, false, nil
	}

	// The index narrows the search; verify every other constraint on the
	// (small) candidate set so label+index combinations stay correct.
	filtered := candidates[:0]
	for _, n := range candidates {
		if !matchLabels(n.Labels, np.Labels) || !matchProps(n.Props, np.Props) {
			continue
		}
		if where != nil {
			ok, err := evalBoolNode(where, varName, n)
			if err != nil {
				return nil, true, err
			}
			if !ok {
				continue
			}
		}
		filtered = append(filtered, n)
	}
	return filtered, true, nil
}

// extractWhereEquality checks if a WHERE expression is a simple equality comparison
// (e.g. n.city = "Istanbul") that can be resolved via index lookup.
// Returns (propertyName, literalValue, true) if extractable, or ("", nil, false).
func extractWhereEquality(where *Expression, nodeVar string) (string, any, bool) {
	if where == nil {
		return "", nil, false
	}

	// Direct equality: n.prop = literal
	if where.Kind == ExprComparison && where.Op == OpEq {
		if where.Left != nil && where.Left.Kind == ExprPropAccess && where.Left.Object == nodeVar &&
			where.Right != nil && where.Right.Kind == ExprLiteral {
			return where.Left.Property, where.Right.LitValue, true
		}
		// Reversed: literal = n.prop
		if where.Right != nil && where.Right.Kind == ExprPropAccess && where.Right.Object == nodeVar &&
			where.Left != nil && where.Left.Kind == ExprLiteral {
			return where.Right.Property, where.Left.LitValue, true
		}
	}

	// AND expression: extract from first matching operand.
	if where.Kind == ExprAnd {
		for _, op := range where.Operands {
			if prop, val, ok := extractWhereEquality(&op, nodeVar); ok {
				return prop, val, true
			}
		}
	}

	return "", nil, false
}

// ---------------------------------------------------------------------------
// Strategy 2: Single-hop pattern — MATCH (a)-[r:LABEL]->(b)
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Strategy 3: Variable-length path — MATCH (a)-[:LABEL*min..max]->(b)
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Candidate finding — index-aware
// ---------------------------------------------------------------------------

func (db *DB) findCandidatesMode(np NodePattern, shared bool) ([]*Node, error) {
	if nodes, handled, err := db.indexedNodeCandidatesMode(np, nil, "", shared); handled {
		return nodes, err
	}

	// Label-based lookup using idx_node_label (no index applies).
	if len(np.Labels) > 0 {
		candidates, err := db.FindByLabel(np.Labels[0])
		if err != nil {
			return nil, err
		}
		if len(np.Labels) > 1 || len(np.Props) > 0 {
			var filtered []*Node
			for _, n := range candidates {
				if matchLabels(n.Labels, np.Labels) && matchProps(n.Props, np.Props) {
					filtered = append(filtered, n)
				}
			}
			return filtered, nil
		}
		return candidates, nil
	}

	if len(np.Props) == 0 {
		// No inline filter → all nodes.
		var nodes []*Node
		err := db.forEachNode(func(n *Node) error {
			nodes = append(nodes, n)
			return nil
		})
		return nodes, err
	}

	// No index available → full scan fallback.
	return db.FindNodes(func(n *Node) bool {
		return matchProps(n.Props, np.Props)
	})
}

// matchLabels checks if a node's labels contain all required labels.
// It avoids allocating a set: node label lists are normally tiny (1-3 labels)
// and this runs in point-read and traversal inner loops.
func matchLabels(nodeLabels, required []string) bool {
	if len(required) == 0 {
		return true
	}
	for _, r := range required {
		found := false
		for _, l := range nodeLabels {
			if l == r {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

// ---------------------------------------------------------------------------
// Result projection
// ---------------------------------------------------------------------------

// projectResults handles RETURN / ORDER BY / LIMIT for simple node matches.
func (db *DB) projectResults(q *CypherQuery, nodes []*Node, edges []*Edge, nodeVar, edgeVar string) (*CypherResult, error) {
	// Queries with aggregation, DISTINCT, WITH or UNWIND go through the
	// binding pipeline so all pattern shapes share the same semantics.
	if q.hasRowPipeline() {
		bindings := make([]map[string]any, len(nodes))
		for i, n := range nodes {
			bindings[i] = map[string]any{nodeVar: n}
		}
		return db.projectQueryRows(q, bindings)
	}

	result := &CypherResult{}

	// Build column names.
	result.Columns = make([]string, len(q.Return.Items))
	for i := range q.Return.Items {
		result.Columns[i] = returnItemName(q.Return.Items[i])
	}

	// ------------------------------------------------------------------
	// Optimization: ORDER BY + LIMIT → heap-based top-K selection.
	// Avoids creating N result maps and O(N log N) sort; instead maintains
	// a heap of K items → O(N log K), and only builds K result maps.
	// ------------------------------------------------------------------
	if len(q.OrderBy) > 0 && q.Limit > 0 {
		k := q.Limit + q.Skip
		h := newTopKHeap(q.OrderBy, k)

		for _, n := range nodes {
			bindings := map[string]any{nodeVar: n}
			sortKey := evalSortKey(q.OrderBy, bindings)
			h.offer(topKItem{sortKey: sortKey, source: n})
		}

		// Extract in correct order and build result rows.
		sorted := h.sorted()
		if q.Skip > 0 {
			if q.Skip >= len(sorted) {
				sorted = nil
			} else {
				sorted = sorted[q.Skip:]
			}
		}
		for _, item := range sorted {
			n := item.source.(*Node)
			bindings := map[string]any{nodeVar: n}
			row := make(map[string]any)
			for _, ri := range q.Return.Items {
				colName := returnItemName(ri)
				val, err := evalExpr(&ri.Expr, bindings)
				if err != nil {
					return nil, err
				}
				row[colName] = val
			}
			result.Rows = append(result.Rows, row)
		}
		return result, nil
	}

	// Build rows (no ORDER BY + LIMIT fast-path).
	if len(nodes) > 0 {
		result.Rows = make([]map[string]any, 0, len(nodes))
	}
	for _, n := range nodes {
		row := make(map[string]any, len(q.Return.Items))
		var bindings map[string]any
		for i := range q.Return.Items {
			item := &q.Return.Items[i]
			colName := returnItemName(*item)
			if val, ok, err := evalNodeExprFast(&item.Expr, nodeVar, n); ok {
				if err != nil {
					return nil, err
				}
				row[colName] = val
				continue
			}
			if bindings == nil {
				bindings = map[string]any{nodeVar: n}
			}
			val, err := evalExpr(&item.Expr, bindings)
			if err != nil {
				return nil, err
			}
			row[colName] = val
		}
		result.Rows = append(result.Rows, row)
	}

	// ORDER BY (without LIMIT — full sort)
	if len(q.OrderBy) > 0 {
		sortRows(result.Rows, q.OrderBy)
	}

	if q.Skip > 0 {
		if q.Skip >= len(result.Rows) {
			result.Rows = nil
		} else {
			result.Rows = result.Rows[q.Skip:]
		}
	}

	// LIMIT (without ORDER BY already handled by LIMIT push-down)
	if q.Limit > 0 && len(result.Rows) > q.Limit {
		result.Rows = result.Rows[:q.Limit]
	}

	return result, nil
}

// ---------------------------------------------------------------------------
// Top-K Heap — selects the K best items from a stream using O(N log K) time.
// ---------------------------------------------------------------------------

// topKItem wraps a sort key and the original source object.
type topKItem struct {
	sortKey []any // pre-evaluated ORDER BY values
	source  any   // *Node or resultRow
}

// topKHeap implements container/heap.Interface.
// The root holds the "worst" item among the current top-K set,
// so it can be cheaply evicted when a better candidate arrives.
type topKHeap struct {
	items   []topKItem
	orderBy []OrderItem
	limit   int
}

func newTopKHeap(orderBy []OrderItem, limit int) *topKHeap {
	return &topKHeap{
		items:   make([]topKItem, 0, limit),
		orderBy: orderBy,
		limit:   limit,
	}
}

func (h *topKHeap) Len() int { return len(h.items) }

// Less: the "worst" item (should appear LAST in the final result) goes to root.
// For DESC: smallest value is worst → min-heap on sort key.
// For ASC: largest value is worst → max-heap on sort key.
func (h *topKHeap) Less(i, j int) bool {
	for idx, oi := range h.orderBy {
		cmp := orderValues(h.items[i].sortKey[idx], h.items[j].sortKey[idx])
		if cmp == 0 {
			continue
		}
		if oi.Desc {
			return cmp < 0 // min-heap: smallest at root (worst for DESC)
		}
		return cmp > 0 // max-heap: largest at root (worst for ASC)
	}
	return false
}

func (h *topKHeap) Swap(i, j int) { h.items[i], h.items[j] = h.items[j], h.items[i] }

func (h *topKHeap) Push(x any) { h.items = append(h.items, x.(topKItem)) }

func (h *topKHeap) Pop() any {
	n := len(h.items)
	item := h.items[n-1]
	h.items = h.items[:n-1]
	return item
}

// offer adds an item to the heap if it belongs in the top-K.
func (h *topKHeap) offer(item topKItem) {
	if len(h.items) < h.limit {
		heap.Push(h, item)
		return
	}
	// Check if the new item is "better" than the worst (root).
	if h.isBetter(item.sortKey, h.items[0].sortKey) {
		h.items[0] = item
		heap.Fix(h, 0)
	}
}

// isBetter returns true if sortKey a should appear before sortKey b
// in the final result ordering.
func (h *topKHeap) isBetter(a, b []any) bool {
	for idx, oi := range h.orderBy {
		cmp := orderValues(a[idx], b[idx])
		if cmp == 0 {
			continue
		}
		if oi.Desc {
			return cmp > 0 // larger is better for DESC
		}
		return cmp < 0 // smaller is better for ASC
	}
	return false
}

// sorted extracts all items from the heap in correct result order.
func (h *topKHeap) sorted() []topKItem {
	n := len(h.items)
	result := make([]topKItem, n)
	// Pop items from heap: they come out "worst first" → reverse.
	for i := n - 1; i >= 0; i-- {
		result[i] = heap.Pop(h).(topKItem)
	}
	return result
}

// evalSortKey evaluates all ORDER BY expressions for a given bindings context.
func evalSortKey(orderBy []OrderItem, bindings map[string]any) []any {
	key := make([]any, len(orderBy))
	for i, oi := range orderBy {
		val, _ := evalExpr(&oi.Expr, bindings)
		key[i] = val
	}
	return key
}

// returnItemName computes the column name for a return item.
func returnItemName(item ReturnItem) string {
	if item.Alias != "" {
		return item.Alias
	}
	if item.columnName != "" {
		return item.columnName
	}
	return exprName(item.Expr)
}

// exprName returns a readable name for an expression (used as column name).
func exprName(e Expression) string {
	switch e.Kind {
	case ExprVarRef:
		return e.Variable
	case ExprPropAccess:
		return e.Object + "." + e.Property
	case ExprFuncCall:
		args := make([]string, len(e.Args))
		for i, a := range e.Args {
			args[i] = exprName(a)
		}
		inner := strings.Join(args, ", ")
		if e.FuncDistinct {
			inner = "DISTINCT " + inner
		}
		return e.FuncName + "(" + inner + ")"
	case ExprCase:
		return "CASE ... END"
	case ExprList:
		parts := make([]string, len(e.Operands))
		for i := range e.Operands {
			parts[i] = exprName(e.Operands[i])
		}
		return "[" + strings.Join(parts, ", ") + "]"
	case ExprStar:
		return "*"
	default:
		return "expr"
	}
}

// ---------------------------------------------------------------------------
// Expression evaluation
// ---------------------------------------------------------------------------

// evalExpr evaluates an expression against a set of variable bindings.
func evalExpr(e *Expression, bindings map[string]any) (any, error) {
	switch e.Kind {
	case ExprLiteral:
		return e.LitValue, nil

	case ExprVarRef:
		val, ok := bindings[e.Variable]
		if !ok {
			return nil, fmt.Errorf("cypher exec: unbound variable %q", e.Variable)
		}
		return val, nil

	case ExprPropAccess:
		obj, ok := bindings[e.Object]
		if !ok {
			return nil, fmt.Errorf("cypher exec: unbound variable %q", e.Object)
		}
		if obj == nil {
			return nil, nil // OPTIONAL MATCH: unmatched binding
		}
		return getProperty(obj, e.Property), nil

	case ExprFuncCall:
		if isVectorFunc(e.FuncName) {
			return evalVectorFunc(e, bindings)
		}
		return evalFunc(e.FuncName, e.Args, bindings)

	case ExprComparison:
		return evalComparison(e, bindings)

	case ExprAnd, ExprOr:
		l := logic{stop: e.Kind == ExprOr}
		for i := range e.Operands {
			v, err := evalExpr(&e.Operands[i], bindings)
			if err != nil {
				return nil, err
			}
			if l.add(v) {
				return l.stop, nil
			}
		}
		return l.result(), nil

	case ExprNot:
		v, err := evalExpr(e.Inner, bindings)
		if err != nil {
			return nil, err
		}
		return notValue(v), nil

	case ExprList:
		out := make([]any, len(e.Operands))
		for i := range e.Operands {
			v, err := evalExpr(&e.Operands[i], bindings)
			if err != nil {
				return nil, err
			}
			out[i] = v
		}
		return out, nil

	case ExprCase:
		return evalCaseExpr(e, bindings)

	case ExprStar:
		return nil, fmt.Errorf("cypher exec: '*' is only valid inside count(*)")

	default:
		return nil, fmt.Errorf("cypher exec: unsupported expression kind %d", e.Kind)
	}
}

// evalCaseExpr evaluates a simple or searched CASE expression.
func evalCaseExpr(e *Expression, bindings map[string]any) (any, error) {
	var operand any
	hasOperand := e.CaseOperand != nil
	if hasOperand {
		v, err := evalExpr(e.CaseOperand, bindings)
		if err != nil {
			return nil, err
		}
		operand = v
	}
	for i := range e.CaseWhens {
		cw := &e.CaseWhens[i]
		wv, err := evalExpr(&cw.When, bindings)
		if err != nil {
			return nil, err
		}
		if caseMatches(hasOperand, operand, wv) {
			return evalExpr(&cw.Then, bindings)
		}
	}
	if e.CaseElse != nil {
		return evalExpr(e.CaseElse, bindings)
	}
	return nil, nil
}

// evalBool evaluates an expression and coerces the result to bool.
func evalBool(e *Expression, bindings map[string]any) (bool, error) {
	val, err := evalExpr(e, bindings)
	if err != nil {
		return false, err
	}
	return toBool(val), nil
}

// evalNodeExprFast evaluates expressions over a single node binding without
// allocating a bindings map for property/literal comparisons, boolean logic,
// and variable references. ok=false means the caller should fall back to the
// generic evalExpr path.
func evalNodeExprFast(e *Expression, varName string, n *Node) (any, bool, error) {
	if e == nil {
		return nil, false, nil
	}
	switch e.Kind {
	case ExprLiteral:
		return e.LitValue, true, nil
	case ExprVarRef:
		if e.Variable == varName {
			return n, true, nil
		}
	case ExprPropAccess:
		if e.Object == varName {
			if n == nil {
				return nil, true, nil
			}
			return getProperty(n, e.Property), true, nil
		}
	case ExprComparison:
		left, lok, err := evalNodeExprFast(e.Left, varName, n)
		if err != nil || !lok {
			return nil, false, err
		}
		right, rok, err := evalNodeExprFast(e.Right, varName, n)
		if err != nil || !rok {
			return nil, false, err
		}
		return evalComparisonValues(e.Op, left, right), true, nil
	case ExprAnd, ExprOr:
		l := logic{stop: e.Kind == ExprOr}
		for i := range e.Operands {
			v, ok, err := evalNodeExprFast(&e.Operands[i], varName, n)
			if err != nil || !ok {
				return nil, false, err
			}
			if l.add(v) {
				return l.stop, true, nil
			}
		}
		return l.result(), true, nil
	case ExprNot:
		v, ok, err := evalNodeExprFast(e.Inner, varName, n)
		if err != nil || !ok {
			return nil, false, err
		}
		return notValue(v), true, nil
	case ExprCase:
		// CASE can be evaluated without bindings when it only references the
		// single node variable; otherwise fall back to generic evaluation.
		if exprUsesOnlyVar(e, varName) {
			v, err := evalCaseExpr(e, map[string]any{varName: n})
			return v, err == nil, err
		}
	}
	return nil, false, nil
}

// exprUsesOnlyVar reports whether every variable reference in e is varName.
// Used to allow fast single-node evaluation of CASE expressions.
func exprUsesOnlyVar(e *Expression, varName string) bool {
	if e == nil {
		return true
	}
	switch e.Kind {
	case ExprVarRef:
		return e.Variable == varName
	case ExprPropAccess:
		return e.Object == varName
	case ExprFuncCall:
		for i := range e.Args {
			if !exprUsesOnlyVar(&e.Args[i], varName) {
				return false
			}
		}
	case ExprComparison:
		return exprUsesOnlyVar(e.Left, varName) && exprUsesOnlyVar(e.Right, varName)
	case ExprAnd, ExprOr, ExprList:
		for i := range e.Operands {
			if !exprUsesOnlyVar(&e.Operands[i], varName) {
				return false
			}
		}
	case ExprNot:
		return exprUsesOnlyVar(e.Inner, varName)
	case ExprCase:
		if !exprUsesOnlyVar(e.CaseOperand, varName) || !exprUsesOnlyVar(e.CaseElse, varName) {
			return false
		}
		for i := range e.CaseWhens {
			if !exprUsesOnlyVar(&e.CaseWhens[i].When, varName) || !exprUsesOnlyVar(&e.CaseWhens[i].Then, varName) {
				return false
			}
		}
	}
	return true
}

func evalBoolNode(e *Expression, varName string, n *Node) (bool, error) {
	if e == nil {
		return true, nil
	}
	if v, ok, err := evalNodeExprFast(e, varName, n); ok {
		if err != nil {
			return false, err
		}
		return toBool(v), nil
	}
	return evalBool(e, map[string]any{varName: n})
}

// evalComparison evaluates a comparison expression.
func evalComparison(e *Expression, bindings map[string]any) (any, error) {
	left, err := evalExpr(e.Left, bindings)
	if err != nil {
		return nil, err
	}
	right, err := evalExpr(e.Right, bindings)
	if err != nil {
		return nil, err
	}

	return evalComparisonValues(e.Op, left, right), nil
}

// evalFunc evaluates a built-in function call.
func evalFunc(name string, args []Expression, bindings map[string]any) (any, error) {
	switch strings.ToLower(name) {
	case "type":
		if len(args) != 1 {
			return nil, fmt.Errorf("cypher exec: type() requires exactly 1 argument")
		}
		val, err := evalExpr(&args[0], bindings)
		if err != nil {
			return nil, err
		}
		if e, ok := val.(*Edge); ok {
			return e.Label, nil
		}
		return nil, nil

	case "id":
		if len(args) != 1 {
			return nil, fmt.Errorf("cypher exec: id() requires exactly 1 argument")
		}
		val, err := evalExpr(&args[0], bindings)
		if err != nil {
			return nil, err
		}
		switch v := val.(type) {
		case *Node:
			return int64(v.ID), nil
		case *Edge:
			return int64(v.ID), nil
		}
		return nil, nil

	case "length":
		if len(args) != 1 {
			return nil, fmt.Errorf("cypher exec: length() requires exactly 1 argument")
		}
		val, err := evalExpr(&args[0], bindings)
		if err != nil {
			return nil, err
		}
		switch v := val.(type) {
		case *PathValue:
			return int64(len(v.Edges)), nil
		case []any:
			return int64(len(v)), nil
		case string:
			return int64(utf8.RuneCountInString(v)), nil
		case nil:
			return nil, nil
		default:
			return nil, fmt.Errorf("cypher exec: length() unsupported value of type %T", val)
		}

	default:
		return nil, fmt.Errorf("cypher exec: unknown function %q", name)
	}
}

// ---------------------------------------------------------------------------
// Property access helpers
// ---------------------------------------------------------------------------

// getProperty extracts a property from a Node or Edge.
func getProperty(obj any, prop string) any {
	switch v := obj.(type) {
	case *Node:
		if v.Props != nil {
			return v.Props[prop]
		}
	case *Edge:
		// Built-in edge properties.
		switch prop {
		case "label", "type":
			return v.Label
		default:
			if v.Props != nil {
				return v.Props[prop]
			}
		}
	}
	return nil
}

// matchProps checks whether a node's properties match all constraints. Null
// matches nothing, like in a comparison.
func matchProps(actual Props, constraints map[string]any) bool {
	if constraints == nil {
		return true
	}
	for key, expected := range constraints {
		actual, ok := actual[key]
		if !ok {
			return false
		}
		if isNull(actual) || isNull(expected) || compareValues(actual, expected) != 0 {
			return false
		}
	}
	return true
}

// ---------------------------------------------------------------------------
// Value comparison & coercion
// ---------------------------------------------------------------------------

// toFloat64 attempts to convert a value to float64 for numeric comparisons.
func toFloat64(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case float32:
		return float64(n), true
	case int:
		return float64(n), true
	case int8:
		return float64(n), true
	case int16:
		return float64(n), true
	case int32:
		return float64(n), true
	case int64:
		return float64(n), true
	case uint:
		return float64(n), true
	case uint8:
		return float64(n), true
	case uint16:
		return float64(n), true
	case uint32:
		return float64(n), true
	case uint64:
		return float64(n), true
	}
	return 0, false
}

// compareValues compares two arbitrary values. Returns -1, 0, or 1.
func compareValues(a, b any) int {
	// nil handling
	if a == nil && b == nil {
		return 0
	}
	if a == nil {
		return -1
	}
	if b == nil {
		return 1
	}

	// Numeric comparison.
	af, aOk := toFloat64(a)
	bf, bOk := toFloat64(b)
	if aOk && bOk {
		switch {
		case af < bf:
			return -1
		case af > bf:
			return 1
		default:
			return 0
		}
	}

	// String comparison.
	as, aStr := a.(string)
	bs, bStr := b.(string)
	if aStr && bStr {
		return strings.Compare(as, bs)
	}

	// Bool comparison.
	ab, aBool := a.(bool)
	bb, bBool := b.(bool)
	if aBool && bBool {
		if ab == bb {
			return 0
		}
		if !ab {
			return -1
		}
		return 1
	}

	// Mixed types: align ordering with the ordered/range index type tags
	// (number < string < bool), then fall back to string forms.
	ra, rb := typeRank(a), typeRank(b)
	if ra != rb {
		if ra < rb {
			return -1
		}
		return 1
	}
	return strings.Compare(fmt.Sprint(a), fmt.Sprint(b))
}

func typeRank(v any) int {
	if _, ok := toFloat64(v); ok {
		return 1
	}
	switch v.(type) {
	case string:
		return 2
	case bool:
		return 3
	}
	return 4
}

// toBool coerces a value to bool.
func toBool(v any) bool {
	if v == nil {
		return false
	}
	switch b := v.(type) {
	case bool:
		return b
	case int64:
		return b != 0
	case float64:
		return b != 0
	case string:
		return b != ""
	}
	return true
}

// ---------------------------------------------------------------------------
// Sorting
// ---------------------------------------------------------------------------

func sortRows(rows []map[string]any, orderItems []OrderItem) {
	sort.SliceStable(rows, func(i, j int) bool {
		for _, oi := range orderItems {
			vi := evalRowExpr(&oi.Expr, rows[i])
			vj := evalRowExpr(&oi.Expr, rows[j])
			cmp := orderValues(vi, vj)
			if cmp == 0 {
				continue
			}
			if oi.Desc {
				return cmp > 0
			}
			return cmp < 0
		}
		return false
	})
}

// evalRowExpr evaluates an expression directly against a result row.
// For ORDER BY, the row keys are column names — we try to match by name.
func evalRowExpr(e *Expression, row map[string]any) any {
	name := exprName(*e)
	if v, ok := row[name]; ok {
		return v
	}
	// Fallback: if the expression is a prop access like "n.age", look it up.
	if e.Kind == ExprPropAccess {
		if obj, ok := row[e.Object]; ok {
			return getProperty(obj, e.Property)
		}
	}
	return nil
}
