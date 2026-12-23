package graphdb

import (
	"bytes"
	"container/heap"
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	bolt "go.etcd.io/bbolt"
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
func (db *DB) Cypher(ctx context.Context, query string) (*CypherResult, error) {
	if db.isClosed() {
		return nil, fmt.Errorf("graphdb: database is closed")
	}

	// Panic recovery: any panic inside query execution is caught and
	// returned as an error wrapping ErrQueryPanic, keeping the DB operational.
	return safeExecuteResult(func() (*CypherResult, error) {
		// Apply default query timeout if the caller didn't set a deadline.
		ctx, cancel := db.governor.wrapContext(ctx)
		defer cancel()

		// Try cache first (read and write queries are cached).
		ast, writeAst := db.cache.getAny(query)
		if ast != nil {
			return db.executeCypherRead(ctx, query, ast)
		}
		if writeAst != nil {
			return db.executeCypherWrite(ctx, writeAst)
		}

		// Parse — may be read or write.
		parsed, err := parseCypher(query)
		if err != nil {
			return nil, err
		}

		// CREATE query — cache and execute write path.
		if parsed.write != nil {
			db.cache.putWrite(query, parsed.write)
			return db.executeCypherWrite(ctx, parsed.write)
		}

		// MERGE query — match-or-create path.
		if parsed.merge != nil {
			start := time.Now()
			result, err := db.executeMerge(ctx, parsed.merge)
			elapsed := time.Since(start)
			if db.metrics != nil {
				db.metrics.QueriesTotal.Add(1)
				db.metrics.recordQueryDuration(elapsed)
				if err != nil {
					db.metrics.QueryErrorTotal.Add(1)
				}
			}
			return result, err
		}

		// MATCH ... SET / DELETE — write path that needs writeGuard.
		if len(parsed.read.Set) > 0 || len(parsed.read.Delete) > 0 {
			if err := db.writeGuard(); err != nil {
				return nil, err
			}
			start := time.Now()
			result, err := db.executeCypherMutating(ctx, parsed.read)
			elapsed := time.Since(start)
			if db.metrics != nil {
				db.metrics.QueriesTotal.Add(1)
				db.metrics.recordQueryDuration(elapsed)
				if err != nil {
					db.metrics.QueryErrorTotal.Add(1)
				}
			}
			return result, err
		}

		// MATCH query — cache the AST and execute read path.
		db.cache.put(query, parsed.read)
		return db.executeCypherRead(ctx, query, parsed.read)
	})
}

// executeCypherWrite runs a parsed CREATE query with metrics.
func (db *DB) executeCypherWrite(ctx context.Context, w *CypherWrite) (*CypherResult, error) {
	if w.Explain == ExplainOnly {
		return &CypherResult{Plan: &QueryPlan{
			Root: &PlanNode{Operator: OpProduceResult, Details: "CREATE"},
		}}, nil
	}
	start := time.Now()
	cr, err := db.executeCreate(ctx, w)
	elapsed := time.Since(start)
	if db.metrics != nil {
		db.metrics.QueriesTotal.Add(1)
		db.metrics.recordQueryDuration(elapsed)
		if err != nil {
			db.metrics.QueryErrorTotal.Add(1)
		}
	}
	if err != nil {
		return nil, err
	}
	// Convert CypherCreateResult to CypherResult for unified API.
	return &CypherResult{
		Columns: cr.Columns,
		Rows:    cr.Rows,
	}, nil
}

// executeCypherRead runs a cached/parsed read query with metrics and slow-query logging.
func (db *DB) executeCypherRead(ctx context.Context, query string, ast *CypherQuery) (*CypherResult, error) {
	start := time.Now()
	result, err := db.executeCypher(ctx, ast)
	elapsed := time.Since(start)

	if db.metrics != nil {
		db.metrics.QueriesTotal.Add(1)
		db.metrics.recordQueryDuration(elapsed)
		if err != nil {
			db.metrics.QueryErrorTotal.Add(1)
		}
	}

	if err == nil {
		db.slowQueryCheck(query, elapsed, len(result.Rows))
	}

	return result, err
}

// collectPatternVars records the variable names bound by a pattern.
func collectPatternVars(pat Pattern, seen map[string]bool, out *[]string) {
	add := func(v string) {
		if v != "" && !seen[v] {
			seen[v] = true
			*out = append(*out, v)
		}
	}
	for _, np := range pat.Nodes {
		add(np.Variable)
	}
	for _, rp := range pat.Rels {
		add(rp.Variable)
	}
}

func collectMatchClauseVars(mc MatchClause, seen map[string]bool, out *[]string) {
	add := func(v string) {
		if v != "" && !seen[v] {
			seen[v] = true
			*out = append(*out, v)
		}
	}
	if len(mc.Parts) > 0 {
		for _, part := range mc.Parts {
			add(part.PathVar)
			collectPatternVars(part.Pattern, seen, out)
		}
		return
	}
	collectPatternVars(mc.Pattern, seen, out)
}

// collectQueryVars returns every variable needed to apply SET/DELETE and
// evaluate the final projection of a mutating query.
func collectQueryVars(q *CypherQuery) []string {
	seen := make(map[string]bool)
	var vars []string
	collectMatchClauseVars(q.Match, seen, &vars)
	for _, stage := range q.ExtraMatches {
		collectMatchClauseVars(stage.Match, seen, &vars)
	}
	if q.OptionalMatch != nil {
		collectMatchClauseVars(*q.OptionalMatch, seen, &vars)
	}
	for _, si := range q.Set {
		if si.Variable != "" && !seen[si.Variable] {
			seen[si.Variable] = true
			vars = append(vars, si.Variable)
		}
	}
	for _, v := range q.Delete {
		if v != "" && !seen[v] {
			seen[v] = true
			vars = append(vars, v)
		}
	}
	return vars
}

// executeCypherMutating handles MATCH ... SET / DELETE — queries that read
// first, then mutate. Matching is collected as full variable bindings rather
// than projected RETURN rows, so mutations work even when RETURN does not
// include the mutated variable (e.g. RETURN 1 or RETURN p.name).
func (db *DB) executeCypherMutating(ctx context.Context, q *CypherQuery) (*CypherResult, error) {
	vars := collectQueryVars(q)

	bindingQ := *q
	bindingQ.Set = nil
	bindingQ.Delete = nil
	bindingQ.With = nil
	bindingQ.Unwind = nil
	bindingQ.OrderBy = nil
	bindingQ.Skip = 0
	bindingQ.Limit = 0
	bindingQ.Explain = ExplainNone
	bindingQ.Return = ReturnClause{}
	for _, v := range vars {
		bindingQ.Return.Items = append(bindingQ.Return.Items, ReturnItem{
			Expr: Expression{Kind: ExprVarRef, Variable: v},
		})
	}

	var bindings []map[string]any
	if len(vars) > 0 {
		res, err := db.executeCypher(ctx, &bindingQ)
		if err != nil {
			return nil, err
		}
		bindings = res.Rows
	}

	// Rows may hold node objects shared with the node cache: replace them with
	// private copies so a failed write leaves no trace and RETURN reflects SET.
	copies := map[*Node]*Node{}
	for _, row := range bindings {
		for k, v := range row {
			if n, ok := v.(*Node); ok && n != nil {
				c, seen := copies[n]
				if !seen {
					c = cloneNode(n)
					copies[n] = c
				}
				row[k] = c
			}
		}
	}

	// All mutations of the query go through one writer; in Raft mode they
	// are proposed together at the end (all or nothing).
	cw := db.newCypherWriter(ctx)

	// Apply SET mutations to each matched binding.
	for _, row := range bindings {
		for _, si := range q.Set {
			nodeVal, ok := row[si.Variable]
			if !ok {
				continue
			}
			node, ok := nodeVal.(*Node)
			if !ok || node == nil {
				continue
			}
			val, err := evalExpr(&si.Value, row)
			if err != nil {
				return nil, fmt.Errorf("cypher exec: SET value eval: %w", err)
			}
			if err := cw.updateNode(node.ID, Props{si.Property: val}); err != nil {
				return nil, fmt.Errorf("cypher exec: SET %s.%s failed: %w", si.Variable, si.Property, err)
			}
			node.Props[si.Property] = val
		}
	}

	// Apply DELETE mutations.
	for _, row := range bindings {
		for _, varName := range q.Delete {
			val, ok := row[varName]
			if !ok {
				continue
			}
			switch v := val.(type) {
			case *Node:
				if v == nil {
					continue
				}
				if err := cw.deleteNode(v.ID); err != nil {
					return nil, fmt.Errorf("cypher exec: DELETE node %d failed: %w", v.ID, err)
				}
			case *Edge:
				if v == nil {
					continue
				}
				if err := cw.deleteEdge(v.ID); err != nil {
					return nil, fmt.Errorf("cypher exec: DELETE edge %d failed: %w", v.ID, err)
				}
			}
		}
	}
	if err := cw.commit(); err != nil {
		return nil, err
	}

	// Project the original RETURN/ORDER BY/SKIP/LIMIT over the mutated bindings.
	return db.projectQueryRows(q, bindings)
}

// CypherWithParams parses and executes a parameterized Cypher query.
// Accepts a context.Context for timeout/cancellation.
// Parameters are referenced in the query as $name and resolved from the params map.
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

	return safeExecuteResult(func() (*CypherResult, error) {
		ctx, cancel := db.governor.wrapContext(ctx)
		defer cancel()

		ast := db.cache.get(query)
		if ast == nil {
			parsed, err := parseCypher(query)
			if err != nil {
				return nil, err
			}
			if parsed.write != nil {
				return nil, fmt.Errorf("cypher exec: parameterized CREATE queries are not supported")
			}
			ast = parsed.read
			db.cache.put(query, ast)
		}

		// Deep-copy and resolve parameters so the cached AST is not mutated.
		resolved := cloneCypherQuery(ast)
		if err := resolveParams(resolved, params); err != nil {
			return nil, err
		}

		start := time.Now()
		result, err := db.executeCypher(ctx, resolved)
		elapsed := time.Since(start)

		if db.metrics != nil {
			db.metrics.QueriesTotal.Add(1)
			db.metrics.recordQueryDuration(elapsed)
			if err != nil {
				db.metrics.QueryErrorTotal.Add(1)
			}
		}

		if err == nil {
			db.slowQueryCheck(query, elapsed, len(result.Rows))
		}

		return result, err
	})
}

// resolveParams substitutes $param references in the AST with actual values.
func resolveParams(q *CypherQuery, params map[string]any) error {
	if err := resolveMatchClauseParams(&q.Match, params); err != nil {
		return err
	}
	if q.Where != nil {
		if err := resolveExprParams(q.Where, params); err != nil {
			return err
		}
	}
	for i := range q.ExtraMatches {
		if err := resolveMatchClauseParams(&q.ExtraMatches[i].Match, params); err != nil {
			return err
		}
		if q.ExtraMatches[i].Where != nil {
			if err := resolveExprParams(q.ExtraMatches[i].Where, params); err != nil {
				return err
			}
		}
	}
	if q.OptionalMatch != nil {
		if err := resolveMatchClauseParams(q.OptionalMatch, params); err != nil {
			return err
		}
	}
	if q.OptionalWhere != nil {
		if err := resolveExprParams(q.OptionalWhere, params); err != nil {
			return err
		}
	}
	for i := range q.Set {
		if err := resolveExprParams(&q.Set[i].Value, params); err != nil {
			return err
		}
	}

	// Resolve params in WITH clause.
	if q.With != nil {
		for i := range q.With.Items {
			if err := resolveExprParams(&q.With.Items[i].Expr, params); err != nil {
				return err
			}
		}
		if q.With.Where != nil {
			if err := resolveExprParams(q.With.Where, params); err != nil {
				return err
			}
		}
		for i := range q.With.OrderBy {
			if err := resolveExprParams(&q.With.OrderBy[i].Expr, params); err != nil {
				return err
			}
		}
	}

	// Resolve params in additional WITH stages.
	for _, w := range q.ExtraWiths {
		if err := resolveWithParams(w, params); err != nil {
			return err
		}
	}
	if q.UnionNext != nil {
		if err := resolveParams(q.UnionNext, params); err != nil {
			return err
		}
	}

	// Resolve params in UNWIND.
	if q.Unwind != nil {
		if err := resolveExprParams(&q.Unwind.Expr, params); err != nil {
			return err
		}
	}

	// Resolve params in RETURN expressions and ORDER BY.
	for i := range q.Return.Items {
		if err := resolveExprParams(&q.Return.Items[i].Expr, params); err != nil {
			return err
		}
	}
	for i := range q.OrderBy {
		if err := resolveExprParams(&q.OrderBy[i].Expr, params); err != nil {
			return err
		}
	}

	return nil
}

func resolveWithParams(w *WithClause, params map[string]any) error {
	if w == nil {
		return nil
	}
	for i := range w.Items {
		if err := resolveExprParams(&w.Items[i].Expr, params); err != nil {
			return err
		}
	}
	if w.Where != nil {
		if err := resolveExprParams(w.Where, params); err != nil {
			return err
		}
	}
	for i := range w.OrderBy {
		if err := resolveExprParams(&w.OrderBy[i].Expr, params); err != nil {
			return err
		}
	}
	return nil
}

func resolveMatchClauseParams(mc *MatchClause, params map[string]any) error {
	if len(mc.Parts) > 0 {
		for i := range mc.Parts {
			if err := resolvePatternParams(&mc.Parts[i].Pattern, params); err != nil {
				return err
			}
		}
		return nil
	}
	return resolvePatternParams(&mc.Pattern, params)
}

func resolvePatternParams(pat *Pattern, params map[string]any) error {
	for i := range pat.Nodes {
		for k, v := range pat.Nodes[i].Props {
			if ref, ok := v.(paramRef); ok {
				val, exists := params[string(ref)]
				if !exists {
					return fmt.Errorf("graphdb: missing parameter $%s", string(ref))
				}
				pat.Nodes[i].Props[k] = val
			}
		}
	}
	for i := range pat.Rels {
		for k, v := range pat.Rels[i].Props {
			if ref, ok := v.(paramRef); ok {
				val, exists := params[string(ref)]
				if !exists {
					return fmt.Errorf("graphdb: missing parameter $%s", string(ref))
				}
				pat.Rels[i].Props[k] = val
			}
		}
	}
	return nil
}

// resolveExprParams recursively resolves $param references in an expression tree.
func resolveExprParams(expr *Expression, params map[string]any) error {
	if expr == nil {
		return nil
	}

	switch expr.Kind {
	case ExprParam:
		val, exists := params[expr.ParamName]
		if !exists {
			return fmt.Errorf("graphdb: missing parameter $%s", expr.ParamName)
		}
		// Replace the param expression with a literal.
		expr.Kind = ExprLiteral
		expr.LitValue = val
		expr.ParamName = ""

	case ExprComparison:
		if err := resolveExprParams(expr.Left, params); err != nil {
			return err
		}
		if err := resolveExprParams(expr.Right, params); err != nil {
			return err
		}

	case ExprAnd, ExprOr, ExprList:
		for i := range expr.Operands {
			if err := resolveExprParams(&expr.Operands[i], params); err != nil {
				return err
			}
		}

	case ExprNot:
		if err := resolveExprParams(expr.Inner, params); err != nil {
			return err
		}

	case ExprFuncCall:
		for i := range expr.Args {
			if err := resolveExprParams(&expr.Args[i], params); err != nil {
				return err
			}
		}

	case ExprCase:
		if err := resolveExprParams(expr.CaseOperand, params); err != nil {
			return err
		}
		for i := range expr.CaseWhens {
			if err := resolveExprParams(&expr.CaseWhens[i].When, params); err != nil {
				return err
			}
			if err := resolveExprParams(&expr.CaseWhens[i].Then, params); err != nil {
				return err
			}
		}
		if err := resolveExprParams(expr.CaseElse, params); err != nil {
			return err
		}
	}

	return nil
}

// executeCypher runs a parsed AST against the database.
// Handles EXPLAIN (plan only) and PROFILE (plan + execution with stats).
func (db *DB) executeCypher(ctx context.Context, q *CypherQuery) (*CypherResult, error) {
	// EXPLAIN: return the plan without executing.
	if q.Explain == ExplainOnly {
		plan := buildPlan(q, db)
		return &CypherResult{
			Plan: &QueryPlan{Root: plan, Profile: false},
		}, nil
	}

	// PROFILE: build plan, execute with timing, attach stats.
	if q.Explain == ExplainProfile {
		plan := buildPlan(q, db)
		start := time.Now()

		// Execute normally (strip explain mode so we don't recurse).
		normalQ := *q
		normalQ.Explain = ExplainNone
		result, err := db.executeCypherNormal(ctx, &normalQ)
		if err != nil {
			return nil, err
		}

		elapsed := time.Since(start)
		annotateProfileStats(plan, len(result.Rows), elapsed)

		result.Plan = &QueryPlan{Root: plan, Profile: true, Result: result}
		return result, nil
	}

	return db.executeCypherNormal(ctx, q)
}

// executeCypherNormal is the actual execution engine (no EXPLAIN/PROFILE handling).
func (db *DB) executeCypherNormal(ctx context.Context, q *CypherQuery) (*CypherResult, error) {
	// UNION / UNION ALL combines the rows of two or more query branches.
	if q.UnionNext != nil {
		return db.executeCypherUnion(ctx, q)
	}

	// Standalone UNWIND row source: UNWIND [...] AS x RETURN ...
	if q.Unwind != nil && q.With == nil && len(q.Match.Pattern.Nodes) == 0 {
		return db.projectQueryRows(q, []map[string]any{{}})
	}

	// If there is an OPTIONAL MATCH, handle it with the left-outer-join path.
	if q.OptionalMatch != nil {
		return db.execWithOptionalMatch(ctx, q)
	}

	// Multi-part and/or multi-stage MATCH: comma-separated patterns,
	// shortestPath assignments and multiple MATCH clauses sharing variables.
	if len(q.Match.Parts) > 0 || len(q.ExtraMatches) > 0 {
		return db.execMultiStageMatch(ctx, q)
	}

	pat := q.Match.Pattern

	if res, handled, err := db.tryExecGroupedSingleHopLimit(ctx, q); handled {
		return res, err
	}

	// Determine the execution strategy based on pattern shape.
	switch {
	case len(pat.Nodes) == 1 && len(pat.Rels) == 0:
		// Simple node match: MATCH (n) or MATCH (n {prop: val})
		return db.execNodeMatch(ctx, q)

	case len(pat.Nodes) == 2 && len(pat.Rels) == 1:
		// Single-hop pattern: MATCH (a)-[r:LABEL]->(b)
		rel := pat.Rels[0]
		if rel.VarLength {
			return db.execVarLengthMatch(ctx, q)
		}
		return db.execSingleHopMatch(ctx, q)

	case len(pat.Nodes) >= 2 && len(pat.Rels) == len(pat.Nodes)-1:
		// Fixed multi-hop chain: MATCH (a)-[:R]->(b)-[:R]->(c)
		return db.execChainMatch(ctx, q)

	default:
		return nil, fmt.Errorf("cypher exec: unsupported pattern with %d nodes and %d relationships",
			len(pat.Nodes), len(pat.Rels))
	}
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
		return db.execNodeMatchByOrderedIndex(ctx, q, nodePat, varName, prop, desc)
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
			whereQ.With = nil
			whereQ.ExtraWiths = nil
			whereQ.Unwind = nil
			whereQ.OptionalWhere = nil
			whereQ.Set = nil
			filterPropsSet = projectedPropsFor(analyzeVarUsage(&whereQ, varName), nodePat.Props)
			returnQ := *q
			returnQ.Where = nil
			returnQ.OptionalWhere = nil
			returnQ.With = nil
			returnQ.ExtraWiths = nil
			returnQ.Unwind = nil
			returnQ.OrderBy = nil
			returnQ.Set = nil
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
	if q.With != nil || q.Unwind != nil || q.Return.Distinct ||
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

// execNodeMatchWithIndex uses a secondary index to resolve inline property filters.
// Example: MATCH (n {name: "Alice"}) — if "name" is indexed, avoids full scan.
func (db *DB) execNodeMatchWithIndex(q *CypherQuery, indexKey string, indexVal any, nodePat NodePattern, varName string) (*CypherResult, error) {
	candidates, err := db.FindByProperty(indexKey, indexVal)
	if err != nil {
		return nil, err
	}

	// Apply remaining inline property filters and WHERE clause.
	var nodes []*Node
	for _, n := range candidates {
		if !matchProps(n.Props, nodePat.Props) {
			continue
		}
		if q.Where != nil {
			bindings := map[string]any{varName: n}
			ok, err := evalBool(q.Where, bindings)
			if err != nil {
				return nil, err
			}
			if !ok {
				continue
			}
		}
		nodes = append(nodes, n)
	}

	return db.projectResults(q, nodes, nil, varName, "")
}

// execNodeMatchWhereIndexed uses a secondary index to resolve a simple WHERE equality.
// Example: MATCH (n) WHERE n.city = "Istanbul" — if "city" is indexed, avoids full scan.
func (db *DB) execNodeMatchWhereIndexed(q *CypherQuery, prop string, val any, nodePat NodePattern, varName string) (*CypherResult, error) {
	candidates, err := db.FindByProperty(prop, val)
	if err != nil {
		return nil, err
	}

	// The indexed equality is already satisfied; apply remaining WHERE conditions.
	var nodes []*Node
	for _, n := range candidates {
		if !matchProps(n.Props, nodePat.Props) {
			continue
		}
		if q.Where != nil {
			bindings := map[string]any{varName: n}
			ok, err := evalBool(q.Where, bindings)
			if err != nil {
				return nil, err
			}
			if !ok {
				continue
			}
		}
		nodes = append(nodes, n)
	}

	return db.projectResults(q, nodes, nil, varName, "")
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

func (db *DB) execSingleHopMatch(ctx context.Context, q *CypherQuery) (*CypherResult, error) {
	pat := q.Match.Pattern
	aPat := pat.Nodes[0]
	rel := pat.Rels[0]
	bPat := pat.Nodes[1]

	aVar := aPat.Variable
	if aVar == "" {
		aVar = "_a"
	}
	bVar := bPat.Variable
	if bVar == "" {
		bVar = "_b"
	}
	rVar := rel.Variable // may be ""

	// ------------------------------------------------------------------
	// Optimization: Edge-type direct scan.
	// When the start node has no inline property filter, scanning the
	// idx_edge_type index directly is faster than loading ALL nodes and
	// then checking each node's adjacency list.  Everything runs inside
	// a single View transaction per shard (great for locality).
	// ------------------------------------------------------------------
	if len(aPat.Props) == 0 && rel.Label != "" && rel.Dir == Outgoing {
		return db.execSingleHopByEdgeType(ctx, q, aPat, rel, bPat, aVar, rVar, bVar)
	}

	// LIMIT push-down: stop early when there is no ORDER BY.
	earlyLimit := 0
	if q.Limit > 0 && len(q.OrderBy) == 0 && !q.hasRowPipeline() {
		earlyLimit = q.Limit + q.Skip
	}

	// Step 1: Find all candidate "a" nodes.
	aCandidates, err := db.findCandidatesMode(aPat, !varNeedsWholeNode(q, aVar))
	if err != nil {
		return nil, err
	}

	// Step 2: For each "a", traverse edges and find matching "b" nodes.
	var rows []resultRow
	projector, streamPattern := db.newPatternStreamProjector(q, aVar, rVar, bVar)
	bUsage := analyzeVarUsage(q, bVar)
	needBProps := len(bPat.Props) > 0 || bUsage.needsProps
	needBLabels := len(bPat.Labels) > 0 || bUsage.needsLabels
	var bProjectProps map[string]bool
	if needBProps {
		bProjectProps = projectedPropsFor(bUsage, bPat.Props)
	}
	rUsage := analyzeVarUsage(q, rVar)
	needEdgeProps := len(rel.Props) > 0 || (rVar != "" && rUsage.needsProps)

	// The no-edge-variable adjacency fast path can stream scalar RETURN
	// values directly and reuse one decoded target Node/Props pair per edge.
	// With an edge variable whose properties are not observed (e.g. type(r)),
	// the same streaming applies while reusing one Edge header per row.
	directAdj := len(db.shards) == 1 && len(rel.Props) == 0 && (rVar == "" || !needEdgeProps)
	streamScalar := directAdj && !streamPattern && !q.hasRowPipeline() && len(q.OrderBy) == 0 &&
		!varNeedsWholeNode(q, aVar) && !varNeedsWholeNode(q, bVar) && !varNeedsWholeNode(q, rVar)
	var streamCols []string
	var streamRows []map[string]any
	if streamScalar {
		streamCols = make([]string, len(q.Return.Items))
		for i := range q.Return.Items {
			streamCols[i] = returnItemName(q.Return.Items[i])
		}
		streamRows = make([]map[string]any, 0, 16)
	}
	streamBindings := make(map[string]any, 3)
	projectStreamRow := func(a, bNode *Node, edge *Edge) (map[string]any, error) {
		streamBindings[aVar] = a
		streamBindings[bVar] = bNode
		if rVar != "" {
			if edge != nil {
				streamBindings[rVar] = edge
			} else {
				delete(streamBindings, rVar)
			}
		}
		row := make(map[string]any, len(streamCols))
		for i := range q.Return.Items {
			val, err := evalExpr(&q.Return.Items[i].Expr, streamBindings)
			if err != nil {
				return nil, err
			}
			row[streamCols[i]] = val
		}
		return row, nil
	}

	processEdges := func(a *Node, edges []*Edge, getNode func(NodeID) (*Node, error)) error {
		for _, e := range edges {
			// Filter by edge label if specified.
			if rel.Label != "" && !strings.EqualFold(e.Label, rel.Label) {
				continue
			}
			if len(rel.Props) > 0 && !matchProps(e.Props, rel.Props) {
				continue
			}

			// Determine the target node.
			targetID := e.To
			if rel.Dir == Incoming {
				targetID = e.From
			}

			bNode, err := getNode(targetID)
			if err != nil {
				continue
			}

			// Apply "b" inline property filter.
			if needBProps && !matchProps(bNode.Props, bPat.Props) {
				continue
			}

			// Apply WHERE clause.
			if q.Where != nil {
				bindings := map[string]any{
					aVar: a,
					bVar: bNode,
				}
				if rVar != "" {
					bindings[rVar] = e
				}
				ok, err := evalBool(q.Where, bindings)
				if err != nil {
					return err
				}
				if !ok {
					continue
				}
			}

			if streamPattern {
				if err := projector.add(resultRow{a: a, r: e, b: bNode}); err != nil {
					return err
				}
				if err := db.governor.checkRowCount(projector.count); err != nil {
					return ErrResultTooLarge
				}
				continue
			}
			rows = append(rows, resultRow{a: a, r: e, b: bNode})

			// LIMIT push-down: stop scanning edges when we have enough rows.
			if earlyLimit > 0 && len(rows) >= earlyLimit {
				return errLimitReached
			}

			// Governor: prevent unbounded result accumulation.
			if err := db.governor.checkRowCount(len(rows)); err != nil {
				return ErrResultTooLarge
			}
		}
		return nil
	}

	if len(db.shards) == 1 {
		s := db.shards[0]
		if rVar == "" && len(rel.Props) == 0 {
			// Fast path: iterate adjacency values directly. With no edge
			// variable or relationship properties, edge data does not need to
			// be read or an Edge slice built per source node.
			err := s.view(func(tx *bolt.Tx) error {
				reader := newTxReader(tx)
				var cbErr error
				limitHit := false
				var reuseNode Node
				var reuseProps Props
				for _, a := range aCandidates {
					if err := ctx.Err(); err != nil {
						return errContextDone
					}
					n := len(rows)
					if streamScalar {
						n = len(streamRows)
					}
					if earlyLimit > 0 && n >= earlyLimit {
						return errLimitReached
					}
					reader.forEachAdj(a.ID, rel.Dir, func(_ EdgeID, from, to NodeID, label []byte) bool {
						if rel.Label != "" && !labelBytesEqualFold(label, rel.Label) {
							return true
						}
						targetID := to
						if rel.Dir == Incoming {
							targetID = from
						}
						var bNode *Node
						var err error
						if streamScalar {
							bNode, reuseProps, err = reader.nodeInto(targetID, needBProps, needBLabels, bProjectProps, &reuseNode, reuseProps)
						} else {
							bNode, err = reader.node(targetID, needBProps, needBLabels, bProjectProps)
						}
						if err != nil {
							return true
						}
						if needBProps && !matchProps(bNode.Props, bPat.Props) {
							return true
						}
						if q.Where != nil {
							streamBindings[aVar] = a
							streamBindings[bVar] = bNode
							ok, err := evalBool(q.Where, streamBindings)
							if err != nil {
								cbErr = err
								return false
							}
							if !ok {
								return true
							}
						}
						if streamScalar {
							row, err := projectStreamRow(a, bNode, nil)
							if err != nil {
								cbErr = err
								return false
							}
							streamRows = append(streamRows, row)
							if earlyLimit > 0 && len(streamRows) >= earlyLimit {
								limitHit = true
								return false
							}
							if err := db.governor.checkRowCount(len(streamRows)); err != nil {
								cbErr = ErrResultTooLarge
								return false
							}
							return true
						}
						if streamPattern {
							if err := projector.add(resultRow{a: a, b: bNode}); err != nil {
								cbErr = err
								return false
							}
							if err := db.governor.checkRowCount(projector.count); err != nil {
								cbErr = ErrResultTooLarge
								return false
							}
							return true
						}
						rows = append(rows, resultRow{a: a, b: bNode})
						if earlyLimit > 0 && len(rows) >= earlyLimit {
							limitHit = true
							return false
						}
						if err := db.governor.checkRowCount(len(rows)); err != nil {
							cbErr = ErrResultTooLarge
							return false
						}
						return true
					})
					if cbErr != nil {
						return cbErr
					}
					if limitHit {
						return errLimitReached
					}
				}
				return nil
			})
			if errors.Is(err, errContextDone) {
				return nil, ctx.Err()
			}
			if err != nil && !errors.Is(err, errLimitReached) {
				return nil, err
			}
		} else if streamScalar {
			// Edge variable is present but only scalar/type projections are
			// observed. Iterate adjacency directly and reuse one Edge header
			// plus one target Node/Props pair instead of materializing edges.
			err := s.view(func(tx *bolt.Tx) error {
				reader := newTxReader(tx)
				var cbErr error
				limitHit := false
				var reuseNode Node
				var reuseProps Props
				var reuseEdge Edge
				for _, a := range aCandidates {
					if err := ctx.Err(); err != nil {
						return errContextDone
					}
					if earlyLimit > 0 && len(streamRows) >= earlyLimit {
						return errLimitReached
					}
					reader.forEachAdj(a.ID, rel.Dir, func(edgeID EdgeID, from, to NodeID, label []byte) bool {
						if rel.Label != "" && !labelBytesEqualFold(label, rel.Label) {
							return true
						}
						reuseEdge = Edge{ID: edgeID, From: from, To: to, Label: string(label)}
						targetID := to
						if rel.Dir == Incoming {
							targetID = from
						}
						bNode, nextReuseProps, err := reader.nodeInto(targetID, needBProps, needBLabels, bProjectProps, &reuseNode, reuseProps)
						reuseProps = nextReuseProps
						if err != nil {
							return true
						}
						if needBProps && !matchProps(bNode.Props, bPat.Props) {
							return true
						}
						if q.Where != nil {
							streamBindings[aVar] = a
							streamBindings[bVar] = bNode
							streamBindings[rVar] = &reuseEdge
							ok, err := evalBool(q.Where, streamBindings)
							if err != nil {
								cbErr = err
								return false
							}
							if !ok {
								return true
							}
						}
						row, err := projectStreamRow(a, bNode, &reuseEdge)
						if err != nil {
							cbErr = err
							return false
						}
						streamRows = append(streamRows, row)
						if earlyLimit > 0 && len(streamRows) >= earlyLimit {
							limitHit = true
							return false
						}
						if err := db.governor.checkRowCount(len(streamRows)); err != nil {
							cbErr = ErrResultTooLarge
							return false
						}
						return true
					})
					if cbErr != nil {
						return cbErr
					}
					if limitHit {
						return errLimitReached
					}
				}
				return nil
			})
			if errors.Is(err, errContextDone) {
				return nil, ctx.Err()
			}
			if err != nil && !errors.Is(err, errLimitReached) {
				return nil, err
			}
		} else {
			err := s.view(func(tx *bolt.Tx) error {
				reader := newTxReader(tx)
				for _, a := range aCandidates {
					if err := ctx.Err(); err != nil {
						return errContextDone
					}
					if earlyLimit > 0 && len(rows) >= earlyLimit {
						return errLimitReached
					}
					var edges []*Edge
					if needEdgeProps {
						edges = reader.edgesForNode(a.ID, rel.Dir)
					} else {
						edges = reader.lightEdges(a.ID, rel.Dir)
					}
					if err := processEdges(a, edges, func(id NodeID) (*Node, error) {
						return reader.node(id, needBProps, needBLabels, bProjectProps)
					}); err != nil {
						return err
					}
				}
				return nil
			})
			if errors.Is(err, errContextDone) {
				return nil, ctx.Err()
			}
			if err != nil && !errors.Is(err, errLimitReached) {
				return nil, err
			}
		}
	} else {
		for _, a := range aCandidates {
			if err := ctx.Err(); err != nil {
				return nil, err
			}

			// Early exit across candidates: already have enough rows.
			if earlyLimit > 0 && len(rows) >= earlyLimit {
				break
			}

			edges, err := db.getEdgesForNode(a.ID, rel.Dir)
			if err != nil {
				return nil, err
			}
			err = processEdges(a, edges, db.getNode)
			if errors.Is(err, errLimitReached) {
				break
			}
			if err != nil {
				return nil, err
			}
		}
	}

	// Step 3: Project RETURN items.
	if streamScalar {
		if q.Skip > 0 {
			if q.Skip >= len(streamRows) {
				streamRows = nil
			} else {
				streamRows = streamRows[q.Skip:]
			}
		}
		if q.Limit > 0 && len(streamRows) > q.Limit {
			streamRows = streamRows[:q.Limit]
		}
		return &CypherResult{Columns: streamCols, Rows: streamRows}, nil
	}
	if streamPattern {
		return projector.finish()
	}
	return db.projectPatternResults(q, rows, aVar, rVar, bVar)
}

// execSingleHopByEdgeType uses the idx_edge_type index to directly scan all
// edges of a given type, avoiding the need to load all nodes first.
// Runs in a single View transaction per shard for maximum efficiency.
//
// Applies to: MATCH (a)-[:LABEL]->(b) with no inline filter on "a".
func (db *DB) execSingleHopByEdgeType(ctx context.Context, q *CypherQuery, aPat NodePattern, rel RelPattern, bPat NodePattern, aVar, rVar, bVar string) (*CypherResult, error) {
	prefix := encodeIndexPrefix(rel.Label)
	var rows []resultRow
	projector, streamPattern := db.newPatternStreamProjector(q, aVar, rVar, bVar)
	aUsage := analyzeVarUsage(q, aVar)
	bUsage := analyzeVarUsage(q, bVar)
	rUsage := analyzeVarUsage(q, rVar)
	needAProps := len(aPat.Props) > 0 || aUsage.needsProps
	needALabels := len(aPat.Labels) > 0 || aUsage.needsLabels
	needBProps := len(bPat.Props) > 0 || bUsage.needsProps
	needBLabels := len(bPat.Labels) > 0 || bUsage.needsLabels
	needEdgeProps := len(rel.Props) > 0 || (rVar != "" && rUsage.needsProps)
	var aProjectProps, bProjectProps map[string]bool
	if needAProps {
		aProjectProps = projectedPropsFor(aUsage, aPat.Props)
	}
	if needBProps {
		bProjectProps = projectedPropsFor(bUsage, bPat.Props)
	}

	// LIMIT push-down: when there is no ORDER BY, we can stop scanning
	// as soon as we have collected enough rows — avoids reading millions
	// of edges only to discard all but LIMIT.
	earlyLimit := 0
	if q.Limit > 0 && len(q.OrderBy) == 0 && !q.hasRowPipeline() {
		earlyLimit = q.Limit + q.Skip
	}

	for _, s := range db.shards {
		// Early exit across shards: already have enough rows.
		if earlyLimit > 0 && len(rows) >= earlyLimit {
			break
		}

		err := s.view(func(tx *bolt.Tx) error {
			idxBucket := tx.Bucket(bucketIdxEdgeTyp)
			edgeBucket := tx.Bucket(bucketEdges)
			nodeBucket := tx.Bucket(bucketNodes)
			type sourceEntry struct {
				node    *Node
				matched bool
			}
			sourceCache := make(map[NodeID]sourceEntry, 64)
			var reusableEdge Edge
			var lightBNode Node
			var edgeKey, nodeKey [8]byte
			var iterations uint64

			c := idxBucket.Cursor()
			for k, _ := c.Seek(prefix); k != nil && bytes.HasPrefix(k, prefix); k, _ = c.Next() {
				if ctx != nil && iterations&0x3ff == 0 {
					if err := ctx.Err(); err != nil {
						return errContextDone
					}
				}
				iterations++
				edgeIDBytes := k[len(prefix):]
				if len(edgeIDBytes) < 8 {
					continue
				}
				edgeID := decodeEdgeID(edgeIDBytes)

				// Read edge data.
				edgeData := edgeBucket.Get(putEdgeID(edgeKey[:], edgeID))
				if edgeData == nil {
					continue
				}
				var edge *Edge
				var err error
				if needEdgeProps {
					edge, err = decodeEdge(edgeData)
					if err != nil {
						continue
					}
					if len(rel.Props) > 0 && !matchProps(edge.Props, rel.Props) {
						continue
					}
				} else if rVar == "" {
					if err := decodeEdgeHeaderInto(edgeData, &reusableEdge); err != nil {
						continue
					}
					edge = &reusableEdge
				} else {
					edge, err = decodeEdgeHeader(edgeData)
					if err != nil {
						continue
					}
				}

				// Read "a" node (source) — within the same shard tx. Source
				// nodes repeat across their outgoing edges; cache decoded values
				// within this scan (including non-matching sources).
				src, cached := sourceCache[edge.From]
				if !cached {
					aData := nodeBucket.Get(putNodeID(nodeKey[:], edge.From))
					if aData == nil {
						continue // source node deleted; skip
					}
					var aProps Props
					if needAProps {
						if aProjectProps != nil {
							aProps, err = decodePropsSelective(aData, aProjectProps)
						} else {
							aProps, err = decodeProps(aData)
						}
						if err != nil {
							continue
						}
					}
					var aLabels []string
					if needALabels {
						aLabels = loadLabels(tx, edge.From)
					}
					aNode := &Node{ID: edge.From, Labels: aLabels, Props: aProps}
					src = sourceEntry{node: aNode, matched: matchLabels(aLabels, aPat.Labels)}
					if len(sourceCache) < 131072 {
						sourceCache[edge.From] = src
					}
				}
				if !src.matched {
					continue
				}
				aNode := src.node

				// Read "b" node (target).
				// For single-shard mode, target is in the same tx.
				// For multi-shard, the target may be in another shard.
				var bNode *Node
				bData := nodeBucket.Get(putNodeID(nodeKey[:], edge.To))
				if bData != nil {
					if !needBProps && !needBLabels && streamPattern {
						lightBNode.ID = edge.To
						bNode = &lightBNode
					} else {
						var bProps Props
						ok := true
						if needBProps {
							if bProjectProps != nil {
								bProps, err = decodePropsSelective(bData, bProjectProps)
							} else {
								bProps, err = decodeProps(bData)
							}
							if err != nil {
								ok = false
							}
						}
						if ok {
							var bLabels []string
							if needBLabels {
								bLabels = loadLabels(tx, edge.To)
							}
							bNode = &Node{ID: edge.To, Labels: bLabels, Props: bProps}
						}
					}
				}

				if bNode == nil {
					// Target node is on a different shard — fetch externally.
					bNode, err = db.getNode(edge.To)
					if err != nil {
						continue
					}
				}

				// Apply "b" label filter.
				if len(bPat.Labels) > 0 && !matchLabels(bNode.Labels, bPat.Labels) {
					continue
				}

				// Apply "b" inline property filter.
				if needBProps && !matchProps(bNode.Props, bPat.Props) {
					continue
				}

				// Apply WHERE clause.
				if q.Where != nil {
					bindings := map[string]any{
						aVar: aNode,
						bVar: bNode,
					}
					if rVar != "" {
						bindings[rVar] = edge
					}
					ok, err := evalBool(q.Where, bindings)
					if err != nil {
						return err
					}
					if !ok {
						continue
					}
				}

				if streamPattern {
					if err := projector.add(resultRow{a: aNode, r: edge, b: bNode}); err != nil {
						return err
					}
					if db.governor.checkRowCount(projector.count) != nil {
						return errRowLimitReached
					}
					continue
				}
				rows = append(rows, resultRow{a: aNode, r: edge, b: bNode})

				// LIMIT push-down: stop scanning when we have enough rows.
				if earlyLimit > 0 && len(rows) >= earlyLimit {
					return errLimitReached
				}

				// Governor: prevent unbounded result accumulation in edge scans.
				if db.governor.checkRowCount(len(rows)) != nil {
					return errRowLimitReached
				}
			}
			return nil
		})
		if errors.Is(err, errLimitReached) {
			break // LIMIT satisfied — stop scanning further shards.
		}
		if errors.Is(err, errContextDone) {
			return nil, ctx.Err()
		}
		if errors.Is(err, errRowLimitReached) {
			return nil, ErrResultTooLarge
		}
		if err != nil {
			return nil, err
		}
	}

	if streamPattern {
		return projector.finish()
	}
	return db.projectPatternResults(q, rows, aVar, rVar, bVar)
}

// ---------------------------------------------------------------------------
// Strategy 3: Variable-length path — MATCH (a)-[:LABEL*min..max]->(b)
// ---------------------------------------------------------------------------

func (db *DB) execVarLengthMatch(ctx context.Context, q *CypherQuery) (*CypherResult, error) {
	pat := q.Match.Pattern
	aPat := pat.Nodes[0]
	rel := pat.Rels[0]
	bPat := pat.Nodes[1]

	aVar := aPat.Variable
	if aVar == "" {
		aVar = "_a"
	}
	bVar := bPat.Variable
	if bVar == "" {
		bVar = "_b"
	}

	// LIMIT push-down: stop early when there is no ORDER BY.
	earlyLimit := 0
	if q.Limit > 0 && len(q.OrderBy) == 0 && !q.hasRowPipeline() {
		earlyLimit = q.Limit + q.Skip
	}

	// Find starting nodes.
	aCandidates, err := db.findCandidatesMode(aPat, !varNeedsWholeNode(q, aVar))
	if err != nil {
		return nil, err
	}

	maxDepth := rel.MaxHops
	if maxDepth < 0 {
		maxDepth = 50 // safety cap
	}
	minDepth := rel.MinHops

	var rows []resultRow
	bUsage := analyzeVarUsage(q, bVar)
	needBProps := len(bPat.Props) > 0 || bUsage.needsProps
	needBLabels := len(bPat.Labels) > 0 || bUsage.needsLabels
	var bProjectProps map[string]bool
	if needBProps {
		bProjectProps = projectedPropsFor(bUsage, bPat.Props)
	}

	// Scalar projection can be streamed straight from the BFS visitor: only
	// scalar values are stored in result rows, so the traversal can reuse one
	// Node/Props pair instead of allocating a node per reachable vertex.
	streamRows := !q.hasRowPipeline() && len(q.OrderBy) == 0 &&
		!varNeedsWholeNode(q, aVar) && !varNeedsWholeNode(q, bVar)
	var streamCols []string
	var streamResultRows []map[string]any
	if streamRows {
		streamCols = make([]string, len(q.Return.Items))
		for i := range q.Return.Items {
			streamCols[i] = returnItemName(q.Return.Items[i])
		}
		streamResultRows = make([]map[string]any, 0, 16)
	}
	streamBindings := make(map[string]any, 2)
	var streamErr error
	projectStreamRow := func(a, bNode *Node) (map[string]any, error) {
		streamBindings[aVar] = a
		streamBindings[bVar] = bNode
		row := make(map[string]any, len(streamCols))
		for i := range q.Return.Items {
			val, err := evalExpr(&q.Return.Items[i].Expr, streamBindings)
			if err != nil {
				return nil, err
			}
			row[streamCols[i]] = val
		}
		return row, nil
	}

	for _, a := range aCandidates {
		// Early exit across candidates: already have enough rows.
		if earlyLimit > 0 {
			n := len(rows)
			if streamRows {
				n = len(streamResultRows)
			}
			if n >= earlyLimit {
				break
			}
		}

		if err := ctx.Err(); err != nil {
			return nil, err
		}

		// Use BFS to find all reachable nodes within hop range.
		err := db.bfsNoPaths(a.ID, maxDepth, minDepth, rel.Dir, rel.Label, rel.Props, needBProps, needBLabels, bProjectProps, streamRows, func(bNode *Node, depth int) bool {
			if depth < minDepth {
				return true // continue, not deep enough yet
			}

			// Apply "b" label filter.
			if len(bPat.Labels) > 0 && !matchLabels(bNode.Labels, bPat.Labels) {
				return true
			}

			// Apply "b" inline property filter.
			if !matchProps(bNode.Props, bPat.Props) {
				return true
			}

			// Apply WHERE clause.
			if q.Where != nil {
				streamBindings[aVar] = a
				streamBindings[bVar] = bNode
				ok, err := evalBool(q.Where, streamBindings)
				if err != nil {
					streamErr = err
					return false
				}
				if !ok {
					return true
				}
			}

			if streamRows {
				row, err := projectStreamRow(a, bNode)
				if err != nil {
					streamErr = err
					return false
				}
				streamResultRows = append(streamResultRows, row)
				if earlyLimit > 0 && len(streamResultRows) >= earlyLimit {
					return false // stop BFS
				}
				if db.governor.checkRowCount(len(streamResultRows)) != nil {
					return false // stop BFS
				}
				return true
			}

			rows = append(rows, resultRow{a: a, b: bNode})

			// LIMIT push-down: stop BFS traversal when we have enough rows.
			if earlyLimit > 0 && len(rows) >= earlyLimit {
				return false // stop BFS
			}

			// Governor: stop BFS traversal if row limit exceeded.
			if db.governor.checkRowCount(len(rows)) != nil {
				return false // stop BFS
			}
			return true
		})
		if streamErr != nil {
			return nil, streamErr
		}
		if err != nil {
			return nil, err
		}
		// Check after each starting node's BFS completes.
		n := len(rows)
		if streamRows {
			n = len(streamResultRows)
		}
		if db.governor.checkRowCount(n) != nil {
			return nil, ErrResultTooLarge
		}
	}

	if streamRows {
		if q.Skip > 0 {
			if q.Skip >= len(streamResultRows) {
				streamResultRows = nil
			} else {
				streamResultRows = streamResultRows[q.Skip:]
			}
		}
		if q.Limit > 0 && len(streamResultRows) > q.Limit {
			streamResultRows = streamResultRows[:q.Limit]
		}
		return &CypherResult{Columns: streamCols, Rows: streamResultRows}, nil
	}
	return db.projectPatternResults(q, rows, aVar, "", bVar)
}

// ---------------------------------------------------------------------------
// Candidate finding — index-aware
// ---------------------------------------------------------------------------

// findCandidates finds all nodes matching a NodePattern's labels and inline properties.
// Indexed equalities are resolved before any label scan, so an anchored
// traversal never materializes the whole label.
func (db *DB) findCandidates(np NodePattern) ([]*Node, error) {
	return db.findCandidatesMode(np, false)
}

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

// projectPatternResults handles RETURN for pattern matches (a)-[r]->(b).
type resultRow struct {
	a *Node
	r *Edge // may be nil (var-length paths)
	b *Node
}

func (db *DB) projectPatternResults(q *CypherQuery, rows []resultRow, aVar, rVar, bVar string) (*CypherResult, error) {
	if q.hasRowPipeline() {
		if projector, ok := db.newPatternStreamProjector(q, aVar, rVar, bVar); ok {
			for _, rr := range rows {
				if err := projector.add(rr); err != nil {
					return nil, err
				}
			}
			return projector.finish()
		}

		bindings := make([]map[string]any, len(rows))
		for i, rr := range rows {
			b := map[string]any{aVar: rr.a, bVar: rr.b}
			if rVar != "" && rr.r != nil {
				b[rVar] = rr.r
			}
			bindings[i] = b
		}
		return db.projectQueryRows(q, bindings)
	}

	result := &CypherResult{}
	result.Columns = make([]string, len(q.Return.Items))
	for i := range q.Return.Items {
		result.Columns[i] = returnItemName(q.Return.Items[i])
	}

	// ------------------------------------------------------------------
	// ORDER BY + LIMIT → heap-based top-K.
	// ------------------------------------------------------------------
	if len(q.OrderBy) > 0 && q.Limit > 0 {
		k := q.Limit + q.Skip
		h := newTopKHeap(q.OrderBy, k)
		var bindings map[string]any

		for _, rr := range rows {
			bindings = fillPatternBindings(bindings, rr, aVar, bVar, rVar)
			sortKey := evalSortKey(q.OrderBy, bindings)
			h.offer(topKItem{sortKey: sortKey, source: rr})
		}

		sorted := h.sorted()
		if q.Skip > 0 {
			if q.Skip >= len(sorted) {
				sorted = nil
			} else {
				sorted = sorted[q.Skip:]
			}
		}
		if len(sorted) > 0 {
			result.Rows = make([]map[string]any, 0, len(sorted))
		}
		for _, item := range sorted {
			rr := item.source.(resultRow)
			bindings = fillPatternBindings(bindings, rr, aVar, bVar, rVar)
			row := make(map[string]any, len(q.Return.Items))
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

	if len(rows) > 0 {
		result.Rows = make([]map[string]any, 0, len(rows))
	}
	var bindings map[string]any
	for _, rr := range rows {
		bindings = fillPatternBindings(bindings, rr, aVar, bVar, rVar)

		row := make(map[string]any, len(q.Return.Items))
		for _, item := range q.Return.Items {
			colName := returnItemName(item)
			val, err := evalExpr(&item.Expr, bindings)
			if err != nil {
				return nil, err
			}
			row[colName] = val
		}
		result.Rows = append(result.Rows, row)
	}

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

	if q.Limit > 0 && len(result.Rows) > q.Limit {
		result.Rows = result.Rows[:q.Limit]
	}

	return result, nil
}

// fillPatternBindings updates a reusable binding map for one pattern row.
// Reusing the map across projection rows avoids one map allocation per row;
// evalExpr/evalSortKey consume the bindings synchronously and never retain it.
func fillPatternBindings(dst map[string]any, rr resultRow, aVar, bVar, rVar string) map[string]any {
	if dst == nil {
		dst = make(map[string]any, 3)
	}
	dst[aVar] = rr.a
	dst[bVar] = rr.b
	if rVar != "" {
		if rr.r != nil {
			dst[rVar] = rr.r
		} else {
			delete(dst, rVar)
		}
	}
	return dst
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
		cmp := compareValues(h.items[i].sortKey[idx], h.items[j].sortKey[idx])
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
		cmp := compareValues(a[idx], b[idx])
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
		return evalFunc(e.FuncName, e.Args, bindings)

	case ExprComparison:
		return evalComparison(e, bindings)

	case ExprAnd:
		for _, op := range e.Operands {
			v, err := evalBool(&op, bindings)
			if err != nil {
				return nil, err
			}
			if !v {
				return false, nil
			}
		}
		return true, nil

	case ExprOr:
		for _, op := range e.Operands {
			v, err := evalBool(&op, bindings)
			if err != nil {
				return nil, err
			}
			if v {
				return true, nil
			}
		}
		return false, nil

	case ExprNot:
		v, err := evalBool(e.Inner, bindings)
		if err != nil {
			return nil, err
		}
		return !v, nil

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
		matched := toBool(wv)
		if hasOperand {
			matched = compareValues(operand, wv) == 0
		}
		if matched {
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
	case ExprAnd:
		for i := range e.Operands {
			v, ok, err := evalNodeExprFast(&e.Operands[i], varName, n)
			if err != nil || !ok {
				return nil, false, err
			}
			if !toBool(v) {
				return false, true, nil
			}
		}
		return true, true, nil
	case ExprOr:
		for i := range e.Operands {
			v, ok, err := evalNodeExprFast(&e.Operands[i], varName, n)
			if err != nil || !ok {
				return nil, false, err
			}
			if toBool(v) {
				return true, true, nil
			}
		}
		return false, true, nil
	case ExprNot:
		v, ok, err := evalNodeExprFast(e.Inner, varName, n)
		if err != nil || !ok {
			return nil, false, err
		}
		return !toBool(v), true, nil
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

func evalComparisonValues(op CompOp, left, right any) bool {
	cmp := compareValues(left, right)
	switch op {
	case OpEq:
		return cmp == 0
	case OpNeq:
		return cmp != 0
	case OpLt:
		return cmp < 0
	case OpGt:
		return cmp > 0
	case OpLte:
		return cmp <= 0
	case OpGte:
		return cmp >= 0
	case OpContains:
		ls, lok := left.(string)
		rs, rok := right.(string)
		return lok && rok && strings.Contains(ls, rs)
	case OpStartsWith:
		ls, lok := left.(string)
		rs, rok := right.(string)
		return lok && rok && strings.HasPrefix(ls, rs)
	case OpEndsWith:
		ls, lok := left.(string)
		rs, rok := right.(string)
		return lok && rok && strings.HasSuffix(ls, rs)
	}
	return false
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

	cmp := compareValues(left, right)

	switch e.Op {
	case OpEq:
		return cmp == 0, nil
	case OpNeq:
		return cmp != 0, nil
	case OpLt:
		return cmp < 0, nil
	case OpGt:
		return cmp > 0, nil
	case OpLte:
		return cmp <= 0, nil
	case OpGte:
		return cmp >= 0, nil
	case OpContains:
		ls, lok := left.(string)
		rs, rok := right.(string)
		if !lok || !rok {
			return false, nil
		}
		return strings.Contains(ls, rs), nil
	case OpStartsWith:
		ls, lok := left.(string)
		rs, rok := right.(string)
		if !lok || !rok {
			return false, nil
		}
		return strings.HasPrefix(ls, rs), nil
	case OpEndsWith:
		ls, lok := left.(string)
		rs, rok := right.(string)
		if !lok || !rok {
			return false, nil
		}
		return strings.HasSuffix(ls, rs), nil
	default:
		return false, nil
	}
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

// matchProps checks whether a node's properties match all constraints.
func matchProps(actual Props, constraints map[string]any) bool {
	if constraints == nil {
		return true
	}
	for key, expected := range constraints {
		actual, ok := actual[key]
		if !ok {
			return false
		}
		if compareValues(actual, expected) != 0 {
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
	typeRank := func(v any) int {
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
	ra, rb := typeRank(a), typeRank(b)
	if ra != rb {
		if ra < rb {
			return -1
		}
		return 1
	}
	return strings.Compare(fmt.Sprint(a), fmt.Sprint(b))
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
			cmp := compareValues(vi, vj)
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
