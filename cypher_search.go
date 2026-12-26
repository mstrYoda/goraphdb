package graphdb

import (
	"context"
	"fmt"
	"strings"
)

// ---------------------------------------------------------------------------
// Text and hybrid search in Cypher
//
//	search.text(m.text, $words)
//	search.hybrid(m.text, $words, m.embedding, $vector)
//
// The score of a row depends on all rows, so it cannot be computed while
// matching. A query with these functions first collects its rows, then scores
// them (rankRows), then sorts. For the same reason the functions are only
// allowed in RETURN and ORDER BY.
// ---------------------------------------------------------------------------

const (
	searchFuncText   = "search.text"
	searchFuncHybrid = "search.hybrid"
)

func isSearchFunc(name string) bool { return name == searchFuncText || name == searchFuncHybrid }

// parseSearchFunc parses the rest of a search function call after "search" was
// consumed. ok is false if it is something else, such as a variable.
func (p *parser) parseSearchFunc(name string) (call Expression, ok bool, err error) {
	if !strings.EqualFold(name, "search") || !p.is(tokDot) ||
		p.pos+2 >= len(p.tokens) || p.tokens[p.pos+2].Kind != tokLParen {
		return call, false, nil
	}
	fn := "search." + strings.ToLower(p.tokens[p.pos+1].Text)
	if !isSearchFunc(fn) {
		return call, false, fmt.Errorf("cypher parser: unknown function %s at position %d", fn, p.cur().Pos)
	}
	p.pos += 3
	call = funcCallExpr(fn)
	for !p.is(tokRParen) {
		arg, err := p.parseExpr()
		if err != nil {
			return call, false, err
		}
		call.Args = append(call.Args, arg)
		if !p.match(tokComma) {
			break
		}
	}
	if _, err := p.expect(tokRParen); err != nil {
		return call, false, err
	}
	want := 2
	if fn == searchFuncHybrid {
		want = 4
	}
	if len(call.Args) != want {
		return call, false, fmt.Errorf("cypher parser: %s() takes %d arguments, got %d", fn, want, len(call.Args))
	}
	for i := 1; i < want; i += 2 {
		if !isQueryConstant(&call.Args[i]) {
			return call, false, fmt.Errorf("cypher parser: argument %d of %s() must be a parameter or a constant", i+1, fn)
		}
	}
	p.searchCalls++
	return call, true, nil
}

// isQueryConstant reports whether e has the same value for every row.
func isQueryConstant(e *Expression) bool {
	switch e.Kind {
	case ExprLiteral, ExprParam:
		return true
	case ExprList:
		for i := range e.Operands {
			if !isQueryConstant(&e.Operands[i]) {
				return false
			}
		}
		return true
	}
	return false
}

// markSearchCalls sets CypherQuery.ranked and fails if one of the total search
// calls is in a place where it cannot be computed.
func markSearchCalls(parsed *parsedCypher, total int) error {
	if total == 0 {
		return nil
	}
	allowed := 0
	count := func(*Expression) { allowed++ }
	if q := parsed.read; q != nil {
		union := q.UnionNext != nil
		for ; q != nil; q = q.UnionNext {
			before := allowed
			for i := range q.Return.Items {
				forEachSearchCall(&q.Return.Items[i].Expr, count)
			}
			// ORDER BY of a UNION sorts the combined rows; it can name a score
			// but not compute one.
			for i := range q.OrderBy {
				if !union {
					forEachSearchCall(&q.OrderBy[i].Expr, count)
				}
			}
			q.ranked = allowed > before
		}
	}
	if allowed != total {
		return fmt.Errorf("cypher parser: search.text() and search.hybrid() score all rows together, " +
			"so they can only be used in the RETURN and ORDER BY of a MATCH")
	}
	return nil
}

// forEachSearchCall calls fn with the search calls in e, not looking inside
// their arguments. fn may replace the call.
func forEachSearchCall(e *Expression, fn func(*Expression)) {
	forEachCall(e, func(e *Expression) bool { return e.Kind == ExprFuncCall && isSearchFunc(e.FuncName) }, fn)
}

// forEachCall calls fn with the parts of e that match, not looking inside them.
func forEachCall(e *Expression, match func(*Expression) bool, fn func(*Expression)) {
	if e == nil {
		return
	}
	if match(e) {
		fn(e)
		return
	}
	for i := range e.Args {
		forEachCall(&e.Args[i], match, fn)
	}
	for i := range e.Operands {
		forEachCall(&e.Operands[i], match, fn)
	}
	for _, sub := range []*Expression{e.CaseOperand, e.CaseElse, e.Left, e.Right, e.Inner} {
		forEachCall(sub, match, fn)
	}
	for i := range e.CaseWhens {
		forEachCall(&e.CaseWhens[i].When, match, fn)
		forEachCall(&e.CaseWhens[i].Then, match, fn)
	}
}

// execRanked runs a query with search functions: it matches like any other
// query that returns its variables, using the same indexes, and then ranks.
func (db *DB) execRanked(ctx context.Context, q *CypherQuery) (*CypherResult, error) {
	if res, handled, err := db.trySearchTopK(ctx, q); handled || err != nil {
		return res, err
	}
	vars, err := collectQueryVars(q)
	if err != nil {
		return nil, err
	}
	match := q.matchOnly(vars)
	// Inline properties of further clauses may refer to a variable again, which
	// analyzeVarUsage does not look at.
	if len(q.ExtraMatches) == 0 && q.OptionalMatch == nil {
		match.observedBy = q
	}
	res, err := db.executeCypherNormal(ctx, match)
	if err != nil {
		return nil, err
	}
	return db.projectQueryRows(q, res.Rows)
}

// matchOnly returns a query with the MATCH part of q that returns vars.
func (q *CypherQuery) matchOnly(vars []string) *CypherQuery {
	m := &CypherQuery{
		Match: q.Match, Where: q.Where, ExtraMatches: q.ExtraMatches,
		OptionalMatch: q.OptionalMatch, OptionalWhere: q.OptionalWhere,
	}
	for _, v := range vars {
		m.Return.Items = append(m.Return.Items, ReturnItem{Expr: varRefExpr(v)})
	}
	return m
}

// rankRows computes the search functions of RETURN and ORDER BY for all rows.
// It stores the scores in the rows and returns a query that reads them there.
func (db *DB) rankRows(q *CypherQuery, rows []map[string]any) (*CypherQuery, error) {
	out := *q
	out.ranked = false
	out.Return = cloneReturnClause(q.Return)
	out.OrderBy = make([]OrderItem, len(q.OrderBy))
	for i, oi := range q.OrderBy {
		out.OrderBy[i] = OrderItem{Expr: cloneExpr(oi.Expr), Desc: oi.Desc}
	}

	var firstErr error
	calls := 0
	rank := func(call *Expression) {
		if firstErr != nil {
			return
		}
		scores, err := db.searchScores(call, rows)
		if err != nil {
			firstErr = err
			return
		}
		// No variable of a query can have this name.
		name := fmt.Sprintf("\x00search%d", calls)
		calls++
		for i, row := range rows {
			if scores[i] > 0 {
				row[name] = scores[i]
			} else {
				row[name] = nil
			}
		}
		*call = varRefExpr(name)
	}
	for i := range out.Return.Items {
		item := &out.Return.Items[i]
		item.columnName = returnItemName(*item)
		forEachSearchCall(&item.Expr, rank)
	}
	for i := range out.OrderBy {
		forEachSearchCall(&out.OrderBy[i].Expr, rank)
	}
	return &out, firstErr
}

// searchScores returns the score of every row; 0 stands for null.
func (db *DB) searchScores(call *Expression, rows []map[string]any) ([]float64, error) {
	words, err := evalExpr(&call.Args[1], nil)
	if err != nil {
		return nil, err
	}
	query, ok := words.(string)
	if !ok && words != nil {
		return nil, fmt.Errorf("cypher exec: argument 2 of %s() must be a string, got %T", call.FuncName, words)
	}
	docs, docOf := searchDocs(&call.Args[0], rows)
	texts := make([]string, len(docs))
	for i, r := range docs {
		v, err := evalExpr(&call.Args[0], rows[r])
		if err != nil {
			return nil, err
		}
		texts[i] = textOf(v)
	}
	scores, err := textScores(texts, query)
	if err != nil {
		return nil, err
	}
	sum := make([]float64, len(rows))
	if call.FuncName == searchFuncText {
		for r := range rows {
			sum[r] = scores[docOf[r]]
		}
		return sum, nil
	}
	addDocs := func(scores []float64, docOf []int) {
		ranks := make([]float64, len(scores))
		addRanks(ranks, scores)
		for r := range rows {
			sum[r] += ranks[docOf[r]]
		}
	}
	addDocs(scores, docOf)

	val, err := evalExpr(&call.Args[3], nil)
	if err != nil || val == nil {
		return sum, err
	}
	vector, err := toBoundVector(val)
	if err != nil {
		return nil, err
	}
	arg := &call.Args[2]
	docs, docOf = searchDocs(arg, rows)
	scores, err = db.vectorScores(context.Background(), CosineSimilarity, len(docs), vector, func(i int) (vectorRef, bool) {
		return vectorRefOf(arg, rows[docs[i]])
	}, func(i int, fn func([]float32, float32) error) error {
		return withVectorArg(db, arg, rows[docs[i]], fn)
	})
	if err != nil {
		return nil, err
	}
	addDocs(scores, docOf)
	return sum, nil
}

// searchDocs finds the distinct texts or vectors that arg stands for. A node
// that was matched several times counts once. docs holds one row for each,
// docOf the index in docs for every row.
func searchDocs(arg *Expression, rows []map[string]any) (docs, docOf []int) {
	docOf = make([]int, len(rows))
	docs = make([]int, 0, len(rows))
	nodeOf := func(r int) *Node {
		if arg.Kind != ExprPropAccess {
			return nil
		}
		n, _ := rows[r][arg.Object].(*Node)
		return n
	}
	// Nodes mostly arrive in the order of their IDs. As long as they do, none
	// can come twice and nothing has to be remembered.
	var seen map[NodeID]int
	var last NodeID
	first := true
	for r := range rows {
		if n := nodeOf(r); n != nil {
			if seen == nil && !first && n.ID <= last {
				seen = make(map[NodeID]int, len(rows))
				for before := range r {
					if n := nodeOf(before); n != nil {
						seen[n.ID] = docOf[before]
					}
				}
			}
			if seen != nil {
				if d, ok := seen[n.ID]; ok {
					docOf[r] = d
					continue
				}
				seen[n.ID] = len(docs)
			}
			last, first = n.ID, false
		}
		docOf[r] = len(docs)
		docs = append(docs, r)
	}
	return docs, docOf
}

// vectorRefOf names the stored vector that arg stands for in a row, if it is one.
func vectorRefOf(arg *Expression, row map[string]any) (vectorRef, bool) {
	if arg.Kind == ExprPropAccess {
		if n, ok := row[arg.Object].(*Node); ok && n != nil {
			return vectorRef{n.ID, arg.Property}, true
		}
	}
	return vectorRef{}, false
}
