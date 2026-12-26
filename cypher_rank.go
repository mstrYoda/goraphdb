package graphdb

import (
	"context"
	"fmt"
	"math"
	"slices"
)

// cyRank computes search.text() and search.hybrid() (see cypher_search.go). A
// score depends on all rows, so it collects them before RETURN sees the first,
// and puts the scores into slots of their own.
type cyRank struct {
	calls []*cySearch
	keys  map[string]int // text of a call → its slot
	// similarity: compare stored vectors here too, for all rows in parallel. Only
	// useful if all rows are needed anyway.
	similarity bool
}

type cySearch struct {
	name  string
	slot  int
	text  evalFn
	owner int // slot of the node whose property the text is, or -1
	words evalFn

	// hybrid
	vector      vectorArg
	vectorOwner int
	vectorProp  string
	want        evalFn
}

func isScoreCall(e *ex) bool {
	return e.kind == exSlot || e.kind == exCall && (isSearchFunc(e.name) || e.name == vectorFuncCosine || e.name == vectorFuncEuclidean)
}

// rankCalls replaces the search functions in an expression by their slots.
func (c *cyCompiler) rankCalls(e *ex, r *cyRank, scope *cyScope) (*ex, error) {
	if e == nil {
		return nil, nil
	}
	if e.kind == exCall && (isSearchFunc(e.name) || r.similarity && storedSimilarity(e, scope)) {
		slot, ok := r.keys[e.text]
		if !ok {
			call, err := c.search(e, scope)
			if err != nil {
				return nil, err
			}
			slot = call.slot
			r.keys[e.text] = slot
			r.calls = append(r.calls, call)
		}
		return &ex{kind: exSlot, slot: slot, text: e.text, pos: e.pos}, nil
	}
	if len(e.args) == 0 {
		return e, nil
	}
	out := *e
	out.args = make([]*ex, len(e.args))
	for i, a := range e.args {
		var err error
		if out.args[i], err = c.rankCalls(a, r, scope); err != nil {
			return nil, err
		}
	}
	return &out, nil
}

// storedSimilarity reports whether e compares a vector of a matched node with a
// constant.
func storedSimilarity(e *ex, scope *cyScope) bool {
	if e.name != vectorFuncCosine && e.name != vectorFuncEuclidean || len(e.args) != 2 || !isConstant(e.args[1]) ||
		e.args[0].kind != exProp || e.args[0].args[0].kind != exVar {
		return false
	}
	v, ok := scope.vars[e.args[0].args[0].name]
	return ok && v.kind == 'n'
}

func (c *cyCompiler) search(e *ex, scope *cyScope) (*cySearch, error) {
	if !isSearchFunc(e.name) {
		s := &cySearch{name: e.name, vectorOwner: scope.vars[e.args[0].args[0].name].slot, vectorProp: e.args[0].name}
		var err error
		if s.vector, err = c.vectorArg(e.args[0], scope); err != nil {
			return nil, err
		}
		if s.want, err = c.expr(e.args[1], scope); err != nil {
			return nil, err
		}
		s.slot = scope.frame.slot()
		return s, nil
	}
	want := 2
	if e.name == searchFuncHybrid {
		want = 4
	}
	if len(e.args) != want {
		return nil, compileError(e.pos, "%s() takes %d arguments, got %d", e.name, want, len(e.args))
	}
	for i := 1; i < want; i += 2 {
		if !isConstant(e.args[i]) {
			return nil, compileError(e.args[i].pos, "argument %d of %s() must be a parameter or a constant", i+1, e.name)
		}
	}
	// The node whose property an argument is.
	owner := func(a *ex) int {
		if a.kind == exProp && a.args[0].kind == exVar {
			if v, ok := scope.vars[a.args[0].name]; ok && v.kind == 'n' {
				return v.slot
			}
		}
		return -1
	}
	s := &cySearch{name: e.name, owner: owner(e.args[0]), vectorOwner: -1}
	var err error
	if s.text, err = c.expr(e.args[0], scope); err != nil {
		return nil, err
	}
	if s.words, err = c.expr(e.args[1], scope); err != nil {
		return nil, err
	}
	if want == 4 {
		s.vectorOwner, s.vectorProp = owner(e.args[2]), e.args[2].name
		if s.vector, err = c.vectorArg(e.args[2], scope); err != nil {
			return nil, err
		}
		if s.want, err = c.expr(e.args[3], scope); err != nil {
			return nil, err
		}
	}
	s.slot = scope.frame.slot()
	return s, nil
}

// isConstant reports whether e has the same value for every row.
func isConstant(e *ex) bool {
	switch e.kind {
	case exLit, exParam:
		return true
	case exList, exNeg:
		return !slices.ContainsFunc(e.args, func(a *ex) bool { return !isConstant(a) })
	}
	return false
}

func (r *cyRank) sink(x *cyExec, next cySink) cySink {
	var rows [][]any
	return cySink{
		row: func(row []any) error {
			rows = append(rows, slices.Clone(row))
			return x.checkRows(len(rows))
		},
		done: func() error {
			for _, s := range r.calls {
				if err := s.score(x, rows); err != nil {
					return err
				}
			}
			for _, row := range rows {
				if err := next.row(row); err == errStop {
					break
				} else if err != nil {
					return err
				}
			}
			return next.done()
		},
	}
}

// score puts the score of every row into its slot; without a match it is null.
func (s *cySearch) score(x *cyExec, rows [][]any) error {
	blank := []any(nil)
	if len(rows) > 0 {
		blank = make([]any, len(rows[0]))
	}
	if s.words == nil {
		return s.similarity(x, rows, blank)
	}
	words, err := s.words(x, blank)
	if err != nil {
		return err
	}
	query, ok := words.(string)
	if !ok && words != nil {
		return fmt.Errorf("cypher exec: argument 2 of %s() must be a string, got %s", s.name, typeName(words))
	}
	docs, docOf := docsOf(rows, s.owner)
	texts := make([]string, len(docs))
	for i, r := range docs {
		v, err := s.text(x, rows[r])
		if err != nil {
			return err
		}
		texts[i] = textOf(v)
	}
	scores, err := textScores(texts, query)
	if err != nil {
		return err
	}
	sum := make([]float64, len(rows))
	if s.want == nil {
		for r := range rows {
			sum[r] = scores[docOf[r]]
		}
	} else {
		add := func(scores []float64, docOf []int) {
			ranks := make([]float64, len(scores))
			addRanks(ranks, scores)
			for r := range rows {
				sum[r] += ranks[docOf[r]]
			}
		}
		add(scores, docOf)
		want, err := s.want(x, blank)
		if err != nil {
			return err
		}
		if want != nil {
			vector, err := toBoundVector(want)
			if err != nil {
				return err
			}
			docs, docOf := docsOf(rows, s.vectorOwner)
			if scores, err = s.similarities(x, CosineSimilarity, rows, docs, vector); err != nil {
				return err
			}
			add(scores, docOf)
		}
	}
	for r, row := range rows {
		if row[s.slot] = nil; sum[r] > 0 {
			row[s.slot] = sum[r]
		}
	}
	return nil
}

// similarity puts the similarity of every row into its slot.
func (s *cySearch) similarity(x *cyExec, rows [][]any, blank []any) error {
	want, err := s.want(x, blank)
	if err != nil || want == nil {
		return err
	}
	vector, err := toBoundVector(want)
	if err != nil {
		return err
	}
	metric := CosineSimilarity
	if s.name == vectorFuncEuclidean {
		metric = EuclideanSimilarity
	}
	docs, docOf := docsOf(rows, s.vectorOwner)
	scores, err := s.similarities(x, metric, rows, docs, vector)
	if err != nil {
		return err
	}
	for r, row := range rows {
		switch score := scores[docOf[r]]; score {
		case 0: // no vector
			row[s.slot] = nil
		case math.SmallestNonzeroFloat64: // exactly opposite
			row[s.slot] = 0.0
		default:
			row[s.slot] = score
		}
	}
	return nil
}

func (s *cySearch) similarities(x *cyExec, metric VectorMetric, rows [][]any, docs []int, want *boundVector) ([]float64, error) {
	if s.vectorOwner >= 0 && !x.st.writes { // stored vectors: in parallel
		return x.db.vectorScores(x.ctx, metric, len(docs), want, func(i int) (vectorRef, bool) {
			n, _ := rows[docs[i]][s.vectorOwner].(*Node)
			if n == nil {
				return vectorRef{name: s.vectorProp}, true // not found
			}
			return vectorRef{n.ID, s.vectorProp}, true
		}, nil)
	}
	scores := make([]float64, len(docs))
	for i, r := range docs {
		if err := x.tick(); err != nil {
			return nil, err
		}
		err := s.vector(x, rows[r], func(v []float32, norm float32) (err error) {
			scores[i], err = want.similarity(metric, v, norm)
			return err
		})
		if err != nil {
			return nil, err
		}
	}
	return scores, nil
}

// docsOf finds the distinct texts or vectors of the rows: those of a node that
// was matched several times count once. docs holds one row for each, docOf the
// index in docs for every row.
func docsOf(rows [][]any, owner int) (docs, docOf []int) {
	docs, docOf = make([]int, 0, len(rows)), make([]int, len(rows))
	nodeAt := func(r int) *Node {
		if owner < 0 {
			return nil
		}
		n, _ := rows[r][owner].(*Node)
		return n
	}
	// Nodes mostly arrive in the order of their IDs. As long as they do, none
	// can come twice and nothing has to be remembered.
	var seen map[NodeID]int
	var last NodeID
	first := true
	for r := range rows {
		if n := nodeAt(r); n != nil {
			if seen == nil && !first && n.ID <= last {
				seen = make(map[NodeID]int, len(rows))
				for before := range r {
					if n := nodeAt(before); n != nil {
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

// topKRead reports whether a specialised ranking may answer a statement that
// returns the best nodes of a label or of one relationship: see trySearchTopK
// and tryVectorTopK, which decide.
func topKRead(q *CypherQuery) bool {
	m := q.Match.Pattern
	if len(m.Rels) > 1 || q.Return.Distinct ||
		len(q.OrderBy) != 1 || !q.OrderBy[0].Desc || q.Limit == 0 && q.LimitParam == "" {
		return false
	}
	n := m.Nodes[len(m.Nodes)-1]
	if n.Variable == "" || q.Where != nil && !fastCondition(q.Where, n.Variable) {
		return false
	}
	for _, p := range m.Nodes {
		for _, v := range p.Props {
			if !fastValue(v) {
				return false
			}
		}
	}
	scored, names := 0, map[string]bool{}
	score := func(e *Expression) bool {
		return e.Kind == ExprFuncCall && (isSearchFunc(e.FuncName) || e.FuncName == vectorFuncCosine || e.FuncName == vectorFuncEuclidean)
	}
	by := &q.OrderBy[0].Expr
	for i := range q.Return.Items {
		it := &q.Return.Items[i]
		name := returnItemName(*it)
		if names[name] || it.Alias == n.Variable {
			return false
		}
		names[name] = true
		switch e := &it.Expr; {
		case e.Kind == ExprPropAccess && e.Object == n.Variable, e.Kind == ExprVarRef && e.Variable == n.Variable:
		case score(e):
			if by.Kind == ExprVarRef && by.Variable == it.Alias {
				scored++
			}
		default:
			return false
		}
	}
	return scored == 1 || score(by)
}

// tryTopK runs a statement that topKRead accepted, if a specialised ranking can.
func (db *DB) tryTopK(ctx context.Context, q *CypherQuery) (*CypherResult, bool, error) {
	if q.Limit == 0 || q.ZeroLimit {
		return nil, false, nil
	}
	// Parameters have values now.
	if !topKRead(q) {
		return nil, false, nil
	}
	if q.ranked || len(q.Match.Pattern.Rels) == 1 {
		return db.trySearchTopK(ctx, q)
	}
	return db.tryVectorTopK(ctx, q)
}
