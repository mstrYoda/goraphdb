package graphdb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
)

// ---------------------------------------------------------------------------
// Vectors in Cypher
//
//	vector(list)                          a vector, to assign to a node property
//	vector(n.embedding)                   the stored vector, or null
//	vector.similarity.cosine(a, b)        score 0..1, or null
//	vector.similarity.euclidean(a, b)
//
// Arguments may be n.prop (the vector stored for node n), a list or $param.
// The functions read the vector storage, so binding attaches the database to
// each call (bindVectorFunc).
// ---------------------------------------------------------------------------

const (
	vectorFuncNew       = "vector"
	vectorFuncCosine    = "vector.similarity.cosine"
	vectorFuncEuclidean = "vector.similarity.euclidean"
)

var errEdgeVector = errors.New("cypher exec: vectors can only be stored on nodes")

func isVectorFunc(name string) bool {
	return len(name) >= len(vectorFuncNew) && strings.EqualFold(name[:len(vectorFuncNew)], vectorFuncNew) &&
		(len(name) == len(vectorFuncNew) || name[len(vectorFuncNew)] == '.')
}

// vectorProp is a vector(...) value inside a CREATE property map, until
// binding replaces it with a Vector.
type vectorProp struct{ expr Expression }

// boundVector is a constant argument of a vector function, prepared once.
type boundVector struct {
	v    Vector
	norm float32
}

// parseVectorFunc parses the rest of a vector function call after its first
// name was consumed. ok is false if it is something else, such as a variable
// called vector.
func (p *parser) parseVectorFunc(name string) (call Expression, ok bool, err error) {
	if !strings.EqualFold(name, vectorFuncNew) {
		return call, false, nil
	}
	fn, args := vectorFuncNew, 1
	if p.is(tokDot) {
		// vector.a is a property of a variable, vector.a.b can only be a function.
		if p.pos+3 >= len(p.tokens) || p.tokens[p.pos+2].Kind != tokDot {
			return call, false, nil
		}
		fn = strings.ToLower(name + "." + p.tokens[p.pos+1].Text + "." + p.tokens[p.pos+3].Text)
		if fn != vectorFuncCosine && fn != vectorFuncEuclidean {
			return call, false, fmt.Errorf("cypher parser: unknown function %s at position %d", fn, p.cur().Pos)
		}
		args = 2
		p.pos += 4
	} else if !p.is(tokLParen) {
		return call, false, nil
	}
	if _, err := p.expect(tokLParen); err != nil {
		return call, false, err
	}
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
	if len(call.Args) != args {
		return call, false, fmt.Errorf("cypher parser: %s() takes %d argument(s), got %d", fn, args, len(call.Args))
	}
	p.usesVectors = true
	return call, true, nil
}

// bindVectorFunc attaches db to a call whose parameters are resolved, and
// converts constant arguments once instead of for every row.
func bindVectorFunc(e *Expression, db *DB) error {
	e.db = db
	for i := range e.Args {
		arg := &e.Args[i]
		if arg.Kind != ExprLiteral && arg.Kind != ExprList {
			continue
		}
		val, err := evalExpr(arg, nil)
		if err != nil {
			if arg.Kind == ExprList {
				continue // refers to variables
			}
			return err
		}
		if val == nil {
			*arg = litExpr(nil)
			continue
		}
		bv, err := toBoundVector(val)
		if err != nil {
			return err
		}
		*arg = litExpr(bv)
	}
	return nil
}

// similarity compares q with a stored vector. An exactly opposite vector scores
// the smallest positive number, because 0 stands for "no vector".
func (q *boundVector) similarity(metric VectorMetric, v []float32, norm float32) (float64, error) {
	if len(v) != len(q.v) {
		return 0, fmt.Errorf("%w: query has %d, stored vector has %d", ErrVectorDimensions, len(q.v), len(v))
	}
	return max(metric.score(q.v, v, q.norm, norm), math.SmallestNonzeroFloat64), nil
}

func toBoundVector(val any) (*boundVector, error) {
	if bv, ok := val.(*boundVector); ok {
		return bv, nil
	}
	v, err := toVector(val)
	if err != nil {
		return nil, err
	}
	norm, err := checkVector(v)
	if err != nil {
		return nil, err
	}
	return &boundVector{v: v, norm: norm}, nil
}

func toVector(val any) (Vector, error) {
	switch v := val.(type) {
	case Vector:
		return v, nil
	case []float32:
		return v, nil
	case []float64:
		out := make(Vector, len(v))
		for i, x := range v {
			out[i] = float32(x)
		}
		return out, nil
	case []any:
		out := make(Vector, len(v))
		for i, x := range v {
			if n, ok := x.(json.Number); ok {
				x = normalizeParam(n)
			}
			f, ok := toFloat64(x)
			if !ok {
				return nil, fmt.Errorf("%w: element %d is not a number: %v", ErrInvalidVector, i, x)
			}
			out[i] = float32(f)
		}
		return out, nil
	}
	return nil, fmt.Errorf("%w: expected a list of numbers, got %T", ErrInvalidVector, val)
}

// withVectorArg calls fn with the vector an argument stands for. fn must not
// keep it. It is not called for null and for a node without a vector.
func withVectorArg(db *DB, arg *Expression, row map[string]any, fn func(v []float32, norm float32) error) error {
	if arg.Kind == ExprPropAccess {
		if n, ok := row[arg.Object].(*Node); ok {
			if n == nil {
				return nil
			}
			return db.readVector(n.ID, arg.Property, fn)
		}
	}
	val, err := evalExpr(arg, row)
	if err != nil || val == nil {
		return err
	}
	bv, err := toBoundVector(val)
	if err != nil {
		return err
	}
	return fn(bv.v, bv.norm)
}

func evalVectorFunc(e *Expression, row map[string]any) (any, error) {
	if e.db == nil {
		return nil, fmt.Errorf("cypher exec: %s() is not bound to a database", e.FuncName)
	}
	var out any
	if e.FuncName == vectorFuncNew {
		err := withVectorArg(e.db, &e.Args[0], row, func(v []float32, _ float32) error {
			out = Vector(slices.Clone(v))
			return nil
		})
		return out, err
	}
	metric := CosineSimilarity
	if e.FuncName == vectorFuncEuclidean {
		metric = EuclideanSimilarity
	}
	err := withVectorArg(e.db, &e.Args[0], row, func(a []float32, normA float32) error {
		return withVectorArg(e.db, &e.Args[1], row, func(b []float32, normB float32) error {
			if len(a) != len(b) {
				return fmt.Errorf("%w: %s() got %d and %d", ErrVectorDimensions, e.FuncName, len(a), len(b))
			}
			out = metric.score(a, b, normA, normB)
			return nil
		})
	})
	return out, err
}

// ---------------------------------------------------------------------------
// Writes
// ---------------------------------------------------------------------------

// splitVectors separates the vectors from the plain properties. props itself
// is returned if it has none.
func splitVectors(props Props) (Props, map[string]Vector) {
	var vectors map[string]Vector
	for k, v := range props {
		if vec, ok := v.(Vector); ok {
			if vectors == nil {
				vectors = make(map[string]Vector)
			}
			vectors[k] = vec
		}
	}
	if vectors == nil {
		return props, nil
	}
	plain := make(Props, len(props))
	for k, v := range props {
		if _, ok := vectors[k]; !ok {
			plain[k] = v
		}
	}
	return plain, vectors
}

func writeVectors(cw cypherWriter, id NodeID, vectors map[string]Vector) error {
	for _, name := range slices.Sorted(maps.Keys(vectors)) {
		if err := cw.setVector(id, name, vectors[name]); err != nil {
			return err
		}
	}
	return nil
}

// writeSet applies assignments to a *Node or *Edge: in cw, and in the object
// itself for the rest of the query.
func writeSet(cw cypherWriter, target any, set Props) error {
	plain, vectors := splitVectors(set)
	switch v := target.(type) {
	case *Node:
		for name := range vectors {
			// A vector replaces a plain property of the same name, such as an
			// embedding that used to be stored as a list.
			if _, ok := v.Props[name]; ok {
				plain[name] = nil
			}
		}
		if len(plain) > 0 {
			if err := cw.updateNode(v.ID, plain); err != nil {
				return err
			}
			v.Props = mergeProps(v.Props, plain)
		}
		return writeVectors(cw, v.ID, vectors)
	case *Edge:
		if len(vectors) > 0 {
			return errEdgeVector
		}
		if err := cw.updateEdge(v.ID, plain); err != nil {
			return err
		}
		v.Props = mergeProps(v.Props, plain)
	}
	return nil
}

// ---------------------------------------------------------------------------
// Many rows at once
// ---------------------------------------------------------------------------

// scoreVectorRows computes the similarity functions of a projection for all
// rows together, instead of with one read transaction per row. It stores the
// scores in the rows and returns items and an order that read them there; cols
// are the names of the items. Only calls that compare a property with a
// constant are replaced; the others are evaluated as usual.
func scoreVectorRows(rows []map[string]any, items []ReturnItem, cols []string, orderBy []OrderItem) ([]ReturnItem, []OrderItem, error) {
	if len(rows) < 2 {
		return items, orderBy, nil
	}
	found := false
	isBatch := func(e *Expression) bool {
		if e.Kind != ExprFuncCall || e.db == nil ||
			(e.FuncName != vectorFuncCosine && e.FuncName != vectorFuncEuclidean) {
			return false
		}
		prop, query := vectorCallArgs(e)
		return prop != nil && query != nil
	}
	mark := func(*Expression) { found = true }
	for i := range items {
		forEachCall(&items[i].Expr, isBatch, mark)
	}
	for i := range orderBy {
		forEachCall(&orderBy[i].Expr, isBatch, mark)
	}
	if !found {
		return items, orderBy, nil
	}

	outItems := make([]ReturnItem, len(items))
	for i, it := range items {
		outItems[i] = ReturnItem{Expr: cloneExpr(it.Expr), Alias: it.Alias, columnName: cols[i]}
	}
	outOrder := make([]OrderItem, len(orderBy))
	for i, oi := range orderBy {
		outOrder[i] = OrderItem{Expr: cloneExpr(oi.Expr), Desc: oi.Desc}
		// ORDER BY repeats an item: keep the name that finds its column.
		name := exprName(oi.Expr)
		if (name != "expr" || oi.Expr.Kind == ExprVarRef) && slices.Contains(cols, name) {
			outOrder[i].Expr = varRefExpr(name)
		}
	}

	var firstErr error
	calls := 0
	score := func(call *Expression) {
		if firstErr != nil {
			return
		}
		prop, query := vectorCallArgs(call)
		metric := CosineSimilarity
		if call.FuncName == vectorFuncEuclidean {
			metric = EuclideanSimilarity
		}
		db := call.db
		scores, err := db.vectorScores(context.Background(), metric, len(rows), query, func(i int) (vectorRef, bool) {
			return vectorRefOf(prop, rows[i])
		}, func(i int, fn func([]float32, float32) error) error {
			return withVectorArg(db, prop, rows[i], fn)
		})
		if err != nil {
			firstErr = err
			return
		}
		// No variable of a query can have this name.
		name := fmt.Sprintf("\x00vector%d", calls)
		calls++
		for i, row := range rows {
			switch scores[i] {
			case 0:
				row[name] = nil
			case math.SmallestNonzeroFloat64:
				row[name] = 0.0
			default:
				row[name] = scores[i]
			}
		}
		*call = varRefExpr(name)
	}
	for i := range outItems {
		forEachCall(&outItems[i].Expr, isBatch, score)
	}
	for i := range outOrder {
		forEachCall(&outOrder[i].Expr, isBatch, score)
	}
	return outItems, outOrder, firstErr
}

// vectorCallArgs splits the arguments of a similarity call into the property
// and the constant it is compared with. Either is nil if it is something else.
func vectorCallArgs(call *Expression) (prop *Expression, query *boundVector) {
	a, b := &call.Args[0], &call.Args[1]
	if a.Kind != ExprPropAccess {
		a, b = b, a
	}
	if a.Kind != ExprPropAccess || b.Kind != ExprLiteral {
		return nil, nil
	}
	bv, _ := b.LitValue.(*boundVector)
	return a, bv
}

// ---------------------------------------------------------------------------
// Whole-label ranking
// ---------------------------------------------------------------------------

// filterHasIndex reports whether an equality index finds the nodes of np in q.
func (db *DB) filterHasIndex(q *CypherQuery, np NodePattern) bool {
	indexed := func(name string) bool {
		return db.HasIndex(name) || (len(np.Labels) == 1 && db.HasUniqueConstraint(np.Labels[0], name))
	}
	for name := range np.Props {
		if indexed(name) {
			return true
		}
	}
	name, _, ok := extractWhereEquality(q.Where, np.Variable)
	return ok && indexed(name)
}

// tryVectorTopK answers
//
//	MATCH (n[:Label] [{...}]) [WHERE ...]
//	RETURN ..., <similarity of n.prop to a constant> AS s
//	ORDER BY s DESC [SKIP x] LIMIT y
//
// with a VectorSearch instead of evaluating the function for every node. The
// filter only runs for nodes whose score would make the result. A filter that
// an equality index can answer is left to the general path.
func (db *DB) tryVectorTopK(ctx context.Context, q *CypherQuery) (*CypherResult, bool, error) {
	pat := q.Match.Pattern
	if len(q.OrderBy) != 1 || !q.OrderBy[0].Desc || q.Limit <= 0 ||
		len(pat.Nodes) != 1 || len(pat.Rels) != 0 || len(pat.Nodes[0].Labels) > 1 ||
		pat.Nodes[0].Variable == "" ||
		q.With != nil || len(q.ExtraWiths) > 0 || q.Unwind != nil || q.Return.Distinct ||
		itemsHaveAggregate(q.Return.Items) {
		return nil, false, nil
	}
	call := &q.OrderBy[0].Expr
	if call.Kind == ExprVarRef {
		for i := range q.Return.Items {
			if q.Return.Items[i].Alias == call.Variable {
				call = &q.Return.Items[i].Expr
				break
			}
		}
	}
	if call.Kind != ExprFuncCall || call.db == nil ||
		(call.FuncName != vectorFuncCosine && call.FuncName != vectorFuncEuclidean) {
		return nil, false, nil
	}
	prop, query := &call.Args[0], &call.Args[1]
	if prop.Kind != ExprPropAccess {
		prop, query = query, prop
	}
	bv, ok := query.LitValue.(*boundVector)
	if !ok || query.Kind != ExprLiteral || prop.Kind != ExprPropAccess || prop.Object != pat.Nodes[0].Variable {
		return nil, false, nil
	}
	np := pat.Nodes[0]
	if db.filterHasIndex(q, np) {
		return nil, false, nil
	}
	var keep func(*Node) (bool, error)
	if q.Where != nil || len(np.Props) > 0 {
		keep = func(n *Node) (bool, error) {
			if !matchProps(n.Props, np.Props) {
				return false, nil
			}
			return evalBoolNode(q.Where, np.Variable, n)
		}
	}
	opts := VectorSearchOptions{Property: prop.Property, Vector: bv.v, K: q.Skip + q.Limit}
	if call.FuncName == vectorFuncEuclidean {
		opts.Metric = EuclideanSimilarity
	}
	if len(np.Labels) == 1 {
		opts.Label = np.Labels[0]
	}
	if keep != nil {
		// Read only what the filter looks at; the results are read in full later.
		usage := analyzeVarUsage(&CypherQuery{Where: q.Where}, np.Variable)
		if !usage.allProps && !usage.needsLabels {
			opts.filterProps = projectedPropsFor(usage, np.Props)
		}
	}
	hits, err := db.vectorSearch(ctx, opts, keep)
	if err != nil {
		return nil, true, err
	}
	if len(hits) < opts.K {
		// Nodes without a vector would fill the rest, with a null score.
		return nil, false, nil
	}
	nodes := make([]*Node, 0, q.Limit)
	for _, hit := range hits[q.Skip:] {
		nodes = append(nodes, hit.Node)
	}
	ranked := *q
	ranked.OrderBy, ranked.Skip, ranked.Limit = nil, 0, 0
	res, err := db.projectResults(&ranked, nodes, nil, np.Variable, "")
	return res, true, err
}
