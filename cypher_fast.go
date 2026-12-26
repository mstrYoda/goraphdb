package graphdb

import "strings"

// Reads normally run compiled (cypher_compile.go). A few shapes that look at one
// label only and are common have a specialised implementation that decodes just
// the properties it needs, scans in parallel or walks an ordered index:
//
//	MATCH (n:L {p: v}) WHERE <conditions on n's properties>
//	RETURN n, n.p, count(*), count(n), count(n.p) [ORDER BY n.p LIMIT l]
//
// fastRead must only accept what that implementation answers exactly like the
// compiled one; TestFastReadsAgree compares the two.
func fastRead(q *CypherQuery) bool {
	m := q.Match.Pattern
	if len(m.Nodes) != 1 || len(m.Rels) > 0 || q.ranked || len(q.OrderBy) > 1 {
		return false
	}
	n := m.Nodes[0]
	if n.Variable == "" || len(n.Labels) != 1 {
		return false
	}
	for _, v := range n.Props {
		if !fastValue(v) {
			return false
		}
	}
	if q.Where != nil && !fastCondition(q.Where, n.Variable) {
		return false
	}
	prop := func(e *Expression) bool { return e.Kind == ExprPropAccess && e.Object == n.Variable }
	names := map[string]bool{}
	grouped := false
	for i := range q.Return.Items {
		it := &q.Return.Items[i]
		if name := returnItemName(*it); names[name] || it.Alias == n.Variable {
			return false
		} else {
			names[name] = true
		}
		switch e := &it.Expr; {
		case prop(e):
		case e.Kind == ExprVarRef && e.Variable == n.Variable:
		case fastCount(e, n.Variable):
			grouped = true
		default:
			return false
		}
	}
	if q.Return.Distinct && grouped {
		return false
	}
	if len(q.OrderBy) == 0 {
		return true
	}
	by := &q.OrderBy[0].Expr
	if !grouped && !q.Return.Distinct {
		if q.Limit == 0 && q.LimitParam == "" {
			return false // everything has to be sorted anyway
		}
		return prop(by) && !names[by.Property]
	}
	// Groups and DISTINCT rows can only be ordered by something that is returned.
	for i := range q.Return.Items {
		e := &q.Return.Items[i].Expr
		if prop(by) && prop(e) && by.Property == e.Property ||
			fastCount(by, n.Variable) && fastCount(e, n.Variable) && exprName(*by) == exprName(*e) {
			return true
		}
	}
	return false
}

func fastCount(e *Expression, v string) bool {
	if e.Kind != ExprFuncCall || !strings.EqualFold(e.FuncName, "count") || e.FuncDistinct || len(e.Args) != 1 {
		return false
	}
	a := &e.Args[0]
	return a.Kind == ExprStar || a.Kind == ExprVarRef && a.Variable == v || a.Kind == ExprPropAccess && a.Object == v
}

// fastValue reports whether a value (or a parameter, checked when it is known)
// is a scalar.
func fastValue(v any) bool {
	switch v.(type) {
	case string, bool, int64, float64, paramRef:
		return true
	}
	return false
}

func fastCondition(e *Expression, v string) bool {
	switch e.Kind {
	case ExprAnd, ExprOr:
		for i := range e.Operands {
			if !fastCondition(&e.Operands[i], v) {
				return false
			}
		}
		return len(e.Operands) > 0
	case ExprNot:
		return fastCondition(e.Inner, v)
	case ExprComparison:
		operand := func(x *Expression) bool {
			return x != nil && (x.Kind == ExprPropAccess && x.Object == v || x.Kind == ExprParam ||
				x.Kind == ExprLiteral && fastValue(x.LitValue))
		}
		if e.Op == OpIsNull || e.Op == OpIsNotNull {
			return operand(e.Left)
		}
		return operand(e.Left) && operand(e.Right)
	}
	return false
}

// fastParams reports whether the values are of the kind that fastRead assumes.
func fastParams(params map[string]any) bool {
	for _, v := range params {
		switch normalizeParam(v).(type) {
		case string, bool, int64, float64:
		default:
			return false
		}
	}
	return true
}
