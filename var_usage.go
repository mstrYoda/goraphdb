package graphdb

import "strings"

// cypherVarUsage summarizes how a variable's value is used in a query, so
// scans can skip decoding node properties/labels or edge properties that no
// expression can observe. When allProps is false, props contains the exact
// property names projected/filtered through property-access expressions.
type cypherVarUsage struct {
	referenced  bool
	needsProps  bool
	needsLabels bool
	allProps    bool
	props       map[string]bool
}

func (u *cypherVarUsage) addProp(name string) {
	if u.props == nil {
		u.props = make(map[string]bool, 2)
	}
	u.props[name] = true
	u.needsProps = true
}

func (u *cypherVarUsage) markAllProps() {
	u.allProps = true
	u.needsProps = true
}

func analyzeVarUsage(q *CypherQuery, varName string) cypherVarUsage {
	var u cypherVarUsage
	if q == nil || varName == "" {
		return u
	}
	if q.observedBy != nil {
		q = q.observedBy
	}
	var walk func(e *Expression)
	walk = func(e *Expression) {
		if e == nil {
			return
		}
		switch e.Kind {
		case ExprVarRef:
			if e.Variable == varName {
				u.referenced = true
				u.markAllProps()
				u.needsLabels = true
			}
		case ExprPropAccess:
			if e.Object == varName {
				u.referenced = true
				u.addProp(e.Property)
			}
		case ExprFuncCall:
			lower := strings.ToLower(e.FuncName)
			if lower == "count" || lower == "id" || lower == "type" {
				for i := range e.Args {
					arg := &e.Args[i]
					if arg.Kind == ExprVarRef && arg.Variable == varName {
						u.referenced = true
						continue
					}
					walk(arg)
				}
				return
			}
			for i := range e.Args {
				walk(&e.Args[i])
			}
		case ExprComparison:
			walk(e.Left)
			walk(e.Right)
		case ExprAnd, ExprOr, ExprList:
			for i := range e.Operands {
				walk(&e.Operands[i])
			}
		case ExprNot:
			walk(e.Inner)
		case ExprCase:
			walk(e.CaseOperand)
			for i := range e.CaseWhens {
				walk(&e.CaseWhens[i].When)
				walk(&e.CaseWhens[i].Then)
			}
			walk(e.CaseElse)
		}
	}
	walk(q.Where)
	walk(q.OptionalWhere)
	walkWith := func(w *WithClause) {
		if w == nil {
			return
		}
		for i := range w.Items {
			walk(&w.Items[i].Expr)
		}
		walk(w.Where)
		for i := range w.OrderBy {
			walk(&w.OrderBy[i].Expr)
		}
	}
	walkWith(q.With)
	for _, w := range q.ExtraWiths {
		walkWith(w)
	}
	if q.Unwind != nil {
		walk(&q.Unwind.Expr)
	}
	for i := range q.Return.Items {
		walk(&q.Return.Items[i].Expr)
	}
	for i := range q.OrderBy {
		walk(&q.OrderBy[i].Expr)
	}
	for i := range q.Set {
		walk(&q.Set[i].Value)
	}
	return u
}

// varNeedsWholeNode reports whether varName can be observed as a Node value
// (returned, passed as a whole binding, etc.) rather than only through
// property access/id/count/type. It mirrors analyzeVarUsage.allProps without
// allocating a property set, and is used to decide whether a read-only query
// may safely share cached Node pointers.
func varNeedsWholeNode(q *CypherQuery, varName string) bool {
	if q == nil || varName == "" {
		return false
	}
	var walk func(e *Expression) bool
	walk = func(e *Expression) bool {
		if e == nil {
			return false
		}
		switch e.Kind {
		case ExprVarRef:
			return e.Variable == varName
		case ExprPropAccess:
			return false
		case ExprFuncCall:
			lower := strings.ToLower(e.FuncName)
			if lower == "count" || lower == "id" || lower == "type" {
				for i := range e.Args {
					arg := &e.Args[i]
					if arg.Kind == ExprVarRef && arg.Variable == varName {
						continue
					}
					if walk(arg) {
						return true
					}
				}
				return false
			}
			for i := range e.Args {
				if walk(&e.Args[i]) {
					return true
				}
			}
		case ExprComparison:
			return walk(e.Left) || walk(e.Right)
		case ExprAnd, ExprOr, ExprList:
			for i := range e.Operands {
				if walk(&e.Operands[i]) {
					return true
				}
			}
		case ExprNot:
			return walk(e.Inner)
		case ExprCase:
			if walk(e.CaseOperand) || walk(e.CaseElse) {
				return true
			}
			for i := range e.CaseWhens {
				if walk(&e.CaseWhens[i].When) || walk(&e.CaseWhens[i].Then) {
					return true
				}
			}
		}
		return false
	}
	if walk(q.Where) || walk(q.OptionalWhere) {
		return true
	}
	walkWith := func(w *WithClause) bool {
		if w == nil {
			return false
		}
		for i := range w.Items {
			if walk(&w.Items[i].Expr) {
				return true
			}
		}
		if walk(w.Where) {
			return true
		}
		for i := range w.OrderBy {
			if walk(&w.OrderBy[i].Expr) {
				return true
			}
		}
		return false
	}
	if walkWith(q.With) {
		return true
	}
	for _, w := range q.ExtraWiths {
		if walkWith(w) {
			return true
		}
	}
	if q.Unwind != nil && walk(&q.Unwind.Expr) {
		return true
	}
	for i := range q.Return.Items {
		if walk(&q.Return.Items[i].Expr) {
			return true
		}
	}
	for i := range q.OrderBy {
		if walk(&q.OrderBy[i].Expr) {
			return true
		}
	}
	for i := range q.Set {
		if walk(&q.Set[i].Value) {
			return true
		}
	}
	for i := range q.ExtraMatches {
		if walk(q.ExtraMatches[i].Where) {
			return true
		}
	}
	return false
}

// mergeRequiredProps adds constraint property keys to a usage-derived
// projection set. It returns nil when the full property map is required.
func projectedPropsFor(usage cypherVarUsage, constraints map[string]any) map[string]bool {
	if usage.allProps {
		return nil
	}
	if len(constraints) == 0 {
		if len(usage.props) == 0 {
			return nil
		}
		return usage.props
	}
	need := make(map[string]bool, len(usage.props)+len(constraints))
	for k := range usage.props {
		need[k] = true
	}
	for k := range constraints {
		need[k] = true
	}
	return need
}
