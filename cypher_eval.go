package graphdb

import (
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
)

// Expressions of the statement compiler (see cypher_compile.go).

func (c *cyCompiler) exprs(list []*ex, scope *cyScope) ([]evalFn, error) {
	out := make([]evalFn, len(list))
	for i, e := range list {
		if e == nil {
			continue
		}
		var err error
		if out[i], err = c.expr(e, scope); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// expr compiles an expression. Aggregates must have been replaced before.
func (c *cyCompiler) expr(e *ex, scope *cyScope) (evalFn, error) {
	switch e.kind {
	case exLit:
		v := e.val
		return func(*cyExec, []any) (any, error) { return v, nil }, nil
	case exParam:
		name := e.name
		if !slices.Contains(c.st.params, name) {
			c.st.params = append(c.st.params, name)
		}
		return func(x *cyExec, _ []any) (any, error) { return x.params[name], nil }, nil
	case exSlot:
		slot := e.slot
		return func(_ *cyExec, row []any) (any, error) { return row[slot], nil }, nil
	case exVar:
		v, ok := scope.vars[e.name]
		if !ok {
			return nil, compileError(e.pos, "variable %q is not defined", e.name)
		}
		v.use.needAll()
		return func(_ *cyExec, row []any) (any, error) { return row[v.slot], nil }, nil
	case exListComp, exQuant, exReduce:
		return c.listExpr(e, scope)
	case exExists, exCount, exCollect:
		return c.subquery(e, scope)
	case exCall:
		if isAggregateName(e.name) {
			return nil, compileError(e.pos, "%s() cannot be used here", e.name2)
		}
		return c.call(e, scope)
	}
	a, err := c.operands(e, scope)
	if err != nil {
		return nil, err
	}
	switch e.kind {
	case exProp:
		name := e.name
		return func(x *cyExec, row []any) (any, error) {
			v, err := a[0](x, row)
			if err != nil {
				return nil, err
			}
			return propertyOf(v, name)
		}, nil
	case exIndex:
		return func(x *cyExec, row []any) (any, error) {
			of, i, err := two(x, row, a[0], a[1])
			if err != nil {
				return nil, err
			}
			return elementOf(of, i)
		}, nil
	case exSlice:
		return func(x *cyExec, row []any) (any, error) { return sliceOf(x, row, a) }, nil
	case exList:
		return func(x *cyExec, row []any) (any, error) {
			out := make([]any, len(a))
			for i := range a {
				var err error
				if out[i], err = a[i](x, row); err != nil {
					return nil, err
				}
			}
			return out, nil
		}, nil
	case exMap:
		return func(x *cyExec, row []any) (any, error) {
			out := make(map[string]any, len(a))
			for i := range a {
				var err error
				if out[e.keys[i]], err = a[i](x, row); err != nil {
					return nil, err
				}
			}
			return out, nil
		}, nil
	case exMapProj:
		return func(x *cyExec, row []any) (any, error) {
			of, err := a[0](x, row)
			if err != nil || isNull(of) {
				return nil, err
			}
			props, ok := mapOf(of)
			if !ok {
				return nil, fmt.Errorf("cypher exec: cannot take properties of %s", typeName(of))
			}
			out := map[string]any{}
			for i, key := range e.keys {
				switch {
				case a[i+1] != nil:
					if out[key], err = a[i+1](x, row); err != nil {
						return nil, err
					}
				case key == "*":
					maps.Copy(out, props)
				default:
					out[key] = props[key]
				}
			}
			return out, nil
		}, nil
	case exLabels:
		l := e.labels
		return func(x *cyExec, row []any) (any, error) {
			v, err := a[0](x, row)
			if err != nil || isNull(v) {
				return nil, err
			}
			switch v := v.(type) {
			case *Node:
				return l.match(v.hasLabel), nil
			case *Edge:
				return l.match(func(t string) bool { return v.Label == t }), nil
			}
			return nil, fmt.Errorf("cypher exec: %s has no labels", typeName(v))
		}, nil
	case exIsNull, exNotNull:
		want := e.kind == exIsNull
		return func(x *cyExec, row []any) (any, error) {
			v, err := a[0](x, row)
			return isNull(v) == want, err
		}, nil
	case exNot:
		return func(x *cyExec, row []any) (any, error) {
			v, err := boolOf(x, row, a[0])
			if b, ok := v.(bool); ok {
				return !b, err
			}
			return nil, err
		}, nil
	case exNeg:
		return func(x *cyExec, row []any) (any, error) {
			v, err := a[0](x, row)
			if err != nil || isNull(v) {
				return nil, err
			}
			if f, ok := v.(float64); ok {
				return -f, nil
			}
			return arithmetic("-", int64(0), v)
		}, nil
	case exCase:
		return caseFn(a), nil
	case exBin:
		return binaryFn(e, a[0], a[1])
	}
	return nil, compileError(e.pos, "unsupported expression")
}

func two(x *cyExec, row []any, a, b evalFn) (any, any, error) {
	l, err := a(x, row)
	if err != nil {
		return nil, nil, err
	}
	r, err := b(x, row)
	return l, r, err
}

func propertyOf(v any, name string) (any, error) {
	if isNull(v) {
		return nil, nil
	}
	switch o := v.(type) {
	case *Node:
		return plainValue(o.Props[name]), nil
	case *Edge:
		return plainValue(o.Props[name]), nil
	case map[string]any:
		return plainValue(o[name]), nil
	}
	return nil, fmt.Errorf("cypher exec: cannot read property %q of %s", name, typeName(v))
}

// mapOf returns the properties of a node or relationship, or a map itself. The
// result must not be changed.
func mapOf(v any) (map[string]any, bool) {
	switch o := v.(type) {
	case *Node:
		return o.Props, true
	case *Edge:
		return o.Props, true
	case Props:
		return o, true
	case map[string]any:
		return o, true
	}
	return nil, false
}

func elementOf(of, i any) (any, error) {
	if isNull(of) || isNull(i) {
		return nil, nil
	}
	if list, ok := of.([]any); ok {
		n, ok := i.(int64)
		if !ok {
			return nil, fmt.Errorf("cypher exec: the index of a list must be an integer, not %s", typeName(i))
		}
		if n < 0 {
			n += int64(len(list))
		}
		if n < 0 || n >= int64(len(list)) {
			return nil, nil
		}
		return list[n], nil
	}
	if _, ok := mapOf(of); ok {
		name, ok := i.(string)
		if !ok {
			return nil, fmt.Errorf("cypher exec: the key of a map must be a string, not %s", typeName(i))
		}
		return propertyOf(of, name)
	}
	return nil, fmt.Errorf("cypher exec: %s has no elements", typeName(of))
}

func sliceOf(x *cyExec, row []any, a []evalFn) (any, error) {
	of, err := a[0](x, row)
	if err != nil {
		return nil, err
	}
	var bounds [2]any
	for i := range bounds {
		bounds[i] = int64(0)
		if a[i+1] == nil {
			continue
		}
		if bounds[i], err = a[i+1](x, row); err != nil {
			return nil, err
		}
	}
	if isNull(of) || isNull(bounds[0]) || isNull(bounds[1]) {
		return nil, nil
	}
	list, ok := of.([]any)
	if !ok {
		return nil, fmt.Errorf("cypher exec: cannot take a part of %s", typeName(of))
	}
	size := int64(len(list))
	var at [2]int64
	for i, b := range bounds {
		n, ok := b.(int64)
		if !ok {
			return nil, fmt.Errorf("cypher exec: the index of a list must be an integer, not %s", typeName(b))
		}
		if n < 0 {
			n += size
		}
		at[i] = min(max(n, 0), size)
	}
	if a[2] == nil {
		at[1] = size
	}
	if at[0] >= at[1] {
		return []any{}, nil
	}
	return list[at[0]:at[1]:at[1]], nil
}

// boolOf evaluates a condition to true, false or nil.
func boolOf(x *cyExec, row []any, f evalFn) (any, error) {
	v, err := f(x, row)
	if err != nil || isNull(v) {
		return nil, err
	}
	if _, ok := v.(bool); !ok {
		return nil, fmt.Errorf("cypher exec: expected a condition that is true or false, got %s", typeName(v))
	}
	return v, nil
}

func caseFn(a []evalFn) evalFn {
	return func(x *cyExec, row []any) (any, error) {
		var operand any
		var err error
		if a[0] != nil {
			if operand, err = a[0](x, row); err != nil {
				return nil, err
			}
		}
		for i := 1; i+1 < len(a); i += 2 {
			v, err := a[i](x, row)
			if err != nil {
				return nil, err
			}
			if a[0] != nil {
				v = equalValues(operand, v) == true
			}
			if v == true {
				return a[i+1](x, row)
			}
		}
		if other := a[len(a)-1]; other != nil {
			return other(x, row)
		}
		return nil, nil
	}
}

// compareOp applies < <= > >=. Values that cannot be compared give null.
func compareOp(op string, a, b any) any {
	if isNull(a) || isNull(b) {
		return nil
	}
	a, b = plainValue(a), plainValue(b)
	ra, rb := orderRank(a), orderRank(b)
	if ra == 8 || rb == 8 { // NaN
		if (ra == 7 || ra == 8) && (rb == 7 || rb == 8) {
			return false
		}
		return nil
	}
	if ra != rb || ra < 3 || ra == 4 {
		return nil
	}
	if ra == 3 {
		return compareLists(op, a.([]any), b.([]any))
	}
	return holds(op, orderValues(a, b))
}

func holds(op string, c int) bool {
	switch op {
	case "<":
		return c < 0
	case "<=":
		return c <= 0
	case ">":
		return c > 0
	}
	return c >= 0
}

func compareLists(op string, a, b []any) any {
	for i := range min(len(a), len(b)) {
		switch equalValues(a[i], b[i]) {
		case nil:
			return nil
		case false:
			return compareOp(op, a[i], b[i])
		}
	}
	return holds(op, len(a)-len(b))
}

func inList(v, list any) (any, error) {
	if isNull(list) {
		return nil, nil
	}
	items, ok := plainValue(list).([]any)
	if !ok {
		return nil, fmt.Errorf("cypher exec: IN expects a list, got %s", typeName(list))
	}
	var res any = false
	for _, item := range items {
		switch equalValues(v, item) {
		case true:
			return true, nil
		case nil:
			res = nil
		}
	}
	return res, nil
}

func binaryFn(e *ex, a, b evalFn) (evalFn, error) {
	op := e.name
	plain := func(f func(l, r any) (any, error)) evalFn {
		return func(x *cyExec, row []any) (any, error) {
			l, r, err := two(x, row, a, b)
			if err != nil {
				return nil, err
			}
			return f(l, r)
		}
	}
	text := func(f func(l, r string) bool) evalFn {
		return plain(func(l, r any) (any, error) {
			s, ok := l.(string)
			t, ok2 := r.(string)
			if !ok || !ok2 {
				return nil, nil
			}
			return f(s, t), nil
		})
	}
	switch op {
	case "AND", "OR":
		decides := op == "OR"
		return func(x *cyExec, row []any) (any, error) {
			l, err := boolOf(x, row, a)
			if err != nil || l == decides {
				return l, err
			}
			r, err := boolOf(x, row, b)
			if err != nil || r == decides {
				return r, err
			}
			if l == nil || r == nil {
				return nil, nil
			}
			return !decides, nil
		}, nil
	case "XOR":
		return func(x *cyExec, row []any) (any, error) {
			l, err := boolOf(x, row, a)
			if err != nil {
				return nil, err
			}
			r, err := boolOf(x, row, b)
			if err != nil || l == nil || r == nil {
				return nil, err
			}
			return l != r, nil
		}, nil
	case "=":
		return plain(func(l, r any) (any, error) { return equalValues(l, r), nil }), nil
	case "<>":
		return plain(func(l, r any) (any, error) {
			if v, ok := equalValues(l, r).(bool); ok {
				return !v, nil
			}
			return nil, nil
		}), nil
	case "<", "<=", ">", ">=":
		return plain(func(l, r any) (any, error) { return compareOp(op, l, r), nil }), nil
	case "IN":
		return plain(inList), nil
	case "STARTS":
		return text(strings.HasPrefix), nil
	case "ENDS":
		return text(strings.HasSuffix), nil
	case "CONTAINS":
		return text(strings.Contains), nil
	case "=~":
		compile := func(s string) (*regexp.Regexp, error) {
			re, err := regexp.Compile("^(?:" + s + ")$")
			if err != nil {
				return nil, fmt.Errorf("cypher exec: invalid regular expression: %w", err)
			}
			return re, nil
		}
		var constant *regexp.Regexp
		if s, ok := e.args[1].val.(string); ok && e.args[1].kind == exLit {
			var err error
			if constant, err = compile(s); err != nil {
				return nil, err
			}
		}
		return plain(func(l, r any) (any, error) {
			s, ok := l.(string)
			t, ok2 := r.(string)
			if !ok || !ok2 {
				return nil, nil
			}
			re := constant
			if re == nil {
				var err error
				if re, err = compile(t); err != nil {
					return nil, err
				}
			}
			return re.MatchString(s), nil
		}), nil
	}
	return plain(func(l, r any) (any, error) { return arithmetic(op, l, r) }), nil
}

// listExpr compiles the expressions that have a variable of their own.
func (c *cyCompiler) listExpr(e *ex, scope *cyScope) (evalFn, error) {
	listAt := 0
	if e.kind == exReduce {
		listAt = 1
	}
	list, err := c.expr(e.args[listAt], scope)
	if err != nil {
		return nil, err
	}
	var start evalFn
	inner := scope.child()
	acc := 0
	if e.kind == exReduce {
		if start, err = c.expr(e.args[0], scope); err != nil {
			return nil, err
		}
		acc = inner.define(e.name2, 0).slot
	}
	slot := inner.define(e.name, 0).slot
	var where, out evalFn
	if e.kind != exReduce && e.args[1] != nil {
		if where, err = c.expr(e.args[1], inner); err != nil {
			return nil, err
		}
	}
	if len(e.args) == 3 && e.args[2] != nil {
		if out, err = c.expr(e.args[2], inner); err != nil {
			return nil, err
		}
	}
	// each stops when fn returns false.
	each := func(x *cyExec, row []any, fn func(v any) (bool, error)) (bool, error) {
		v, err := list(x, row)
		if err != nil || isNull(v) {
			return false, err
		}
		items, ok := plainValue(v).([]any)
		if !ok {
			return false, fmt.Errorf("cypher exec: expected a list, got %s", typeName(v))
		}
		for _, item := range items {
			if err := x.tick(); err != nil {
				return false, err
			}
			row[slot] = item
			if more, err := fn(item); err != nil || !more {
				return true, err
			}
		}
		return true, nil
	}
	switch e.kind {
	case exReduce:
		return func(x *cyExec, row []any) (any, error) {
			first, err := start(x, row)
			if err != nil {
				return nil, err
			}
			cur := first
			ok, err := each(x, row, func(any) (bool, error) {
				row[acc] = cur
				cur, err = out(x, row)
				return true, err
			})
			if err != nil || !ok {
				return nil, err
			}
			return cur, nil
		}, nil
	case exListComp:
		return func(x *cyExec, row []any) (any, error) {
			res := []any{}
			ok, err := each(x, row, func(v any) (bool, error) {
				if where != nil {
					if ok, err := x.isTrue(where, row); !ok {
						return true, err
					}
				}
				var err error
				if out != nil {
					v, err = out(x, row)
				}
				res = append(res, v)
				return true, err
			})
			if err != nil || !ok {
				return nil, err
			}
			return res, nil
		}, nil
	}
	kind := e.name2
	return func(x *cyExec, row []any) (any, error) {
		var yes, no, unknown int
		ok, err := each(x, row, func(any) (bool, error) {
			v, err := boolOf(x, row, where)
			switch v {
			case true:
				yes++
			case false:
				no++
			default:
				unknown++
			}
			// all, any and none are decided by one element, single by two.
			return !(kind == "all" && no > 0 || kind == "single" && yes > 1 || (kind == "any" || kind == "none") && yes > 0), err
		})
		if err != nil || !ok {
			return nil, err
		}
		switch {
		case kind == "all" && no > 0, kind == "none" && yes > 0, kind == "single" && yes > 1:
			return false, nil
		case kind == "any" && yes > 0:
			return true, nil
		case unknown > 0:
			return nil, nil
		}
		return kind == "all" || kind == "none" || kind == "single" && yes == 1, nil
	}, nil
}

// subquery compiles EXISTS { }, COUNT { }, COLLECT { }, patterns used as
// conditions and pattern comprehensions.
func (c *cyCompiler) subquery(e *ex, scope *cyScope) (evalFn, error) {
	inner := scope.child()
	if e.star {
		// A pattern used as a condition cannot introduce variables.
		for _, p := range e.sub.clauses[0].paths {
			for _, n := range p.nodes {
				if _, ok := scope.vars[n.name]; n.name != "" && !ok {
					return nil, compileError(n.pos, "variable %q is not defined", n.name)
				}
			}
			for _, r := range p.rels {
				if _, ok := scope.vars[r.name]; r.name != "" && !ok {
					return nil, compileError(r.pos, "variable %q is not defined", r.name)
				}
			}
		}
	}
	ops, _, err := c.clauses(e.sub.clauses, inner)
	if err != nil {
		return nil, err
	}
	kind := e.kind
	return func(x *cyExec, row []any) (any, error) {
		n := int64(0)
		list := []any{}
		last := cySink{done: func() error { return nil }, row: func(r []any) error {
			n++
			switch kind {
			case exExists:
				return errStop
			case exCollect:
				list = append(list, r[0])
			}
			return nil
		}}
		if err := runOps(x, ops, row, last); err != nil {
			return nil, err
		}
		switch kind {
		case exExists:
			return n > 0, nil
		case exCount:
			return n, nil
		}
		return list, nil
	}, nil
}
