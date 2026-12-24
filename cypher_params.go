package graphdb

import (
	"encoding/json"
	"fmt"
	"math"
)

// ---------------------------------------------------------------------------
// Query parameters
//
// Parsed statements are cached and shared, so they still contain $param
// references. bind replaces them with values on a private copy; nothing may
// execute a statement that has parameters without binding it first.
// ---------------------------------------------------------------------------

// isWrite reports whether executing the statement mutates the graph.
func (p *parsedCypher) isWrite() bool {
	return p.write != nil || p.merge != nil || p.read.mutates()
}

func (p *parsedCypher) explainOnly() bool {
	switch {
	case p.read != nil:
		return p.read.Explain == ExplainOnly
	case p.write != nil:
		return p.write.Explain == ExplainOnly
	case p.merge != nil:
		return p.merge.Explain == ExplainOnly
	}
	return false
}

// binding is what a statement needs from its execution: parameter values, and
// the database (or snapshot) its vector functions read from.
type binding struct {
	values map[string]any
	db     *DB
}

// bind returns the statement with every $param replaced by its value and its
// vector functions attached to db. It
// fails if one is missing. p itself is not modified; it is returned as is
// when it has neither.
func (p *parsedCypher) bind(db *DB, values map[string]any) (*parsedCypher, error) {
	if !(p.hasParams || p.usesVectors) || (len(values) == 0 && p.explainOnly()) {
		return p, nil // EXPLAIN can show a plan without values
	}
	params := binding{values: values, db: db}
	out := &parsedCypher{}
	var err error
	switch {
	case p.write != nil:
		out.write = cloneCypherWrite(p.write)
		err = resolveWriteParams(out.write, params)
	case p.merge != nil:
		out.merge = cloneCypherMerge(p.merge)
		err = resolveMergeParams(out.merge, params)
	default:
		out.read = cloneCypherQuery(p.read)
		err = resolveParams(out.read, params)
	}
	if err != nil {
		return nil, err
	}
	return out, nil
}

// paramValue looks up a parameter and gives it the type the same value has
// when written as a literal (int64 / float64), so it is stored, indexed and
// compared identically.
func paramValue(name string, params binding) (any, error) {
	val, ok := params.values[name]
	if !ok {
		return nil, fmt.Errorf("graphdb: missing parameter $%s", name)
	}
	return normalizeParam(val), nil
}

func normalizeParam(v any) any {
	switch n := v.(type) {
	case int:
		return int64(n)
	case int8:
		return int64(n)
	case int16:
		return int64(n)
	case int32:
		return int64(n)
	case uint8:
		return int64(n)
	case uint16:
		return int64(n)
	case uint32:
		return int64(n)
	case uint:
		if uint64(n) <= math.MaxInt64 {
			return int64(n)
		}
	case uint64:
		if n <= math.MaxInt64 {
			return int64(n)
		}
	case float32:
		return float64(n)
	case json.Number:
		if i, err := n.Int64(); err == nil {
			return i
		}
		if f, err := n.Float64(); err == nil {
			return f
		}
	case []any:
		out := make([]any, len(n))
		for i := range n {
			out[i] = normalizeParam(n[i])
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(n))
		for k := range n {
			out[k] = normalizeParam(n[k])
		}
		return out
	}
	return v
}

func resolveWriteParams(w *CypherWrite, params binding) error {
	if w.Match != nil {
		if err := resolveParams(w.Match, params); err != nil {
			return err
		}
	}
	for i := range w.Creates {
		pat := Pattern(w.Creates[i])
		if err := resolvePatternParams(&pat, params); err != nil {
			return err
		}
	}
	return resolveReturnParams(w.Return, params)
}

func resolveMergeParams(m *CypherMerge, params binding) error {
	if m.Match != nil {
		if err := resolveParams(m.Match, params); err != nil {
			return err
		}
	}
	if err := resolvePropParams(m.Pattern.Props, params); err != nil {
		return err
	}
	if r := m.Relationship; r != nil {
		for _, props := range []map[string]any{r.From.Props, r.Rel.Props, r.To.Props} {
			if err := resolvePropParams(props, params); err != nil {
				return err
			}
		}
	}
	if err := resolveSetParams(m.OnCreateSet, params); err != nil {
		return err
	}
	if err := resolveSetParams(m.OnMatchSet, params); err != nil {
		return err
	}
	return resolveReturnParams(m.Return, params)
}

// resolveParams substitutes $param references in the AST with actual values.
func resolveParams(q *CypherQuery, params binding) error {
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
	if err := resolveSetParams(q.Set, params); err != nil {
		return err
	}
	zeroLimit, err := resolveRowCounts(&q.Skip, &q.SkipParam, &q.Limit, &q.LimitParam, params)
	if err != nil {
		return err
	}
	if zeroLimit {
		q.ZeroLimit = true
	}

	// Resolve params in WITH clause.
	if err := resolveWithParams(q.With, params); err != nil {
		return err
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
	if err := resolveReturnParams(&q.Return, params); err != nil {
		return err
	}
	for i := range q.OrderBy {
		if err := resolveExprParams(&q.OrderBy[i].Expr, params); err != nil {
			return err
		}
	}

	return nil
}

func resolveWithParams(w *WithClause, params binding) error {
	if w == nil {
		return nil
	}
	zeroLimit, err := resolveRowCounts(&w.Skip, &w.SkipParam, &w.Limit, &w.LimitParam, params)
	if err != nil {
		return err
	}
	if zeroLimit {
		w.dropRows()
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

func resolveMatchClauseParams(mc *MatchClause, params binding) error {
	for i := range mc.Parts {
		if err := resolvePatternParams(&mc.Parts[i].Pattern, params); err != nil {
			return err
		}
	}
	return resolvePatternParams(&mc.Pattern, params)
}

func resolvePatternParams(pat *Pattern, params binding) error {
	for i := range pat.Nodes {
		if err := resolvePropParams(pat.Nodes[i].Props, params); err != nil {
			return err
		}
	}
	for i := range pat.Rels {
		if err := resolvePropParams(pat.Rels[i].Props, params); err != nil {
			return err
		}
	}
	return nil
}

func resolvePropParams(props map[string]any, params binding) error {
	for k, v := range props {
		if vp, ok := v.(vectorProp); ok {
			expr := cloneExpr(vp.expr)
			if err := resolveExprParams(&expr, params); err != nil {
				return err
			}
			val, err := evalExpr(&expr, nil)
			if err != nil {
				return err
			}
			if val == nil {
				delete(props, k)
			} else {
				props[k] = val
			}
		} else if ref, ok := v.(paramRef); ok {
			val, err := paramValue(string(ref), params)
			if err != nil {
				return err
			}
			props[k] = val
		}
	}
	return nil
}

func resolveSetParams(items []SetItem, params binding) error {
	for i := range items {
		if err := resolveExprParams(&items[i].Value, params); err != nil {
			return err
		}
	}
	return nil
}

func resolveReturnParams(rc *ReturnClause, params binding) error {
	if rc == nil {
		return nil
	}
	for i := range rc.Items {
		if err := resolveExprParams(&rc.Items[i].Expr, params); err != nil {
			return err
		}
	}
	return nil
}

// resolveRowCounts binds SKIP $n and LIMIT $n. zeroLimit reports that $n of
// LIMIT is 0, which the caller must record: Limit 0 alone means "no limit".
func resolveRowCounts(skip *int, skipParam *string, limit *int, limitParam *string, params binding) (zeroLimit bool, err error) {
	bind := func(clause string, n *int, name *string) error {
		if *name == "" {
			return nil
		}
		val, err := paramValue(*name, params)
		if err != nil {
			return err
		}
		i, ok := val.(int64)
		if !ok || i < 0 || i > math.MaxInt32 {
			return fmt.Errorf("cypher exec: %s $%s must be an integer >= 0, got %v", clause, *name, val)
		}
		*n, *name = int(i), ""
		return nil
	}
	if err := bind("SKIP", skip, skipParam); err != nil {
		return false, err
	}
	if *limitParam == "" {
		return false, nil
	}
	if err := bind("LIMIT", limit, limitParam); err != nil {
		return false, err
	}
	return *limit == 0, nil
}

// resolveExprParams recursively resolves $param references in an expression tree.
func resolveExprParams(expr *Expression, params binding) error {
	if expr == nil {
		return nil
	}

	switch expr.Kind {
	case ExprParam:
		val, err := paramValue(expr.ParamName, params)
		if err != nil {
			return err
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
		if isVectorFunc(expr.FuncName) {
			return bindVectorFunc(expr, params.db)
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
