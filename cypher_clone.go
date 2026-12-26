package graphdb

// cloneCypherQuery returns a deep copy of the parts of a query AST that
// parameter resolution or execution planning may mutate. Cached and prepared
// ASTs stay immutable across concurrent executions with different parameters.
func cloneCypherQuery(q *CypherQuery) *CypherQuery {
	if q == nil {
		return nil
	}
	out := *q
	out.Match = cloneMatchClause(q.Match)
	out.Where = cloneExprPtr(q.Where)
	out.Return = cloneReturnClause(q.Return)
	if q.OrderBy != nil {
		out.OrderBy = make([]OrderItem, len(q.OrderBy))
		for i, oi := range q.OrderBy {
			out.OrderBy[i] = OrderItem{Expr: cloneExpr(oi.Expr), Desc: oi.Desc}
		}
	}
	return &out
}

func cloneMatchClause(mc MatchClause) MatchClause {
	out := MatchClause{Pattern: clonePattern(mc.Pattern)}
	return out
}

func clonePattern(p Pattern) Pattern {
	out := Pattern{}
	if p.Nodes != nil {
		out.Nodes = make([]NodePattern, len(p.Nodes))
		for i, np := range p.Nodes {
			out.Nodes[i] = NodePattern{
				Variable: np.Variable,
				Labels:   append([]string(nil), np.Labels...),
				Props:    clonePropsMap(np.Props),
			}
		}
	}
	if p.Rels != nil {
		out.Rels = make([]RelPattern, len(p.Rels))
		for i, rp := range p.Rels {
			rp2 := rp
			rp2.Props = clonePropsMap(rp.Props)
			out.Rels[i] = rp2
		}
	}
	return out
}

func clonePropsMap(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func cloneReturnClause(rc ReturnClause) ReturnClause {
	out := ReturnClause{Distinct: rc.Distinct}
	if rc.Items != nil {
		out.Items = make([]ReturnItem, len(rc.Items))
		for i, ri := range rc.Items {
			out.Items[i] = ReturnItem{Expr: cloneExpr(ri.Expr), Alias: ri.Alias, columnName: ri.columnName}
		}
	}
	return out
}

func cloneExprPtr(e *Expression) *Expression {
	if e == nil {
		return nil
	}
	c := cloneExpr(*e)
	return &c
}

func cloneExpr(e Expression) Expression {
	out := e
	if e.Args != nil {
		out.Args = make([]Expression, len(e.Args))
		for i := range e.Args {
			out.Args[i] = cloneExpr(e.Args[i])
		}
	}
	out.Left = cloneExprPtr(e.Left)
	out.Right = cloneExprPtr(e.Right)
	if e.Operands != nil {
		out.Operands = make([]Expression, len(e.Operands))
		for i := range e.Operands {
			out.Operands[i] = cloneExpr(e.Operands[i])
		}
	}
	out.Inner = cloneExprPtr(e.Inner)
	if e.CaseOperand != nil {
		op := cloneExpr(*e.CaseOperand)
		out.CaseOperand = &op
	}
	if e.CaseWhens != nil {
		out.CaseWhens = make([]CaseWhen, len(e.CaseWhens))
		for i, cw := range e.CaseWhens {
			out.CaseWhens[i] = CaseWhen{When: cloneExpr(cw.When), Then: cloneExpr(cw.Then)}
		}
	}
	if e.CaseElse != nil {
		els := cloneExpr(*e.CaseElse)
		out.CaseElse = &els
	}
	return out
}
