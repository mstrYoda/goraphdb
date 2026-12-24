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
	if q.OptionalMatch != nil {
		mc := cloneMatchClause(*q.OptionalMatch)
		out.OptionalMatch = &mc
	}
	out.OptionalWhere = cloneExprPtr(q.OptionalWhere)
	out.Set = cloneSetItems(q.Set)
	if q.Delete != nil {
		out.Delete = append([]string(nil), q.Delete...)
	}
	if q.With != nil {
		out.With = cloneWithClause(q.With)
	}
	if len(q.ExtraWiths) > 0 {
		out.ExtraWiths = make([]*WithClause, len(q.ExtraWiths))
		for i, w := range q.ExtraWiths {
			out.ExtraWiths[i] = cloneWithClause(w)
		}
	}
	if q.UnionNext != nil {
		out.UnionNext = cloneCypherQuery(q.UnionNext)
	}
	if q.Unwind != nil {
		u := *q.Unwind
		u.Expr = cloneExpr(q.Unwind.Expr)
		out.Unwind = &u
	}
	if q.ExtraMatches != nil {
		out.ExtraMatches = make([]MatchStage, len(q.ExtraMatches))
		for i, st := range q.ExtraMatches {
			out.ExtraMatches[i] = MatchStage{Match: cloneMatchClause(st.Match), Where: cloneExprPtr(st.Where)}
		}
	}
	out.Return = cloneReturnClause(q.Return)
	if q.OrderBy != nil {
		out.OrderBy = make([]OrderItem, len(q.OrderBy))
		for i, oi := range q.OrderBy {
			out.OrderBy[i] = OrderItem{Expr: cloneExpr(oi.Expr), Desc: oi.Desc}
		}
	}
	return &out
}

func cloneCypherWrite(w *CypherWrite) *CypherWrite {
	out := *w
	out.Match = cloneCypherQuery(w.Match)
	out.Creates = make([]CreatePattern, len(w.Creates))
	for i, cp := range w.Creates {
		out.Creates[i] = CreatePattern(clonePattern(Pattern(cp)))
	}
	out.Return = cloneReturnPtr(w.Return)
	return &out
}

func cloneCypherMerge(m *CypherMerge) *CypherMerge {
	out := *m
	out.Match = cloneCypherQuery(m.Match)
	out.Pattern.Props = clonePropsMap(m.Pattern.Props)
	if m.Relationship != nil {
		r := *m.Relationship
		r.From.Props = clonePropsMap(r.From.Props)
		r.Rel.Props = clonePropsMap(r.Rel.Props)
		r.To.Props = clonePropsMap(r.To.Props)
		out.Relationship = &r
	}
	out.OnCreateSet = cloneSetItems(m.OnCreateSet)
	out.OnMatchSet = cloneSetItems(m.OnMatchSet)
	out.Return = cloneReturnPtr(m.Return)
	return &out
}

func cloneSetItems(items []SetItem) []SetItem {
	if items == nil {
		return nil
	}
	out := make([]SetItem, len(items))
	for i, si := range items {
		out[i] = si
		out[i].Value = cloneExpr(si.Value)
	}
	return out
}

func cloneReturnPtr(rc *ReturnClause) *ReturnClause {
	if rc == nil {
		return nil
	}
	out := cloneReturnClause(*rc)
	return &out
}

func cloneWithClause(src *WithClause) *WithClause {
	if src == nil {
		return nil
	}
	w := *src
	w.Items = make([]ReturnItem, len(src.Items))
	for i, ri := range src.Items {
		w.Items[i] = ReturnItem{Expr: cloneExpr(ri.Expr), Alias: ri.Alias, columnName: ri.columnName}
	}
	w.Where = cloneExprPtr(src.Where)
	if src.OrderBy != nil {
		w.OrderBy = make([]OrderItem, len(src.OrderBy))
		for i, oi := range src.OrderBy {
			w.OrderBy[i] = OrderItem{Expr: cloneExpr(oi.Expr), Desc: oi.Desc}
		}
	}
	return &w
}

func cloneMatchClause(mc MatchClause) MatchClause {
	out := MatchClause{Pattern: clonePattern(mc.Pattern)}
	if mc.Parts != nil {
		out.Parts = make([]MatchPart, len(mc.Parts))
		for i, part := range mc.Parts {
			out.Parts[i] = MatchPart{
				Pattern:        clonePattern(part.Pattern),
				PathVar:        part.PathVar,
				IsShortestPath: part.IsShortestPath,
			}
		}
	}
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
