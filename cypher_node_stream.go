package graphdb

import "strings"

// nodeStreamProjector streams matched nodes directly into aggregation or
// DISTINCT projection without materializing all matching nodes and binding
// maps. Used by execNodeMatch's label/full scan paths when a row pipeline is
// needed.
type nodeStreamProjector struct {
	db           *DB
	q            *CypherQuery
	varName      string
	builder      *streamingAggBuilder
	cols         []string
	with         *WithClause
	restQ        *CypherQuery
	row          map[string]any
	count        int
	distinct     bool
	seen         map[string]bool
	keyBuf       strings.Builder
	projRows     []projectedRow
	needBindings bool
	// fastDistinct is enabled for a single variable/property DISTINCT item.
	fastDistinct    bool
	fastDistinctIdx int
	fastSeen        map[fastGroupKey]bool
	// simple streams a plain (non-aggregate, non-distinct, non-ordered)
	// single-node RETURN directly into result rows, allowing the scanner to
	// reuse one Node/Props map across candidates.
	simple         bool
	simpleRows     []map[string]any
	simpleBindings map[string]any
}

func (db *DB) newNodeStreamProjector(q *CypherQuery, varName string) (*nodeStreamProjector, bool) {
	if q.Unwind != nil {
		return nil, false
	}
	if q.With != nil {
		w := q.With
		if !(itemsHaveAggregate(w.Items) || orderItemsHaveAggregate(w.OrderBy)) ||
			!canStreamAggregates(w.Items, w.OrderBy) {
			return nil, false
		}
		cols := make([]string, len(w.Items))
		for i := range w.Items {
			cols[i] = returnItemName(w.Items[i])
		}
		rest := *q
		rest.With = nil
		return &nodeStreamProjector{
			db:      db,
			q:       q,
			varName: varName,
			builder: newStreamingAggBuilder(w.Items, cols, w.OrderBy),
			cols:    cols,
			with:    w,
			restQ:   &rest,
			row:     make(map[string]any, 1),
		}, true
	}
	if (itemsHaveAggregate(q.Return.Items) || orderItemsHaveAggregate(q.OrderBy)) &&
		canStreamAggregates(q.Return.Items, q.OrderBy) {
		cols := make([]string, len(q.Return.Items))
		for i := range q.Return.Items {
			cols[i] = returnItemName(q.Return.Items[i])
		}
		return &nodeStreamProjector{
			db:      db,
			q:       q,
			varName: varName,
			builder: newStreamingAggBuilder(q.Return.Items, cols, q.OrderBy),
			cols:    cols,
			row:     make(map[string]any, 1),
		}, true
	}
	if q.With == nil && q.Return.Distinct && !itemsHaveAggregate(q.Return.Items) && !orderItemsHaveAggregate(q.OrderBy) {
		cols := make([]string, len(q.Return.Items))
		for i := range q.Return.Items {
			cols[i] = returnItemName(q.Return.Items[i])
		}
		p := &nodeStreamProjector{
			db:           db,
			q:            q,
			varName:      varName,
			cols:         cols,
			row:          make(map[string]any, 1),
			distinct:     true,
			seen:         make(map[string]bool),
			needBindings: orderByNeedsBindings(q.Return.Items, cols, q.OrderBy),
		}
		if len(q.Return.Items) == 1 {
			k := q.Return.Items[0].Expr.Kind
			if k == ExprVarRef || k == ExprPropAccess {
				p.fastDistinct = true
				p.fastSeen = make(map[fastGroupKey]bool)
			}
		}
		return p, true
	}
	if q.With == nil && !q.Return.Distinct && !itemsHaveAggregate(q.Return.Items) &&
		!orderItemsHaveAggregate(q.OrderBy) && len(q.OrderBy) == 0 && !q.hasRowPipeline() {
		cols := make([]string, len(q.Return.Items))
		for i := range q.Return.Items {
			cols[i] = returnItemName(q.Return.Items[i])
		}
		capHint := 16
		if q.Limit > 0 {
			if n := q.Limit + q.Skip; n > 0 && n <= 1024 {
				capHint = n
			}
		}
		return &nodeStreamProjector{
			db:         db,
			q:          q,
			varName:    varName,
			cols:       cols,
			simple:     true,
			simpleRows: make([]map[string]any, 0, capHint),
		}, true
	}
	return nil, false
}

func (p *nodeStreamProjector) add(n *Node) error {
	if p.simple {
		row := make(map[string]any, len(p.cols))
		for i := range p.q.Return.Items {
			item := &p.q.Return.Items[i]
			if val, ok, err := evalNodeExprFast(&item.Expr, p.varName, n); ok {
				if err != nil {
					return err
				}
				row[p.cols[i]] = val
				continue
			}
			if p.simpleBindings == nil {
				p.simpleBindings = make(map[string]any, 1)
			}
			p.simpleBindings[p.varName] = n
			val, err := evalExpr(&item.Expr, p.simpleBindings)
			if err != nil {
				return err
			}
			row[p.cols[i]] = val
		}
		p.simpleRows = append(p.simpleRows, row)
		p.count++
		return nil
	}
	p.row[p.varName] = n
	if !p.distinct {
		if err := p.builder.addRow(p.row); err != nil {
			return err
		}
		p.count++
		return nil
	}
	if p.fastDistinct {
		v, err := evalExpr(&p.q.Return.Items[p.fastDistinctIdx].Expr, p.row)
		if err != nil {
			return err
		}
		if fk, ok := fastGroupKeyValue(v); ok {
			if p.fastSeen[fk] {
				p.count++
				return nil
			}
			p.fastSeen[fk] = true
			row := make(map[string]any, len(p.cols))
			row[p.cols[0]] = v
			var bindings map[string]any
			if p.needBindings {
				bindings = copyBindings(p.row)
			}
			p.projRows = append(p.projRows, projectedRow{row: row, bindings: bindings})
			p.count++
			return nil
		}
	}
	p.keyBuf.Reset()
	for i := range p.q.Return.Items {
		v, err := evalExpr(&p.q.Return.Items[i].Expr, p.row)
		if err != nil {
			return err
		}
		valueGroupKey(v, &p.keyBuf)
	}
	key := p.keyBuf.String()
	if p.seen[key] {
		p.count++
		return nil
	}
	p.seen[key] = true
	row := make(map[string]any, len(p.cols))
	for i := range p.q.Return.Items {
		v, err := evalExpr(&p.q.Return.Items[i].Expr, p.row)
		if err != nil {
			return err
		}
		row[p.cols[i]] = v
	}
	var bindings map[string]any
	if p.needBindings {
		bindings = copyBindings(p.row)
	}
	p.projRows = append(p.projRows, projectedRow{row: row, bindings: bindings})
	p.count++
	return nil
}

// canReuseNode reports whether add(n) consumes n synchronously without
// retaining the Node pointer (so the scanner may reuse one Node/map).
func (p *nodeStreamProjector) canReuseNode() bool {
	if p.simple {
		return !varNeedsWholeNode(p.q, p.varName)
	}
	if p.distinct {
		return p.fastDistinct && len(p.q.Return.Items) == 1 &&
			p.q.Return.Items[0].Expr.Kind == ExprPropAccess && !p.needBindings
	}
	if p.builder != nil {
		return p.builder.canDiscardRows()
	}
	return false
}

// merge folds another partition's projector into p, preserving worker order.
func (p *nodeStreamProjector) merge(other *nodeStreamProjector) error {
	if other == nil {
		return nil
	}
	if p.simple || other.simple {
		return errContextDone
	}
	if p.distinct {
		if !p.fastDistinct || !other.fastDistinct {
			return errContextDone
		}
		for _, pr := range other.projRows {
			v := pr.row[p.cols[0]]
			if fk, ok := fastGroupKeyValue(v); ok {
				if p.fastSeen[fk] {
					continue
				}
				p.fastSeen[fk] = true
				p.projRows = append(p.projRows, pr)
				continue
			}
			var sb strings.Builder
			valueGroupKey(v, &sb)
			key := sb.String()
			if p.seen[key] {
				continue
			}
			p.seen[key] = true
			p.projRows = append(p.projRows, pr)
		}
		p.count += other.count
		return nil
	}
	if p.builder != nil && other.builder != nil {
		if err := p.builder.merge(other.builder); err != nil {
			return err
		}
		p.count += other.count
		return nil
	}
	return errContextDone
}

func (p *nodeStreamProjector) finish() (*CypherResult, error) {
	if p.simple {
		rows := p.simpleRows
		if p.q.Skip > 0 {
			if p.q.Skip >= len(rows) {
				rows = nil
			} else {
				rows = rows[p.q.Skip:]
			}
		}
		if p.q.Limit > 0 && len(rows) > p.q.Limit {
			rows = rows[:p.q.Limit]
		}
		return &CypherResult{Columns: p.cols, Rows: rows}, nil
	}
	if p.distinct {
		rows, err := finalizeProjectedRows(p.projRows, p.cols, false, nil, p.q.OrderBy, p.q.Skip, p.q.Limit)
		if err != nil {
			return nil, err
		}
		return &CypherResult{Columns: p.cols, Rows: rows}, nil
	}
	proj, err := p.builder.finish()
	if err != nil {
		return nil, err
	}
	if p.with != nil {
		w := p.with
		rows, err := finalizeProjectedRows(proj, p.cols, w.Distinct, w.Where, w.OrderBy, w.Skip, w.Limit)
		if err != nil {
			return nil, err
		}
		return p.db.projectQueryRows(p.restQ, rows)
	}
	q := p.q
	rows, err := finalizeProjectedRows(proj, p.cols, q.Return.Distinct, nil, q.OrderBy, q.Skip, q.Limit)
	if err != nil {
		return nil, err
	}
	return &CypherResult{Columns: p.cols, Rows: rows}, nil
}
