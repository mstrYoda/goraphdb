package graphdb

// patternStreamProjector streams resultRow values directly into a grouped
// aggregate builder, avoiding the intermediate slice of binding maps that
// would otherwise be created for aggregation/WITH queries over traversals.
type patternStreamProjector struct {
	db      *DB
	q       *CypherQuery
	aVar    string
	rVar    string
	bVar    string
	builder *streamingAggBuilder
	cols    []string
	with    *WithClause
	restQ   *CypherQuery
	row     map[string]any
	count   int
}

func (db *DB) newPatternStreamProjector(q *CypherQuery, aVar, rVar, bVar string) (*patternStreamProjector, bool) {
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
		return &patternStreamProjector{
			db:      db,
			q:       q,
			aVar:    aVar,
			rVar:    rVar,
			bVar:    bVar,
			builder: newStreamingAggBuilder(w.Items, cols, w.OrderBy),
			cols:    cols,
			with:    w,
			restQ:   &rest,
			row:     make(map[string]any, 3),
		}, true
	}
	if q.With == nil && (itemsHaveAggregate(q.Return.Items) || orderItemsHaveAggregate(q.OrderBy)) &&
		canStreamAggregates(q.Return.Items, q.OrderBy) {
		cols := make([]string, len(q.Return.Items))
		for i := range q.Return.Items {
			cols[i] = returnItemName(q.Return.Items[i])
		}
		return &patternStreamProjector{
			db:      db,
			q:       q,
			aVar:    aVar,
			rVar:    rVar,
			bVar:    bVar,
			builder: newStreamingAggBuilder(q.Return.Items, cols, q.OrderBy),
			cols:    cols,
			row:     make(map[string]any, 3),
		}, true
	}
	return nil, false
}

func (p *patternStreamProjector) add(rr resultRow) error {
	clear(p.row)
	p.row[p.aVar] = rr.a
	p.row[p.bVar] = rr.b
	if p.rVar != "" && rr.r != nil {
		p.row[p.rVar] = rr.r
	}
	if err := p.builder.addRow(p.row); err != nil {
		return err
	}
	p.count++
	return nil
}

func (p *patternStreamProjector) finish() (*CypherResult, error) {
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
