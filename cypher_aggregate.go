package graphdb

import (
	"context"
	"fmt"
	"sort"
	"strings"
)

// isCountCall reports whether an expression is a COUNT(...) function call.
func isCountCall(e Expression) bool {
	return e.Kind == ExprFuncCall && strings.EqualFold(e.FuncName, "count") && len(e.Args) == 1
}

// hasAggregate reports whether any RETURN item is a supported aggregate call.
func hasAggregate(items []ReturnItem) bool {
	for _, it := range items {
		if isCountCall(it.Expr) {
			return true
		}
	}
	return false
}

// executeAggregateQuery evaluates a RETURN clause containing COUNT(expr). Non-aggregate RETURN
// items form the grouping key; COUNT(expr) counts non-null values of expr per group. Only COUNT
// is supported - no SUM/AVG/MIN/MAX, no explicit GROUP BY, no COUNT(*).
func (db *DB) executeAggregateQuery(ctx context.Context, q *CypherQuery) (*CypherResult, error) {
	type aggInfo struct {
		origIndex int    // index into q.Return.Items
		rawCol    string // column name in the raw (pre-aggregation) result
		outCol    string // column name in the final output
	}

	rawQ := *q
	rawQ.OrderBy = nil
	rawQ.Limit = 0
	rawQ.Skip = 0

	rawItems := make([]ReturnItem, len(q.Return.Items))
	var groupCols []string // raw/output column names used as the grouping key, in RETURN order
	var aggs []aggInfo

	for i, it := range q.Return.Items {
		outCol := returnItemName(it)
		if isCountCall(it.Expr) {
			innerExpr := it.Expr.Args[0]
			rawItems[i] = ReturnItem{Expr: innerExpr}
			aggs = append(aggs, aggInfo{origIndex: i, rawCol: exprName(innerExpr), outCol: outCol})
			continue
		}
		rawItems[i] = it
		groupCols = append(groupCols, outCol)
	}
	rawQ.Return = ReturnClause{Items: rawItems}

	rawResult, err := db.executeCypherNormal(ctx, &rawQ)
	if err != nil {
		return nil, fmt.Errorf("cypher exec: aggregate subquery: %w", err)
	}

	type group struct {
		keyValues map[string]any
		counts    map[string]int
	}
	groups := map[string]*group{}
	var order []string // preserves first-seen group order

	for _, row := range rawResult.Rows {
		var keyParts []string
		keyValues := map[string]any{}
		for _, col := range groupCols {
			v := row[col]
			keyValues[col] = v
			keyParts = append(keyParts, fmt.Sprintf("%v", v))
		}
		key := strings.Join(keyParts, "\x1f")

		g, ok := groups[key]
		if !ok {
			g = &group{keyValues: keyValues, counts: map[string]int{}}
			groups[key] = g
			order = append(order, key)
		}
		for _, a := range aggs {
			if row[a.rawCol] != nil {
				g.counts[a.outCol]++
			}
		}
	}

	// COUNT() with no grouping columns over zero matches still yields one row (count 0),
	// matching standard Cypher aggregate-without-GROUP-BY semantics.
	if len(groupCols) == 0 && len(order) == 0 {
		key := ""
		groups[key] = &group{keyValues: map[string]any{}, counts: map[string]int{}}
		order = append(order, key)
	}

	columns := make([]string, len(q.Return.Items))
	for i, it := range q.Return.Items {
		columns[i] = returnItemName(it)
	}

	rows := make([]map[string]any, 0, len(order))
	for _, key := range order {
		g := groups[key]
		row := map[string]any{}
		for i, it := range q.Return.Items {
			col := columns[i]
			if isCountCall(it.Expr) {
				row[col] = int64(g.counts[col])
			} else {
				row[col] = g.keyValues[col]
			}
		}
		rows = append(rows, row)
	}

	if len(q.OrderBy) > 0 {
		sort.SliceStable(rows, func(i, j int) bool {
			for _, oi := range q.OrderBy {
				col := exprName(oi.Expr)
				cmp := compareValues(rows[i][col], rows[j][col])
				if cmp == 0 {
					continue
				}
				if oi.Desc {
					return cmp > 0
				}
				return cmp < 0
			}
			return false
		})
	}

	if q.Skip > 0 {
		if q.Skip >= len(rows) {
			rows = nil
		} else {
			rows = rows[q.Skip:]
		}
	}
	if q.Limit > 0 && q.Limit < len(rows) {
		rows = rows[:q.Limit]
	}

	return &CypherResult{Columns: columns, Rows: rows}, nil
}
