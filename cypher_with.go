package graphdb

import (
	"context"
	"fmt"
	"strings"
)

// executeCypherWith runs the narrow two-stage "rank then expand" WITH shape.
// Stage 1 delegates entirely to the existing aggregate machinery
// (executeAggregateQuery, via executeCypherNormal) to rank and limit.
// Stage 2 expands only the surviving stage-1 bindings' neighborhood, instead
// of a fresh label/property scan — it composes the same low-level primitives
// execSingleHopMatch already uses (getEdgesForNode, getNode, matchProps,
// evalBool, evalExpr) rather than modifying that strategy.
func (db *DB) executeCypherWith(ctx context.Context, q *CypherWithQuery) (*CypherResult, error) {
	aVar := q.Stage2Match.Pattern.Nodes[0].Variable
	rel := q.Stage2Match.Pattern.Rels[0]
	bPat := q.Stage2Match.Pattern.Nodes[1]
	bVar := bPat.Variable
	if bVar == "" {
		bVar = "_b"
	}
	rVar := rel.Variable

	// Stage 1: rank + limit via the existing aggregate machinery.
	stage1 := &CypherQuery{
		Match: q.Stage1Match,
		Where: q.Stage1Where,
		Return: ReturnClause{Items: []ReturnItem{
			{Expr: varRefExpr(q.With.CarryVar)},
			{Expr: funcCallExpr("count", q.With.CountArg), Alias: q.With.CountAlias},
		}},
		OrderBy: q.With.OrderBy,
		Limit:   q.With.Limit,
	}
	stage1Result, err := db.executeCypherNormal(ctx, stage1)
	if err != nil {
		return nil, fmt.Errorf("cypher exec: WITH stage 1: %w", err)
	}

	// Stage 2: expand each surviving binding's neighborhood, in ranked order.
	var rows []map[string]any
	for _, srow := range stage1Result.Rows {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		aNode, ok := srow[q.With.CarryVar].(*Node)
		if !ok || aNode == nil {
			continue
		}

		edges, err := db.getEdgesForNode(aNode.ID, rel.Dir)
		if err != nil {
			return nil, fmt.Errorf("cypher exec: WITH stage 2: %w", err)
		}

		for _, e := range edges {
			if rel.Label != "" && !strings.EqualFold(e.Label, rel.Label) {
				continue
			}

			targetID := e.To
			if rel.Dir == Incoming {
				targetID = e.From
			}
			bNode, err := db.getNode(targetID)
			if err != nil {
				continue
			}
			if !matchProps(bNode.Props, bPat.Props) {
				continue
			}

			bindings := map[string]any{aVar: aNode, bVar: bNode}
			if rVar != "" {
				bindings[rVar] = e
			}
			// Carry stage-1's grouping/aggregate values (e.g. the COUNT alias)
			// into stage-2 bindings so WHERE/RETURN can reference them by name.
			for k, v := range srow {
				if k == q.With.CarryVar {
					continue
				}
				bindings[k] = v
			}

			if q.Stage2Where != nil {
				ok, err := evalBool(q.Stage2Where, bindings)
				if err != nil {
					return nil, err
				}
				if !ok {
					continue
				}
			}

			row := make(map[string]any)
			for _, item := range q.Return.Items {
				val, err := evalExpr(&item.Expr, bindings)
				if err != nil {
					return nil, err
				}
				row[returnItemName(item)] = val
			}
			rows = append(rows, row)

			if err := db.governor.checkRowCount(len(rows)); err != nil {
				return nil, ErrResultTooLarge
			}
		}
	}

	columns := make([]string, len(q.Return.Items))
	for i, item := range q.Return.Items {
		columns[i] = returnItemName(item)
	}
	result := &CypherResult{Columns: columns, Rows: rows}

	if len(q.OrderBy) > 0 {
		sortRows(result.Rows, q.OrderBy)
	}
	if q.Skip > 0 {
		if q.Skip >= len(result.Rows) {
			result.Rows = nil
		} else {
			result.Rows = result.Rows[q.Skip:]
		}
	}
	if q.Limit > 0 && len(result.Rows) > q.Limit {
		result.Rows = result.Rows[:q.Limit]
	}

	return result, nil
}
