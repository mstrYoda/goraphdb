package graphdb

import (
	"context"
	"fmt"
	"strings"
)

// executeCypherUnion executes a UNION / UNION ALL chain left-to-right.
// Column names come from the first branch; branches must return the same
// number of columns. Rows are combined positionally so matching aliases work
// even if different branches choose different names.
//
// ORDER BY / SKIP / LIMIT on the final branch apply to the combined result
// (standard Cypher semantics for UNION queries).
func (db *DB) executeCypherUnion(ctx context.Context, q *CypherQuery) (*CypherResult, error) {
	type unionBranch struct {
		q         *CypherQuery
		allToNext bool // true when the edge to the next branch is UNION ALL
	}
	var branches []unionBranch
	for cur := q; cur != nil; cur = cur.UnionNext {
		branches = append(branches, unionBranch{q: cur, allToNext: cur.UnionAll})
	}

	last := branches[len(branches)-1].q
	finalOrder := last.OrderBy
	finalSkip := last.Skip
	finalLimit := last.Limit
	finalZero := last.ZeroLimit

	var cols []string
	var combined []map[string]any

	for i, br := range branches {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		branchQ := *br.q
		branchQ.UnionNext = nil
		branchQ.UnionAll = false
		if i == len(branches)-1 {
			branchQ.OrderBy = nil
			branchQ.Skip = 0
			branchQ.Limit = 0
			branchQ.ZeroLimit = false
		}
		res, err := db.executeCypherNormal(ctx, &branchQ)
		if err != nil {
			return nil, err
		}
		if i == 0 {
			cols = append([]string(nil), res.Columns...)
			for _, row := range res.Rows {
				combined = append(combined, row)
			}
			continue
		}
		if len(res.Columns) != len(cols) {
			return nil, fmt.Errorf("cypher exec: UNION branches returned %d and %d columns", len(cols), len(res.Columns))
		}
		for _, row := range res.Rows {
			combined = append(combined, projectBranchRow(row, res.Columns, cols))
		}
		if !branches[i-1].allToNext {
			combined = dedupeRows(cols, combined)
		}
	}

	if finalZero {
		combined = nil
	} else if len(finalOrder) > 0 || finalSkip > 0 || finalLimit > 0 {
		proj := make([]projectedRow, len(combined))
		for i, row := range combined {
			proj[i] = projectedRow{row: row}
		}
		rows, err := finalizeProjectedRows(proj, cols, false, nil, finalOrder, finalSkip, finalLimit)
		if err != nil {
			return nil, err
		}
		combined = rows
	}
	if combined == nil {
		combined = []map[string]any{}
	}
	if cols == nil {
		cols = []string{}
	}
	return &CypherResult{Columns: cols, Rows: combined}, nil
}

// projectBranchRow maps a branch row onto the first branch's column names.
// When the branch has identical column names the row is returned unchanged.
func projectBranchRow(row map[string]any, srcCols, dstCols []string) map[string]any {
	same := len(srcCols) == len(dstCols)
	if same {
		for i := range srcCols {
			if srcCols[i] != dstCols[i] {
				same = false
				break
			}
		}
	}
	if same {
		return row
	}
	out := make(map[string]any, len(dstCols))
	for i, dst := range dstCols {
		out[dst] = row[srcCols[i]]
	}
	return out
}

func dedupeRows(cols []string, rows []map[string]any) []map[string]any {
	seen := make(map[string]struct{}, len(rows))
	out := rows[:0]
	for _, row := range rows {
		key := rowKey(cols, row)
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, row)
	}
	return out
}

func rowKey(cols []string, row map[string]any) string {
	var sb strings.Builder
	for _, c := range cols {
		valueGroupKey(row[c], &sb)
	}
	return sb.String()
}
