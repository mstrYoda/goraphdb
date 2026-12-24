package graphdb

import (
	"context"
	"strings"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
)

// tryExecGroupedSingleHopLimit handles the common aggregation shape
//
//	MATCH (p:Label)-[:REL]->(f)
//	WITH p, count(f) AS deg WHERE deg >= k
//	RETURN p.name LIMIT n
//
// by scanning start nodes through their label index and walking adjacency
// directly. Because each start node's edges are grouped contiguously, an
// outer LIMIT with no ORDER BY lets execution stop as soon as enough complete
// groups pass the WITH filter. This avoids scanning every edge of the graph
// and materializing all group rows for queries like the with_agg benchmark.
func (db *DB) tryExecGroupedSingleHopLimit(ctx context.Context, q *CypherQuery) (*CypherResult, bool, error) {
	if db == nil || len(db.shards) != 1 {
		return nil, false, nil
	}
	if q == nil || q.OptionalMatch != nil || q.Unwind != nil || len(q.ExtraMatches) > 0 ||
		len(q.ExtraWiths) > 0 || q.UnionNext != nil ||
		len(q.Match.Parts) > 0 || q.Where != nil || q.With == nil || q.Limit <= 0 ||
		q.Return.Distinct || len(q.OrderBy) > 0 || orderItemsHaveAggregate(q.OrderBy) ||
		itemsHaveAggregate(q.Return.Items) {
		return nil, false, nil
	}
	pat := q.Match.Pattern
	if len(pat.Nodes) != 2 || len(pat.Rels) != 1 {
		return nil, false, nil
	}
	aPat, rel, bPat := pat.Nodes[0], pat.Rels[0], pat.Nodes[1]
	if rel.VarLength || rel.Label == "" || len(rel.Props) > 0 || rel.Variable != "" {
		return nil, false, nil
	}
	if rel.Dir != Outgoing && rel.Dir != Incoming {
		return nil, false, nil
	}
	if len(aPat.Labels) != 1 || len(aPat.Props) > 0 || aPat.Variable == "" {
		return nil, false, nil
	}
	if len(bPat.Labels) > 0 || len(bPat.Props) > 0 {
		return nil, false, nil
	}
	aVar := aPat.Variable
	bVar := bPat.Variable

	w := q.With
	if w.Distinct || len(w.OrderBy) > 0 || w.Skip != 0 || w.Limit != 0 || len(w.Items) != 2 {
		return nil, false, nil
	}

	var groupItem, aggItem ReturnItem
	groupFound, aggFound := false, false
	for _, it := range w.Items {
		if it.Expr.Kind == ExprVarRef && it.Expr.Variable == aVar {
			if groupFound {
				return nil, false, nil
			}
			groupItem, groupFound = it, true
			continue
		}
		if it.Expr.Kind == ExprFuncCall && strings.EqualFold(it.Expr.FuncName, "count") && len(it.Expr.Args) == 1 && !it.Expr.FuncDistinct {
			arg := it.Expr.Args[0]
			if arg.Kind == ExprStar ||
				(arg.Kind == ExprVarRef && (arg.Variable == bVar || arg.Variable == aVar)) {
				if aggFound {
					return nil, false, nil
				}
				aggItem, aggFound = it, true
				continue
			}
		}
		return nil, false, nil
	}
	if !groupFound || !aggFound {
		return nil, false, nil
	}

	groupCol := returnItemName(groupItem)
	aggCol := returnItemName(aggItem)
	if w.Where != nil && exprMentionsVarOrProp(w.Where, aVar, groupCol) {
		// The filter observes the start node's properties/identity, which
		// would require decoding every candidate start node.
		return nil, false, nil
	}

	// The outer projection must observe only projected WITH values; compute
	// which properties of the group node need decoding for the final rows.
	rest := *q
	rest.With = nil
	rest.Where = nil
	outerUsage := analyzeVarUsage(&rest, aVar)
	groupProjectProps := projectedPropsFor(outerUsage, nil)

	needed := q.Skip + q.Limit
	type groupedRow struct {
		node  *Node
		count int64
	}
	groups := make([]groupedRow, 0, needed)
	whereRow := make(map[string]any, 2)

	prefix := encodeLabelIndexPrefix(aPat.Labels[0])
	done := false
	for _, s := range db.shards {
		if done {
			break
		}
		err := s.view(func(tx *bolt.Tx) error {
			idxBucket := tx.Bucket(bucketIdxNodeLabel)
			nodeBucket := tx.Bucket(bucketNodes)
			if idxBucket == nil || nodeBucket == nil {
				return nil
			}
			var nodeKey [8]byte
			var iterations uint64
			c := idxBucket.Cursor()
			for k, _ := c.Seek(prefix); k != nil && hasPrefix(k, prefix); k, _ = c.Next() {
				if ctx != nil && iterations&0x3ff == 0 {
					if err := ctx.Err(); err != nil {
						return errContextDone
					}
				}
				iterations++
				nodeIDBytes := k[len(prefix):]
				if len(nodeIDBytes) < 8 {
					continue
				}
				startID := decodeNodeID(nodeIDBytes)

				var count int64
				forEachAdjEdgeTx(tx, startID, rel.Dir, func(_ EdgeID, from, to NodeID, label []byte) bool {
					if !labelBytesEqualFold(label, rel.Label) {
						return true
					}
					var targetID NodeID
					switch rel.Dir {
					case Outgoing:
						targetID = to
					case Incoming:
						targetID = from
					default:
						if from == startID {
							targetID = to
						} else {
							targetID = from
						}
					}
					// Mirrors single-hop MATCH semantics: rows with a missing
					// target node are skipped.
					if nodeBucket.Get(putNodeID(nodeKey[:], targetID)) == nil {
						return true
					}
					count++
					return true
				})
				if count == 0 {
					continue // MATCH yields no row for a zero-degree start node
				}
				if w.Where != nil {
					whereRow[groupCol] = nil
					whereRow[aggCol] = count
					ok, err := evalBool(w.Where, whereRow)
					if err != nil {
						return err
					}
					if !ok {
						continue
					}
				}
				// Decode only qualifying groups; at most skip+limit groups are
				// ever decoded because execution stops as soon as they are found.
				node, err := getNodeInTxProjected(tx, startID, true, outerUsage.needsLabels, groupProjectProps)
				if err != nil {
					continue
				}
				groups = append(groups, groupedRow{node: node, count: count})
				if len(groups) >= needed {
					done = true
					return nil
				}
			}
			return nil
		})
		if err != nil {
			if err == errContextDone && ctx != nil {
				return nil, true, ctx.Err()
			}
			return nil, true, err
		}
	}

	rows := make([]map[string]any, len(groups))
	for i, g := range groups {
		rows[i] = map[string]any{
			groupCol: g.node,
			aggCol:   g.count,
		}
	}
	res, err := db.projectQueryRows(&rest, rows)
	if err != nil {
		return nil, true, err
	}
	return res, true, nil
}

// exprMentionsVarOrProp reports whether e references name as a variable or
// property-access object, or accesses a property through a projected column.
func exprMentionsVarOrProp(e *Expression, varName, colName string) bool {
	if e == nil {
		return false
	}
	switch e.Kind {
	case ExprVarRef:
		return e.Variable == varName || e.Variable == colName
	case ExprPropAccess:
		return e.Object == varName || e.Object == colName
	case ExprFuncCall:
		for i := range e.Args {
			if exprMentionsVarOrProp(&e.Args[i], varName, colName) {
				return true
			}
		}
	case ExprComparison:
		return exprMentionsVarOrProp(e.Left, varName, colName) || exprMentionsVarOrProp(e.Right, varName, colName)
	case ExprAnd, ExprOr, ExprList:
		for i := range e.Operands {
			if exprMentionsVarOrProp(&e.Operands[i], varName, colName) {
				return true
			}
		}
	case ExprNot:
		return exprMentionsVarOrProp(e.Inner, varName, colName)
	case ExprCase:
		if exprMentionsVarOrProp(e.CaseOperand, varName, colName) || exprMentionsVarOrProp(e.CaseElse, varName, colName) {
			return true
		}
		for i := range e.CaseWhens {
			if exprMentionsVarOrProp(&e.CaseWhens[i].When, varName, colName) ||
				exprMentionsVarOrProp(&e.CaseWhens[i].Then, varName, colName) {
				return true
			}
		}
	}
	return false
}
