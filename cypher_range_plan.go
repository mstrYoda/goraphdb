package graphdb

import (
	"bytes"
	"context"
	"errors"
	"slices"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
	"github.com/vmihailenco/msgpack/v5"
)

// whereRange holds conjunctive range bounds extracted from a WHERE clause for
// one variable/property pair.
type whereRange struct {
	prop              string
	low, high         any
	hasLow, hasHigh   bool
	lowIncl, highIncl bool
}

func flipCompOp(op CompOp) CompOp {
	switch op {
	case OpLt:
		return OpGt
	case OpGt:
		return OpLt
	case OpLte:
		return OpGte
	case OpGte:
		return OpLte
	case OpEq:
		return OpEq
	case OpNeq:
		return OpNeq
	}
	return op
}

// extractWhereRanges derives per-property conjunctive range bounds from a
// top-level AND WHERE clause. Only comparisons of the form var.prop OP literal
// (or the reversed literal OP var.prop) are considered. Other conjuncts are
// ignored because the full WHERE is re-evaluated on index candidates, so the
// extracted bounds are a necessary-condition prefilter.
func extractWhereRanges(where *Expression, varName string) []whereRange {
	if where == nil {
		return nil
	}

	bounds := make(map[string]*whereRange)
	var order []string

	var walk func(e *Expression)
	walk = func(e *Expression) {
		if e == nil {
			return
		}
		switch e.Kind {
		case ExprAnd:
			for i := range e.Operands {
				walk(&e.Operands[i])
			}
		case ExprComparison:
			if e.Op != OpGt && e.Op != OpGte && e.Op != OpLt && e.Op != OpLte {
				return
			}
			var prop string
			var val any
			op := e.Op
			if e.Left != nil && e.Left.Kind == ExprPropAccess && e.Left.Object == varName &&
				e.Right != nil && e.Right.Kind == ExprLiteral {
				prop = e.Left.Property
				val = e.Right.LitValue
			} else if e.Right != nil && e.Right.Kind == ExprPropAccess && e.Right.Object == varName &&
				e.Left != nil && e.Left.Kind == ExprLiteral {
				prop = e.Right.Property
				val = e.Left.LitValue
				op = flipCompOp(op)
			} else {
				return
			}
			if prop == "" || val == nil {
				return
			}
			if _, ok := encodeRangeValue(val); !ok {
				return
			}

			rp := bounds[prop]
			if rp == nil {
				rp = &whereRange{prop: prop}
				bounds[prop] = rp
				order = append(order, prop)
			}
			switch op {
			case OpGt, OpGte:
				incl := op == OpGte
				if !rp.hasLow {
					rp.low, rp.hasLow, rp.lowIncl = val, true, incl
				} else {
					cmp := compareValues(val, rp.low)
					if cmp > 0 {
						rp.low, rp.lowIncl = val, incl
					} else if cmp == 0 {
						rp.lowIncl = rp.lowIncl && incl
					}
				}
			case OpLt, OpLte:
				incl := op == OpLte
				if !rp.hasHigh {
					rp.high, rp.hasHigh, rp.highIncl = val, true, incl
				} else {
					cmp := compareValues(val, rp.high)
					if cmp < 0 {
						rp.high, rp.highIncl = val, incl
					} else if cmp == 0 {
						rp.highIncl = rp.highIncl && incl
					}
				}
			}
		}
	}
	walk(where)

	out := make([]whereRange, 0, len(order))
	for _, prop := range order {
		rp := bounds[prop]
		if rp.hasLow || rp.hasHigh {
			out = append(out, *rp)
		}
	}
	return out
}

// orderByIndexProp reports whether ORDER BY is a single property access on
// varName whose property has an ordered index.
func (db *DB) orderByIndexProp(q *CypherQuery, varName string) (prop string, desc bool, ok bool) {
	if q.hasRowPipeline() || len(q.OrderBy) != 1 {
		return "", false, false
	}
	e := &q.OrderBy[0].Expr
	if e.Kind != ExprPropAccess || e.Object != varName || e.Property == "" {
		return "", false, false
	}
	if !db.HasRangeIndex(e.Property) {
		return "", false, false
	}
	return e.Property, q.OrderBy[0].Desc, true
}

func nodeMatchesFilters(n *Node, nodePat NodePattern, where *Expression, varName string) (bool, error) {
	if !matchLabels(n.Labels, nodePat.Labels) {
		return false, nil
	}
	if !matchProps(n.Props, nodePat.Props) {
		return false, nil
	}
	if where != nil {
		bindings := map[string]any{varName: n}
		ok, err := evalBool(where, bindings)
		if err != nil {
			return false, err
		}
		if !ok {
			return false, nil
		}
	}
	return true, nil
}

// execNodeMatchByRange resolves MATCH (n) WHERE n.prop >= low AND ... using
// the ordered property index, filtering labels/inline props/WHERE on the
// decoded candidates.
func (db *DB) execNodeMatchByRange(ctx context.Context, q *CypherQuery, nodePat NodePattern, varName string, rp whereRange) (*CypherResult, error) {
	var low, high any
	if rp.hasLow {
		low = rp.low
	}
	if rp.hasHigh {
		high = rp.high
	}
	// An absent bound is unbounded; inclusivity flags are ignored when nil.
	lowIncl := rp.lowIncl
	if !rp.hasLow {
		lowIncl = true
	}
	highIncl := rp.highIncl
	if !rp.hasHigh {
		highIncl = true
	}

	earlyLimit := 0
	if q.Limit > 0 && len(q.OrderBy) == 0 && !q.hasRowPipeline() {
		earlyLimit = q.Limit + q.Skip
	}
	var nodes []*Node

	err := db.scanRangeIndexShards(ctx, db.shards, rp.prop, low, high, lowIncl, highIncl, true, false, func(n *Node) error {
		ok, err := nodeMatchesFilters(n, nodePat, q.Where, varName)
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
		nodes = append(nodes, n)
		if earlyLimit > 0 && len(nodes) >= earlyLimit {
			return errLimitReached
		}
		if err := db.governor.checkRowCount(len(nodes)); err != nil {
			return errRowLimitReached
		}
		return nil
	})
	if errors.Is(err, errRowLimitReached) {
		return nil, ErrResultTooLarge
	}
	if err != nil && !errors.Is(err, errLimitReached) {
		return nil, err
	}
	return db.projectResults(q, nodes, nil, varName, "")
}

// execNodeMatchByOrderedIndex streams ORDER BY an indexed property in index
// order. Each shard yields at most limit matching nodes; projectResults then
// applies the final top-k across shards. On a single shard this stops after
// limit rows without materializing the label.
func (db *DB) execNodeMatchByOrderedIndex(ctx context.Context, q *CypherQuery, nodePat NodePattern, varName, prop string, desc bool) (res *CypherResult, handled bool, err error) {
	scanLimit := 0
	if q.Limit > 0 {
		scanLimit = q.Limit + q.Skip
	}
	var nodes []*Node
	for _, s := range db.shards {
		shardCount := 0
		complete, err := s.scanOrdered(ctx, prop, desc, func(n *Node) error {
			ok, err := nodeMatchesFilters(n, nodePat, q.Where, varName)
			if err != nil || !ok {
				return err
			}
			nodes = append(nodes, n)
			shardCount++
			if scanLimit > 0 && shardCount >= scanLimit {
				return errLimitReached
			}
			return db.governor.checkRowCount(len(nodes))
		})
		if err != nil {
			return nil, true, err
		}
		if !complete {
			return nil, false, nil
		}
	}
	res, err = db.projectResults(q, nodes, nil, varName, "")
	return res, true, err
}

// scanOrdered calls fn for the nodes of the shard in the order of a property
// with an ordered index: strings, booleans, numbers and then nodes without it,
// or the reverse. It reports false, before calling fn, if the property has
// values whose order the index does not know. fn ends the scan with
// errLimitReached.
func (s *shard) scanOrdered(ctx context.Context, prop string, desc bool, fn func(*Node) error) (bool, error) {
	tags := []byte{rangeTypeString, rangeTypeBool, rangeTypeNumber, rangeTypeNil}
	if desc {
		slices.Reverse(tags)
	}
	complete := true
	err := s.view(func(tx *bolt.Tx) error {
		idx := tx.Bucket(bucketIdxRange)
		if idx == nil {
			complete = false
			return nil
		}
		nodes, labelsOf := tx.Bucket(bucketNodes), tx.Bucket(bucketNodeLabels)
		c := idx.Cursor()
		prefix := append(rangeKeyPrefix(prop), 0)
		last := len(prefix) - 1
		prefix[last] = rangeTypeOther
		if k, _ := c.Seek(prefix); k != nil && bytes.HasPrefix(k, prefix) {
			complete = false
			return nil
		}
		for _, tag := range tags {
			prefix[last] = tag
			var k []byte
			if desc {
				prefix[last]++
				if k, _ = c.Seek(prefix); k == nil {
					k, _ = c.Last()
				} else {
					k, _ = c.Prev()
				}
				prefix[last]--
			} else {
				k, _ = c.Seek(prefix)
			}
			for k != nil && bytes.HasPrefix(k, prefix) {
				if err := ctx.Err(); err != nil {
					return err
				}
				if len(k) >= len(prefix)+8 {
					id := decodeNodeID(k[len(k)-8:])
					if data := nodes.Get(encodeNodeID(id)); data != nil {
						props, err := decodeProps(data)
						if err != nil {
							return err
						}
						var labels []string
						if l := labelsOf.Get(encodeNodeID(id)); l != nil {
							if err := msgpack.Unmarshal(l, &labels); err != nil {
								return err
							}
						}
						if err := fn(&Node{ID: id, Labels: labels, Props: props}); err != nil {
							return err
						}
					}
				}
				if desc {
					k, _ = c.Prev()
				} else {
					k, _ = c.Next()
				}
			}
		}
		return nil
	})
	if errors.Is(err, errLimitReached) {
		err = nil
	}
	return complete, err
}
