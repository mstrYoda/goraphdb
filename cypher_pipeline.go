package graphdb

import (
	"fmt"
	"math"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
)

// ---------------------------------------------------------------------------
// Cypher row pipeline: aggregations, grouping, DISTINCT, WITH and UNWIND.
// ---------------------------------------------------------------------------

func isAggregateFunc(name string) bool {
	switch strings.ToLower(name) {
	case "count", "collect", "sum", "min", "max", "avg":
		return true
	}
	return false
}

// exprHasAggregate reports whether e contains an aggregate function call.
func exprHasAggregate(e *Expression) bool {
	if e == nil {
		return false
	}
	switch e.Kind {
	case ExprFuncCall:
		if isAggregateFunc(e.FuncName) {
			return true
		}
		for i := range e.Args {
			if exprHasAggregate(&e.Args[i]) {
				return true
			}
		}
	case ExprComparison:
		return exprHasAggregate(e.Left) || exprHasAggregate(e.Right)
	case ExprAnd, ExprOr, ExprList:
		for i := range e.Operands {
			if exprHasAggregate(&e.Operands[i]) {
				return true
			}
		}
	case ExprNot:
		return exprHasAggregate(e.Inner)
	case ExprCase:
		if exprHasAggregate(e.CaseOperand) || exprHasAggregate(e.CaseElse) {
			return true
		}
		for i := range e.CaseWhens {
			if exprHasAggregate(&e.CaseWhens[i].When) || exprHasAggregate(&e.CaseWhens[i].Then) {
				return true
			}
		}
	}
	return false
}

func itemsHaveAggregate(items []ReturnItem) bool {
	for i := range items {
		if exprHasAggregate(&items[i].Expr) {
			return true
		}
	}
	return false
}

func orderItemsHaveAggregate(orderBy []OrderItem) bool {
	for i := range orderBy {
		if exprHasAggregate(&orderBy[i].Expr) {
			return true
		}
	}
	return false
}

// orderByUsesReturnAlias reports whether an ORDER BY item is a bare variable
// that names a RETURN alias (e.g. RETURN p.name AS name ORDER BY name), which
// must be resolved against the projected row rather than raw bindings.
func (q *CypherQuery) orderByUsesReturnAlias() bool {
	for i := range q.OrderBy {
		if q.OrderBy[i].Expr.Kind != ExprVarRef {
			continue
		}
		name := q.OrderBy[i].Expr.Variable
		for _, ri := range q.Return.Items {
			if ri.Alias != "" && ri.Alias == name {
				return true
			}
		}
	}
	return false
}

// hasRowPipeline reports whether the query needs generic binding projection
// (aggregation, DISTINCT, WITH or UNWIND). Such queries must not apply
// LIMIT early-exit pushdown before projection and grouping.
func (q *CypherQuery) hasRowPipeline() bool {
	if q.With != nil || len(q.ExtraWiths) > 0 || q.Unwind != nil || q.Return.Distinct || q.UnionNext != nil || q.ranked {
		return true
	}
	if itemsHaveAggregate(q.Return.Items) || orderItemsHaveAggregate(q.OrderBy) {
		return true
	}
	return q.orderByUsesReturnAlias()
}

// exprIsConstant reports whether e can be evaluated without any row bindings.
func exprIsConstant(e *Expression) bool {
	if e == nil {
		return true
	}
	switch e.Kind {
	case ExprLiteral, ExprStar:
		return true
	case ExprList:
		for i := range e.Operands {
			if !exprIsConstant(&e.Operands[i]) {
				return false
			}
		}
		return true
	}
	return false
}

// valueGroupKey writes a canonical, collision-safe key fragment for v into sb.
func valueGroupKey(v any, sb *strings.Builder) {
	var s string
	switch x := v.(type) {
	case nil:
		s = "nil"
	case string:
		s = "s:" + x
	case bool:
		s = "b:" + strconv.FormatBool(x)
	case *Node:
		s = "n:" + strconv.FormatUint(uint64(x.ID), 10)
	case *Edge:
		s = "e:" + strconv.FormatUint(uint64(x.ID), 10)
	default:
		if f, ok := toFloat64(v); ok {
			s = "num:" + strconv.FormatFloat(f, 'g', -1, 64)
		} else {
			s = fmt.Sprintf("%T:%v", v, v)
		}
	}
	sb.WriteString(strconv.Itoa(len(s)))
	sb.WriteByte(':')
	sb.WriteString(s)
}

// projectedRow carries a projected result row plus the context needed to
// evaluate ORDER BY expressions (aggregate groups, original bindings).
type projectedRow struct {
	row        map[string]any
	bindings   map[string]any   // original bindings (or representative row for groups)
	group      []map[string]any // input rows of the group (legacy aggregate path only)
	aggResults map[string]any   // streamed aggregate results by expression name
	sortKeys   []any
}

// projectRows projects binding rows through a Cypher projection:
// grouping/aggregation → WHERE → DISTINCT → ORDER BY → SKIP → LIMIT.
func projectRows(
	rows []map[string]any,
	items []ReturnItem,
	distinct bool,
	where *Expression,
	orderBy []OrderItem,
	skip, limit int,
) ([]string, []map[string]any, error) {
	cols := make([]string, len(items))
	for i := range items {
		cols[i] = returnItemName(items[i])
	}

	// A non-filtering, non-ordering, non-aggregating projection with a LIMIT
	// only needs to evaluate skip+limit input rows. This avoids building
	// projected maps for all input rows when a later pipeline stage (for
	// example RETURN ... LIMIT after WITH) discards most of them.
	if where == nil && !distinct && len(orderBy) == 0 && limit > 0 &&
		!itemsHaveAggregate(items) && !orderItemsHaveAggregate(orderBy) {
		maxRows := limit + skip
		if len(rows) > maxRows {
			rows = rows[:maxRows]
		}
	}

	items, orderBy, err := scoreVectorRows(rows, items, cols, orderBy)
	if err != nil {
		return nil, nil, err
	}
	aggregates := itemsHaveAggregate(items) || orderItemsHaveAggregate(orderBy)

	// Only a few of the sorted rows are wanted: sort before projecting.
	if where == nil && !distinct && !aggregates && len(orderBy) > 0 && limit > 0 &&
		skip < len(rows) && limit < len(rows)-skip {
		if rows, err = topRows(rows, items, cols, orderBy, skip+limit); err != nil {
			return nil, nil, err
		}
	}

	proj := make([]projectedRow, 0, len(rows))

	if aggregates {
		if canStreamAggregates(items, orderBy) {
			streamProj, err := projectRowsStreamingAggregates(rows, items, cols, orderBy)
			if err != nil {
				return nil, nil, err
			}
			proj = streamProj
		} else if projAgg, err := projectRowsLegacyAggregates(rows, items, cols); err != nil {
			return nil, nil, err
		} else {
			proj = projAgg
		}
	} else {
		for _, b := range rows {
			out := make(map[string]any, len(items))
			for i := range items {
				v, err := evalExpr(&items[i].Expr, b)
				if err != nil {
					return nil, nil, err
				}
				out[cols[i]] = v
			}
			proj = append(proj, projectedRow{row: out, bindings: b})
		}
	}

	out, err := finalizeProjectedRows(proj, cols, distinct, where, orderBy, skip, limit)
	if err != nil {
		return nil, nil, err
	}
	return cols, out, nil
}

// topRows returns the k rows that come first in the order, in that order. Rows
// that are equal keep their order, as in finalizeProjectedRows.
func topRows(rows []map[string]any, items []ReturnItem, cols []string, orderBy []OrderItem, k int) ([]map[string]any, error) {
	// What each part of the order means: an item, by alias or name, or an
	// expression of its own (see evalOrderByExpr).
	exprs := make([]*Expression, len(orderBy))
	for j := range orderBy {
		e := &orderBy[j].Expr
		exprs[j] = e
		name := exprName(*e)
		if e.Kind != ExprVarRef && name == "expr" {
			continue
		}
		// Of items with the same name the last one wins, as in the row.
		for i := range items {
			if cols[i] == name {
				exprs[j] = &items[i].Expr
			}
		}
	}

	type sortRow struct {
		index int
		keys  []any
	}
	before := func(a, b *sortRow) bool {
		for j := range orderBy {
			if c := compareValues(a.keys[j], b.keys[j]); c != 0 {
				return (c < 0) != orderBy[j].Desc
			}
		}
		return a.index < b.index
	}
	// A heap of the best k rows so far, the worst of them on top.
	heap := make([]sortRow, 0, k)
	down := func(i, n int) {
		for {
			c := 2*i + 1
			if c >= n {
				return
			}
			if c+1 < n && before(&heap[c], &heap[c+1]) {
				c++
			}
			if !before(&heap[i], &heap[c]) {
				return
			}
			heap[i], heap[c] = heap[c], heap[i]
			i = c
		}
	}
	next := sortRow{keys: make([]any, len(orderBy))}
	for r, b := range rows {
		next.index = r
		for j, e := range exprs {
			v, err := evalExpr(e, b)
			if err != nil {
				if e != &orderBy[j].Expr {
					return nil, err // an item, which reports its errors
				}
				// Same as evalOrderByExpr, which also looks at the projected row.
				pr := projectedRow{row: make(map[string]any, len(items)), bindings: b}
				for i := range items {
					if pr.row[cols[i]], err = evalExpr(&items[i].Expr, b); err != nil {
						return nil, err
					}
				}
				if v, err = evalOrderByExpr(e, pr); err != nil {
					return nil, err
				}
			}
			next.keys[j] = v
		}
		switch {
		case len(heap) < k:
			heap = append(heap, sortRow{next.index, slices.Clone(next.keys)})
			if len(heap) == k {
				for i := k/2 - 1; i >= 0; i-- {
					down(i, k)
				}
			}
		case before(&next, &heap[0]):
			heap[0].index = next.index
			copy(heap[0].keys, next.keys)
			down(0, k)
		}
	}
	slices.SortFunc(heap, func(a, b sortRow) int {
		if before(&a, &b) {
			return -1
		}
		return 1
	})
	out := make([]map[string]any, len(heap))
	for i := range heap {
		out[i] = rows[heap[i].index]
	}
	return out, nil
}

func projectRowsLegacyAggregates(rows []map[string]any, items []ReturnItem, cols []string) ([]projectedRow, error) {
	proj := make([]projectedRow, 0, len(rows))

	type aggGroup struct {
		vals []any // values of non-aggregate items (nil for aggregate items)
		rows []map[string]any
	}
	var groups []*aggGroup
	groupIndex := make(map[string]*aggGroup)
	hasGroupKey := false
	for i := range items {
		if !exprHasAggregate(&items[i].Expr) && !exprIsConstant(&items[i].Expr) {
			hasGroupKey = true
		}
	}

	for _, b := range rows {
		vals := make([]any, len(items))
		var sb strings.Builder
		for i := range items {
			if exprHasAggregate(&items[i].Expr) {
				continue
			}
			v, err := evalExpr(&items[i].Expr, b)
			if err != nil {
				return nil, err
			}
			vals[i] = v
			if !exprIsConstant(&items[i].Expr) {
				valueGroupKey(v, &sb)
			}
		}
		key := sb.String()
		g := groupIndex[key]
		if g == nil {
			g = &aggGroup{vals: vals}
			groupIndex[key] = g
			groups = append(groups, g)
		}
		g.rows = append(g.rows, b)
	}

	// A pure aggregate query over zero rows emits one row (count=0, ...).
	if len(rows) == 0 && !hasGroupKey {
		groups = []*aggGroup{{}}
	}

	for _, g := range groups {
		out := make(map[string]any, len(items))
		for i := range items {
			var v any
			var err error
			switch {
			case exprHasAggregate(&items[i].Expr):
				v, err = evalAggregateExpr(&items[i].Expr, g.rows)
			case len(g.rows) == 0:
				v, err = evalExpr(&items[i].Expr, map[string]any{})
			default:
				v = g.vals[i]
			}
			if err != nil {
				return nil, err
			}
			out[cols[i]] = v
		}
		var rep map[string]any
		if len(g.rows) > 0 {
			rep = g.rows[0]
		}
		proj = append(proj, projectedRow{row: out, bindings: rep, group: g.rows})
	}
	return proj, nil
}

func finalizeProjectedRows(proj []projectedRow, cols []string, distinct bool, where *Expression, orderBy []OrderItem, skip, limit int) ([]map[string]any, error) {
	// WHERE filters projected rows (WITH ... WHERE alias >= ...).
	if where != nil {
		filtered := proj[:0]
		for _, pr := range proj {
			ok, err := evalBool(where, pr.row)
			if err != nil {
				return nil, err
			}
			if ok {
				filtered = append(filtered, pr)
			}
		}
		proj = filtered
	}

	// DISTINCT on projected column values.
	if distinct {
		seen := make(map[string]bool, len(proj))
		dedup := proj[:0]
		for _, pr := range proj {
			var sb strings.Builder
			for _, c := range cols {
				valueGroupKey(pr.row[c], &sb)
			}
			key := sb.String()
			if seen[key] {
				continue
			}
			seen[key] = true
			dedup = append(dedup, pr)
		}
		proj = dedup
	}

	// ORDER BY.
	if len(orderBy) > 0 {
		for i := range proj {
			proj[i].sortKeys = make([]any, len(orderBy))
			for j := range orderBy {
				v, err := evalOrderByExpr(&orderBy[j].Expr, proj[i])
				if err != nil {
					return nil, err
				}
				proj[i].sortKeys[j] = v
			}
		}
		sort.SliceStable(proj, func(i, j int) bool {
			for k, oi := range orderBy {
				cmp := compareValues(proj[i].sortKeys[k], proj[j].sortKeys[k])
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

	// SKIP / LIMIT.
	if skip > 0 {
		if skip >= len(proj) {
			proj = proj[:0]
		} else {
			proj = proj[skip:]
		}
	}
	if limit > 0 && len(proj) > limit {
		proj = proj[:limit]
	}

	out := make([]map[string]any, len(proj))
	for i := range proj {
		out[i] = proj[i].row
	}
	return out, nil
}

// aggDef describes one direct top-level aggregate call accumulated per group.
type aggDef struct {
	key      string
	name     string
	args     []Expression
	isStar   bool
	distinct bool
}

// aggAccumulator incrementally computes one aggregate over a group without
// retaining the group's input rows.
type aggAccumulator struct {
	count    int64
	sumInt   int64
	sumFloat float64
	allInt   bool
	any      bool
	best     any
	list     []any
	seen     map[string]struct{}
}

// markDistinct records v for a DISTINCT aggregate, returning false when v was
// already observed in this group.
func (a *aggAccumulator) markDistinct(v any) bool {
	if a.seen == nil {
		a.seen = make(map[string]struct{}, 8)
	}
	var sb strings.Builder
	valueGroupKey(v, &sb)
	key := sb.String()
	if _, ok := a.seen[key]; ok {
		return false
	}
	a.seen[key] = struct{}{}
	return true
}

func (a *aggAccumulator) update(def *aggDef, row map[string]any) error {
	switch def.name {
	case "count":
		if def.isStar || len(def.args) == 0 {
			a.count++
			return nil
		}
		if len(def.args) != 1 {
			return fmt.Errorf("cypher exec: %s() requires exactly 1 argument", def.name)
		}
		v, err := evalExpr(&def.args[0], row)
		if err != nil {
			return err
		}
		if v == nil {
			return nil
		}
		if def.distinct && !a.markDistinct(v) {
			return nil
		}
		a.count++
	case "collect":
		if len(def.args) != 1 {
			return fmt.Errorf("cypher exec: %s() requires exactly 1 argument", def.name)
		}
		v, err := evalExpr(&def.args[0], row)
		if err != nil {
			return err
		}
		if v == nil {
			return nil
		}
		if def.distinct && !a.markDistinct(v) {
			return nil
		}
		a.list = append(a.list, v)
	case "sum", "avg", "min", "max":
		if len(def.args) != 1 {
			return fmt.Errorf("cypher exec: %s() requires exactly 1 argument", def.name)
		}
		v, err := evalExpr(&def.args[0], row)
		if err != nil {
			return err
		}
		if v == nil {
			return nil
		}
		if def.distinct && !a.markDistinct(v) {
			return nil
		}
		switch def.name {
		case "min", "max":
			if !a.any || (def.name == "min" && compareValues(v, a.best) < 0) ||
				(def.name == "max" && compareValues(v, a.best) > 0) {
				a.best = v
			}
			a.any = true
		default:
			if ai, ok := numericAsInt(v); ok {
				a.sumInt += ai
				a.sumFloat += float64(ai)
			} else if f, ok := toFloat64(v); ok {
				a.allInt = false
				a.sumFloat += f
			} else {
				return fmt.Errorf("cypher exec: %s() requires numeric values, got %T", def.name, v)
			}
			a.count++
			a.any = true
		}
	}
	return nil
}

// merge folds another accumulator for the same group into a. It is used to
// combine partial streaming aggregations from parallel label-scan workers.
func (a *aggAccumulator) merge(o *aggAccumulator, def *aggDef) {
	a.count += o.count
	a.sumInt += o.sumInt
	a.sumFloat += o.sumFloat
	if !o.allInt {
		a.allInt = false
	}
	if o.any {
		if !a.any {
			a.best = o.best
			a.any = true
		} else if def.name == "min" && compareValues(o.best, a.best) < 0 {
			a.best = o.best
		} else if def.name == "max" && compareValues(o.best, a.best) > 0 {
			a.best = o.best
		}
	}
	if len(o.list) > 0 {
		a.list = append(a.list, o.list...)
	}
}

func (a *aggAccumulator) result(def *aggDef) (any, error) {
	switch def.name {
	case "count":
		return a.count, nil
	case "collect":
		if a.list == nil {
			return []any{}, nil
		}
		return a.list, nil
	case "min", "max":
		if !a.any {
			return nil, nil
		}
		return a.best, nil
	case "avg":
		if !a.any || a.count == 0 {
			return nil, nil
		}
		return a.sumFloat / float64(a.count), nil
	case "sum":
		if !a.any {
			return int64(0), nil
		}
		if a.allInt {
			return a.sumInt, nil
		}
		return a.sumFloat, nil
	}
	return nil, fmt.Errorf("cypher exec: unknown function %q", def.name)
}

func isSimpleAggregateExpr(e *Expression) bool {
	if e == nil || e.Kind != ExprFuncCall || !isAggregateFunc(e.FuncName) {
		return false
	}
	for i := range e.Args {
		if exprHasAggregate(&e.Args[i]) {
			return false
		}
	}
	return true
}

func canStreamAggregates(items []ReturnItem, orderBy []OrderItem) bool {
	for i := range items {
		if exprHasAggregate(&items[i].Expr) && !isSimpleAggregateExpr(&items[i].Expr) {
			return false
		}
	}
	for i := range orderBy {
		if exprHasAggregate(&orderBy[i].Expr) && !isSimpleAggregateExpr(&orderBy[i].Expr) {
			return false
		}
	}
	return true
}

// streamingAggBuilder incrementally groups and aggregates rows without
// retaining the input rows for each group.
type streamGroup struct {
	vals     []any
	bindings map[string]any
	accs     []aggAccumulator
}

// fastGroupKey is a comparable, allocation-free key for the common single
// group expression cases (a node/edge variable or one property access).
// Numeric values retain the same int/float normalization as valueGroupKey.
type fastGroupKey struct {
	kind uint8
	id   uint64
	num  uint64
	str  string
}

const (
	fastKeyNil uint8 = iota
	fastKeyString
	fastKeyBool
	fastKeyNumber
	fastKeyNode
	fastKeyEdge
)

func fastGroupKeyValue(v any) (fastGroupKey, bool) {
	switch x := v.(type) {
	case nil:
		return fastGroupKey{kind: fastKeyNil}, true
	case string:
		return fastGroupKey{kind: fastKeyString, str: x}, true
	case bool:
		var id uint64
		if x {
			id = 1
		}
		return fastGroupKey{kind: fastKeyBool, id: id}, true
	case *Node:
		if x == nil {
			return fastGroupKey{kind: fastKeyNil}, true
		}
		return fastGroupKey{kind: fastKeyNode, id: uint64(x.ID)}, true
	case *Edge:
		if x == nil {
			return fastGroupKey{kind: fastKeyNil}, true
		}
		return fastGroupKey{kind: fastKeyEdge, id: uint64(x.ID)}, true
	default:
		if f, ok := toFloat64(v); ok {
			if math.IsNaN(f) {
				return fastGroupKey{}, false
			}
			return fastGroupKey{kind: fastKeyNumber, num: math.Float64bits(f)}, true
		}
		return fastGroupKey{}, false
	}
}

func orderByNeedsBindings(items []ReturnItem, cols []string, orderBy []OrderItem) bool {
	if len(orderBy) == 0 {
		return false
	}
	colSet := make(map[string]bool, len(cols))
	for _, c := range cols {
		colSet[c] = true
	}
	for i := range orderBy {
		e := &orderBy[i].Expr
		if exprHasAggregate(e) {
			continue
		}
		if e.Kind == ExprVarRef && colSet[e.Variable] {
			continue
		}
		if name := exprName(*e); name != "" && name != "expr" && colSet[name] {
			continue
		}
		if e.Kind == ExprCase {
			// A CASE expression projects as a column whose name is "CASE...";
			// evaluating it against the projected row works like an alias.
			continue
		}
		return true
	}
	return false
}

type streamingAggBuilder struct {
	items        []ReturnItem
	cols         []string
	defs         []aggDef
	defIndex     map[string]int
	itemAgg      []int
	hasGroupKey  bool
	orderAggKeys []string
	needBindings bool
	groups       []*streamGroup
	groupIndex   map[string]*streamGroup
	rowCount     int
	sb           strings.Builder

	// fastKeyMode is enabled when there is exactly one non-aggregate,
	// non-constant group item whose expression is a variable or property
	// access. Group lookup then uses a comparable key without building a
	// string key per row.
	fastKeyMode  bool
	fastKeyIdx   int
	fastGroupIdx map[fastGroupKey]*streamGroup
}

func newStreamingAggBuilder(items []ReturnItem, cols []string, orderBy []OrderItem) *streamingAggBuilder {
	b := &streamingAggBuilder{
		items:      items,
		cols:       cols,
		defIndex:   make(map[string]int),
		itemAgg:    make([]int, len(items)),
		groupIndex: make(map[string]*streamGroup),
	}
	groupKeyItems := 0
	groupKeyKind := ExprKind(-1)
	for i := range items {
		b.itemAgg[i] = -1
		if exprHasAggregate(&items[i].Expr) {
			b.itemAgg[i] = b.addDef(&items[i].Expr)
		} else if !exprIsConstant(&items[i].Expr) {
			b.hasGroupKey = true
			groupKeyItems++
			b.fastKeyIdx = i
			groupKeyKind = items[i].Expr.Kind
		}
	}
	if groupKeyItems == 1 && (groupKeyKind == ExprVarRef || groupKeyKind == ExprPropAccess) {
		b.fastKeyMode = true
		b.fastGroupIdx = make(map[fastGroupKey]*streamGroup)
	}
	b.needBindings = orderByNeedsBindings(items, cols, orderBy)
	colSet := make(map[string]bool, len(cols))
	for _, c := range cols {
		colSet[c] = true
	}
	for i := range orderBy {
		if !exprHasAggregate(&orderBy[i].Expr) {
			continue
		}
		b.addDef(&orderBy[i].Expr)
		key := exprName(orderBy[i].Expr)
		if !colSet[key] {
			b.orderAggKeys = append(b.orderAggKeys, key)
		}
	}
	return b
}

func (b *streamingAggBuilder) addDef(e *Expression) int {
	key := exprName(*e)
	if idx, ok := b.defIndex[key]; ok {
		return idx
	}
	def := aggDef{key: key, name: strings.ToLower(e.FuncName), distinct: e.FuncDistinct}
	if len(e.Args) > 0 && e.Args[0].Kind == ExprStar {
		def.isStar = true
		def.args = e.Args[:1]
	} else {
		def.args = e.Args
	}
	idx := len(b.defs)
	b.defs = append(b.defs, def)
	b.defIndex[key] = idx
	return idx
}

func (b *streamingAggBuilder) newGroup(row map[string]any, groupVal any, hasGroupVal bool) (*streamGroup, error) {
	vals := make([]any, len(b.items))
	for i := range b.items {
		if b.itemAgg[i] >= 0 {
			continue
		}
		if hasGroupVal && i == b.fastKeyIdx {
			vals[i] = groupVal
			continue
		}
		v, err := evalExpr(&b.items[i].Expr, row)
		if err != nil {
			return nil, err
		}
		vals[i] = v
	}
	accs := make([]aggAccumulator, len(b.defs))
	for i := range accs {
		accs[i].allInt = true
	}
	var bindings map[string]any
	if b.needBindings {
		bindings = copyBindings(row)
	}
	return &streamGroup{vals: vals, bindings: bindings, accs: accs}, nil
}

// migrateToGeneric converts already-built fast-key groups to the generic
// string-key map. Used only when a later row has a non-scalar value that the
// fast key cannot represent.
func (b *streamingAggBuilder) migrateToGeneric() {
	b.groupIndex = make(map[string]*streamGroup, len(b.groups))
	for _, g := range b.groups {
		b.sb.Reset()
		valueGroupKey(g.vals[b.fastKeyIdx], &b.sb)
		b.groupIndex[b.sb.String()] = g
	}
	b.fastKeyMode = false
	b.fastGroupIdx = nil
}

func (b *streamingAggBuilder) addRow(row map[string]any) error {
	if b.fastKeyMode {
		v, err := evalExpr(&b.items[b.fastKeyIdx].Expr, row)
		if err != nil {
			return err
		}
		if fk, ok := fastGroupKeyValue(v); ok {
			g := b.fastGroupIdx[fk]
			if g == nil {
				g, err = b.newGroup(row, v, true)
				if err != nil {
					return err
				}
				b.fastGroupIdx[fk] = g
				b.groups = append(b.groups, g)
			}
			for di := range b.defs {
				if err := g.accs[di].update(&b.defs[di], row); err != nil {
					return err
				}
			}
			b.rowCount++
			return nil
		}
		b.migrateToGeneric()
	}
	b.sb.Reset()
	for i := range b.items {
		if b.itemAgg[i] >= 0 || exprIsConstant(&b.items[i].Expr) {
			continue
		}
		v, err := evalExpr(&b.items[i].Expr, row)
		if err != nil {
			return err
		}
		valueGroupKey(v, &b.sb)
	}
	key := b.sb.String()
	g := b.groupIndex[key]
	if g == nil {
		var err error
		g, err = b.newGroup(row, nil, false)
		if err != nil {
			return err
		}
		b.groupIndex[key] = g
		b.groups = append(b.groups, g)
	}
	for di := range b.defs {
		if err := g.accs[di].update(&b.defs[di], row); err != nil {
			return err
		}
	}
	b.rowCount++
	return nil
}

func exprContainsVarRef(e *Expression) bool {
	if e == nil {
		return false
	}
	switch e.Kind {
	case ExprVarRef:
		return true
	case ExprFuncCall:
		for i := range e.Args {
			if exprContainsVarRef(&e.Args[i]) {
				return true
			}
		}
	case ExprComparison:
		return exprContainsVarRef(e.Left) || exprContainsVarRef(e.Right)
	case ExprAnd, ExprOr, ExprList:
		for i := range e.Operands {
			if exprContainsVarRef(&e.Operands[i]) {
				return true
			}
		}
	case ExprNot:
		return exprContainsVarRef(e.Inner)
	case ExprCase:
		if exprContainsVarRef(e.CaseOperand) || exprContainsVarRef(e.CaseElse) {
			return true
		}
		for i := range e.CaseWhens {
			if exprContainsVarRef(&e.CaseWhens[i].When) || exprContainsVarRef(&e.CaseWhens[i].Then) {
				return true
			}
		}
	}
	return false
}

// canDiscardRows reports whether a streaming builder can be fed a reused Node
// pointer whose property map is overwritten for the next row. This requires a
// single property-access group key, no retained representative bindings, and
// no aggregate that keeps a node/edge pointer.
func (b *streamingAggBuilder) canDiscardRows() bool {
	if !b.fastKeyMode || b.needBindings || b.fastKeyIdx < 0 || b.fastKeyIdx >= len(b.items) {
		return false
	}
	// DISTINCT aggregates cannot be merged correctly by summing partial
	// accumulator counts across parallel label-scan partitions.
	for i := range b.defs {
		if b.defs[i].distinct {
			return false
		}
	}
	if b.items[b.fastKeyIdx].Expr.Kind != ExprPropAccess {
		return false
	}
	for i := range b.defs {
		d := &b.defs[i]
		switch d.name {
		case "collect", "min", "max":
			for j := range d.args {
				if exprContainsVarRef(&d.args[j]) {
					return false
				}
			}
		}
	}
	return true
}

// merge combines another streaming aggregation builder (built from a disjoint
// input partition) into b. Worker order is preserved for first-seen group
// representatives and collect lists.
func (b *streamingAggBuilder) merge(other *streamingAggBuilder) error {
	if other == nil || other.rowCount == 0 {
		return nil
	}
	if !b.hasGroupKey && !other.hasGroupKey {
		if len(other.groups) == 0 {
			b.rowCount += other.rowCount
			return nil
		}
		if len(b.groups) == 0 {
			b.groups = other.groups
			b.rowCount += other.rowCount
			return nil
		}
		for i := range b.defs {
			b.groups[0].accs[i].merge(&other.groups[0].accs[i], &b.defs[i])
		}
		b.rowCount += other.rowCount
		return nil
	}
	// A builder migrates to generic string keys only when a non-scalar key
	// value appears. Keep both sides in the same key mode before merging.
	if b.fastKeyMode || other.fastKeyMode {
		if b.fastKeyMode {
			b.migrateToGeneric()
		}
		if other.fastKeyMode {
			other.migrateToGeneric()
		}
	}
	for _, og := range other.groups {
		var g *streamGroup
		if b.fastKeyMode {
			fk, ok := fastGroupKeyValue(og.vals[b.fastKeyIdx])
			if !ok {
				b.migrateToGeneric()
				other.migrateToGeneric()
				g = nil
			} else {
				g = b.fastGroupIdx[fk]
				if g == nil {
					b.fastGroupIdx[fk] = og
					b.groups = append(b.groups, og)
				}
			}
		}
		if !b.fastKeyMode {
			b.sb.Reset()
			for i := range b.items {
				if b.itemAgg[i] >= 0 || exprIsConstant(&b.items[i].Expr) {
					continue
				}
				valueGroupKey(og.vals[i], &b.sb)
			}
			key := b.sb.String()
			g = b.groupIndex[key]
			if g == nil {
				b.groupIndex[key] = og
				b.groups = append(b.groups, og)
			}
		}
		if g != nil && g != og {
			for i := range b.defs {
				g.accs[i].merge(&og.accs[i], &b.defs[i])
			}
		}
	}
	b.rowCount += other.rowCount
	return nil
}

func (b *streamingAggBuilder) finish() ([]projectedRow, error) {
	if b.rowCount == 0 && !b.hasGroupKey {
		g, err := b.newGroup(map[string]any{}, nil, false)
		if err != nil {
			return nil, err
		}
		b.groups = []*streamGroup{g}
	}
	proj := make([]projectedRow, 0, len(b.groups))
	for _, g := range b.groups {
		out := make(map[string]any, len(b.items))
		for i := range b.items {
			if idx := b.itemAgg[i]; idx >= 0 {
				v, err := g.accs[idx].result(&b.defs[idx])
				if err != nil {
					return nil, err
				}
				out[b.cols[i]] = v
				continue
			}
			out[b.cols[i]] = g.vals[i]
		}
		var aggResults map[string]any
		if len(b.orderAggKeys) > 0 {
			aggResults = make(map[string]any, len(b.orderAggKeys))
			for _, key := range b.orderAggKeys {
				idx := b.defIndex[key]
				v, err := g.accs[idx].result(&b.defs[idx])
				if err != nil {
					return nil, err
				}
				aggResults[key] = v
			}
		}
		proj = append(proj, projectedRow{row: out, bindings: g.bindings, aggResults: aggResults})
	}
	return proj, nil
}

func projectRowsStreamingAggregates(rows []map[string]any, items []ReturnItem, cols []string, orderBy []OrderItem) ([]projectedRow, error) {
	b := newStreamingAggBuilder(items, cols, orderBy)
	for _, row := range rows {
		if err := b.addRow(row); err != nil {
			return nil, err
		}
	}
	return b.finish()
}

// evalOrderByExpr resolves an ORDER BY expression against a projected row:
// aliases/column names first, then aggregates over the group, then variables
// still in scope from the input bindings.
func evalOrderByExpr(e *Expression, pr projectedRow) (any, error) {
	if e == nil {
		return nil, nil
	}
	// Alias or projected variable name (alias precedence).
	if e.Kind == ExprVarRef {
		if v, ok := pr.row[e.Variable]; ok {
			return v, nil
		}
	}
	// Projected column with the same expression name (e.g. count(*) or p.name).
	if name := exprName(*e); name != "" && name != "expr" {
		if v, ok := pr.row[name]; ok {
			return v, nil
		}
	}
	if exprHasAggregate(e) {
		if name := exprName(*e); name != "" && pr.aggResults != nil {
			if v, ok := pr.aggResults[name]; ok {
				return v, nil
			}
		}
		return evalAggregateExpr(e, pr.group)
	}
	if pr.bindings != nil {
		if v, err := evalExpr(e, pr.bindings); err == nil {
			return v, nil
		}
	}
	if v, err := evalExpr(e, pr.row); err == nil {
		return v, nil
	}
	return nil, nil
}

func applyCompOpValues(left any, op CompOp, right any) bool {
	cmp := compareValues(left, right)
	switch op {
	case OpEq:
		return cmp == 0
	case OpNeq:
		return cmp != 0
	case OpLt:
		return cmp < 0
	case OpGt:
		return cmp > 0
	case OpLte:
		return cmp <= 0
	case OpGte:
		return cmp >= 0
	}
	return false
}

// evalAggregateExpr evaluates an expression in grouped mode. Aggregate calls
// are computed over the group; other sub-expressions evaluate against a
// representative row.
func evalAggregateExpr(e *Expression, group []map[string]any) (any, error) {
	if e == nil {
		return nil, nil
	}
	switch e.Kind {
	case ExprFuncCall:
		if isAggregateFunc(e.FuncName) {
			return evalAggregateCall(e.FuncName, e.Args, e.FuncDistinct, group)
		}
		if len(group) > 0 {
			return evalExpr(e, group[0])
		}
		return evalExpr(e, map[string]any{})
	case ExprComparison:
		left, err := evalAggregateExpr(e.Left, group)
		if err != nil {
			return nil, err
		}
		right, err := evalAggregateExpr(e.Right, group)
		if err != nil {
			return nil, err
		}
		return applyCompOpValues(left, e.Op, right), nil
	case ExprAnd:
		for i := range e.Operands {
			v, err := evalAggregateExpr(&e.Operands[i], group)
			if err != nil {
				return nil, err
			}
			if !toBool(v) {
				return false, nil
			}
		}
		return true, nil
	case ExprOr:
		for i := range e.Operands {
			v, err := evalAggregateExpr(&e.Operands[i], group)
			if err != nil {
				return nil, err
			}
			if toBool(v) {
				return true, nil
			}
		}
		return false, nil
	case ExprNot:
		v, err := evalAggregateExpr(e.Inner, group)
		if err != nil {
			return nil, err
		}
		return !toBool(v), nil
	case ExprCase:
		var operand any
		hasOperand := e.CaseOperand != nil
		if hasOperand {
			v, err := evalAggregateExpr(e.CaseOperand, group)
			if err != nil {
				return nil, err
			}
			operand = v
		}
		for i := range e.CaseWhens {
			w := &e.CaseWhens[i]
			wv, err := evalAggregateExpr(&w.When, group)
			if err != nil {
				return nil, err
			}
			matched := toBool(wv)
			if hasOperand {
				matched = compareValues(operand, wv) == 0
			}
			if matched {
				return evalAggregateExpr(&w.Then, group)
			}
		}
		if e.CaseElse != nil {
			return evalAggregateExpr(e.CaseElse, group)
		}
		return nil, nil
	default:
		if len(group) > 0 {
			return evalExpr(e, group[0])
		}
		return evalExpr(e, map[string]any{})
	}
}

func numericAsInt(v any) (int64, bool) {
	switch n := v.(type) {
	case int:
		return int64(n), true
	case int8:
		return int64(n), true
	case int16:
		return int64(n), true
	case int32:
		return int64(n), true
	case int64:
		return n, true
	case uint:
		return int64(n), true
	case uint8:
		return int64(n), true
	case uint16:
		return int64(n), true
	case uint32:
		return int64(n), true
	case uint64:
		return int64(n), true
	}
	return 0, false
}

// evalAggregateCall computes count/collect/sum/min/max/avg over group rows.
func evalAggregateCall(name string, args []Expression, distinct bool, group []map[string]any) (any, error) {
	lower := strings.ToLower(name)
	seen := map[string]struct{}(nil)
	mark := func(v any) bool {
		if !distinct {
			return true
		}
		if seen == nil {
			seen = make(map[string]struct{}, len(group))
		}
		var sb strings.Builder
		valueGroupKey(v, &sb)
		key := sb.String()
		if _, ok := seen[key]; ok {
			return false
		}
		seen[key] = struct{}{}
		return true
	}
	switch lower {
	case "count":
		if len(args) == 0 {
			return int64(len(group)), nil
		}
		if len(args) != 1 {
			return nil, fmt.Errorf("cypher exec: %s() requires exactly 1 argument", name)
		}
		if args[0].Kind == ExprStar {
			return int64(len(group)), nil
		}
		var n int64
		for _, row := range group {
			v, err := evalExpr(&args[0], row)
			if err != nil {
				return nil, err
			}
			if v == nil {
				continue
			}
			if !mark(v) {
				continue
			}
			n++
		}
		return n, nil

	case "collect":
		if len(args) != 1 {
			return nil, fmt.Errorf("cypher exec: %s() requires exactly 1 argument", name)
		}
		vals := make([]any, 0, len(group))
		for _, row := range group {
			v, err := evalExpr(&args[0], row)
			if err != nil {
				return nil, err
			}
			if v == nil || !mark(v) {
				continue
			}
			vals = append(vals, v)
		}
		return vals, nil

	case "sum", "avg", "min", "max":
		if len(args) != 1 {
			return nil, fmt.Errorf("cypher exec: %s() requires exactly 1 argument", name)
		}
		var (
			count    int64
			hasAny   bool
			allInt   = true
			sumInt   int64
			sumFloat float64
			best     any
		)
		for _, row := range group {
			v, err := evalExpr(&args[0], row)
			if err != nil {
				return nil, err
			}
			if v == nil {
				continue
			}
			if !mark(v) {
				continue
			}
			switch lower {
			case "min", "max":
				if !hasAny || (lower == "min" && compareValues(v, best) < 0) ||
					(lower == "max" && compareValues(v, best) > 0) {
					best = v
				}
				hasAny = true
			default: // sum, avg
				if ai, ok := numericAsInt(v); ok {
					sumInt += ai
					sumFloat += float64(ai)
				} else if f, ok := toFloat64(v); ok {
					allInt = false
					sumFloat += f
				} else {
					return nil, fmt.Errorf("cypher exec: %s() requires numeric values, got %T", name, v)
				}
				count++
				hasAny = true
			}
		}
		switch lower {
		case "min", "max":
			if !hasAny {
				return nil, nil
			}
			return best, nil
		case "avg":
			if !hasAny || count == 0 {
				return nil, nil
			}
			return sumFloat / float64(count), nil
		default: // sum
			if !hasAny {
				return int64(0), nil
			}
			if allInt {
				return sumInt, nil
			}
			return sumFloat, nil
		}
	}
	return nil, fmt.Errorf("cypher exec: unknown function %q", name)
}

// toList converts UNWIND operand values into a slice of elements.
func toList(v any) ([]any, error) {
	if list, ok := v.([]any); ok {
		return list, nil
	}
	rv := reflect.ValueOf(v)
	if rv.Kind() == reflect.Slice || rv.Kind() == reflect.Array {
		out := make([]any, rv.Len())
		for i := 0; i < rv.Len(); i++ {
			out[i] = rv.Index(i).Interface()
		}
		return out, nil
	}
	return nil, fmt.Errorf("cypher exec: UNWIND requires a list, got %T", v)
}

// expandUnwindRows expands each binding row into one row per list element.
func expandUnwindRows(un *UnwindClause, rows []map[string]any) ([]map[string]any, error) {
	var out []map[string]any
	for _, b := range rows {
		v, err := evalExpr(&un.Expr, b)
		if err != nil {
			return nil, err
		}
		if v == nil {
			continue
		}
		elems, err := toList(v)
		if err != nil {
			return nil, err
		}
		for _, el := range elems {
			nb := make(map[string]any, len(b)+1)
			for k, val := range b {
				nb[k] = val
			}
			nb[un.Variable] = el
			out = append(out, nb)
		}
	}
	return out, nil
}

// projectQueryRows runs the post-MATCH row pipeline: optional WITH, optional
// UNWIND, then RETURN with grouping/DISTINCT/ORDER BY/SKIP/LIMIT.
func (db *DB) projectQueryRows(q *CypherQuery, bindings []map[string]any) (*CypherResult, error) {
	if q.ZeroLimit { // only writes get here with LIMIT 0
		return q.noRows(), nil
	}
	rows := bindings
	applyWith := func(w *WithClause) error {
		_, out, err := projectRows(rows, w.Items, w.Distinct, w.Where, w.OrderBy, w.Skip, w.Limit)
		if err != nil {
			return err
		}
		rows = out
		return nil
	}
	if q.With != nil {
		if err := applyWith(q.With); err != nil {
			return nil, err
		}
	}
	for _, w := range q.ExtraWiths {
		if err := applyWith(w); err != nil {
			return nil, err
		}
	}
	if q.Unwind != nil {
		var err error
		rows, err = expandUnwindRows(q.Unwind, rows)
		if err != nil {
			return nil, err
		}
	}
	if q.ranked {
		var err error
		if q, err = db.rankRows(q, rows); err != nil {
			return nil, err
		}
	}
	cols, out, err := projectRows(rows, q.Return.Items, q.Return.Distinct, nil, q.OrderBy, q.Skip, q.Limit)
	if err != nil {
		return nil, err
	}
	return &CypherResult{Columns: cols, Rows: out}, nil
}
