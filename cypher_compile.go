package graphdb

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// ---------------------------------------------------------------------------
// The statement compiler: clauses and expressions become Go functions.
//
// A row is a slice; the compiler gives every variable a slot in it. Clauses form
// a chain of sinks that pass rows on one at a time, so LIMIT can stop the search.
// Clauses that need all rows first (sorting, aggregation, writes) collect them.
// A row belongs to the sender: a sink that keeps it must copy it.
// ---------------------------------------------------------------------------

// evalFn computes an expression for a row.
type evalFn func(x *cyExec, row []any) (any, error)

type cySink struct {
	row  func(row []any) error
	done func() error // after the last row
}

// errStop, returned by a sink, means that it needs no more rows.
var errStop = errors.New("cypher: enough rows")

// cyOp is a compiled clause.
type cyOp interface {
	sink(x *cyExec, next cySink) cySink
}

// cyStatement is a compiled statement. It is immutable and shared.
type cyStatement struct {
	parts   []cyPart // of a UNION
	all     bool
	columns []string
	explain ExplainMode

	writes  bool
	merges  bool
	creates bool // starts with CREATE
	usesID  bool // reads IDs of nodes or relationships
	params  []string
}

type cyPart struct {
	ops   []cyOp
	frame *cyFrame // of the first row
}

type cyFrame struct{ size int }

func (f *cyFrame) slot() int {
	f.size++
	return f.size - 1
}

type cyVar struct {
	slot  int
	kind  byte // 'n' node, 'r' relationship, 'l' list of relationships, 'p' path, 0 any
	use   *cyUse
	score bool // a search or similarity score
}

type cyScope struct {
	vars  map[string]cyVar
	order []string // in order of appearance
	frame *cyFrame
}

func newScope() *cyScope { return &cyScope{vars: map[string]cyVar{}, frame: &cyFrame{}} }

// child sees all variables; what it defines stays invisible outside.
func (s *cyScope) child() *cyScope {
	c := &cyScope{vars: make(map[string]cyVar, len(s.vars)+1), order: slices.Clone(s.order), frame: s.frame}
	for k, v := range s.vars {
		c.vars[k] = v
	}
	return c
}

func (s *cyScope) define(name string, kind byte) cyVar {
	v := cyVar{slot: s.frame.slot(), kind: kind, use: &cyUse{}}
	if _, ok := s.vars[name]; !ok {
		s.order = append(s.order, name)
	}
	s.vars[name] = v
	return v
}

type cyCompiler struct {
	st *cyStatement
}

func compileError(pos int, format string, args ...any) error {
	return fmt.Errorf("cypher: %s at position %d", fmt.Sprintf(format, args...), pos)
}

// compileStatement checks and compiles a parsed statement.
func compileStatement(q *cyQuery) (*cyStatement, error) {
	c := &cyCompiler{st: &cyStatement{all: q.all, creates: q.clauses[0].kind == clCreate}}
	for part := q; part != nil; part = part.union {
		scope := newScope()
		frame := scope.frame
		ops, cols, err := c.clauses(part.clauses, scope)
		if err != nil {
			return nil, err
		}
		if c.st.writes && q.union != nil {
			return nil, fmt.Errorf("cypher parser: write clauses in UNION are not supported")
		}
		if len(c.st.parts) == 0 {
			c.st.columns = cols
		} else if !slices.Equal(cols, c.st.columns) {
			return nil, fmt.Errorf("cypher: all parts of a UNION must return the same columns: %v and %v", c.st.columns, cols)
		}
		streamGroups(ops)
		c.st.parts = append(c.st.parts, cyPart{ops: ops, frame: frame})
	}
	return c.st, nil
}

// streamGroups finds the first grouping of a chain. Its groups can end early if the
// MATCH at the start scans the nodes that it groups by.
func streamGroups(ops []cyOp) {
	first, ok := ops[0].(*cyMatch)
	if !ok {
		return
	}
	for _, op := range ops[1:] {
		switch op := op.(type) {
		case *cyMatch, *cyUnwind: // keep the order of the rows
			continue
		case *cyProject:
			if op.grouped && op.rank == nil {
				op.first = first
			}
		}
		return
	}
}

// clauses compiles a chain of clauses. The columns are nil without RETURN.
func (c *cyCompiler) clauses(cls []*cyClause, scope *cyScope) ([]cyOp, []string, error) {
	var ops []cyOp
	var columns []string
	lastWrite := -1
	for i, cl := range cls {
		var op cyOp
		var err error
		switch cl.kind {
		case clMatch:
			var m *cyMatch
			m, err = c.match(cl.paths, cl.where, scope, false)
			if err == nil {
				m.optional = cl.optional
				m.anyPath = i+1 < len(cls) && m.allowsAnyPath() && ignoresRepeats(cls[i+1])
				op = m
			}
		case clUnwind:
			var list evalFn
			if err = noAggregate(cl.expr, "UNWIND"); err == nil {
				list, err = c.expr(cl.expr, scope)
			}
			if err == nil {
				if _, taken := scope.vars[cl.name]; taken {
					err = compileError(cl.pos, "variable %q is already defined", cl.name)
				} else {
					op = &cyUnwind{list: list, slot: scope.define(cl.name, 0).slot}
				}
			}
		case clWith, clReturn:
			var next *cyScope
			op, next, err = c.projection(cl, scope)
			if err == nil {
				scope = next
				if cl.kind == clReturn {
					columns = next.order
				}
			}
		default:
			c.st.writes = true
			lastWrite = i
			var w *cyWrite
			if w, err = c.write(cl, scope); err == nil {
				op = w
			}
		}
		if err != nil {
			return nil, nil, err
		}
		ops = append(ops, op)
	}
	if lastWrite >= 0 {
		ops[lastWrite].(*cyWrite).last = true
	}
	return ops, columns, nil
}

// ignoresRepeats reports whether a clause gives the same result if equal rows
// arrive once instead of many times.
func ignoresRepeats(cl *cyClause) bool {
	if cl.kind != clWith && cl.kind != clReturn {
		return false
	}
	var aggs []*ex
	for _, it := range cl.items {
		findAggregates(it.expr, &aggs)
	}
	for _, o := range cl.order {
		findAggregates(o.expr, &aggs)
	}
	for _, a := range aggs {
		if !a.distinct && a.name != "min" && a.name != "max" {
			return false
		}
	}
	return cl.distinct || len(aggs) > 0
}

// ---------------- UNWIND --------------------------------------------------

type cyUnwind struct {
	list evalFn
	slot int
}

func (u *cyUnwind) sink(x *cyExec, next cySink) cySink {
	return cySink{done: next.done, row: func(row []any) error {
		v, err := u.list(x, row)
		if err != nil || isNull(v) {
			return err
		}
		list, ok := plainValue(v).([]any)
		if !ok {
			list = []any{v}
		}
		for _, item := range list {
			if err := x.tick(); err != nil {
				return err
			}
			row[u.slot] = plainValue(item)
			if err := next.row(row); err != nil {
				return err
			}
		}
		return nil
	}}
}

// ---------------- WITH and RETURN -----------------------------------------

type cyAgg struct {
	name     string
	distinct bool
	star     bool
	arg      evalFn
	arg2     evalFn
}

type cyProject struct {
	// Without groups, items and order are computed from the input row. With
	// groups, they are computed from a group row: keys, then aggregates.
	items []evalFn
	order []evalFn
	desc  []bool
	score []bool  // a missing score is lower than any other, not higher
	rank  *cyRank // search functions, computed before

	grouped bool
	keys    []evalFn
	aggs    []cyAgg
	group   *cyFrame
	nodes   []int    // slots of the keys that are nodes
	first   *cyMatch // see streamGroups

	distinct    bool // of the result rows, after grouping
	skip, limit evalFn
	limits      *cyFrame
	where       evalFn
	hidden      evalFn // WHERE computed with the input row
	hiddenAt    int
	out         *cyFrame
}

func isAggregateName(name string) bool {
	switch name {
	case "count", "sum", "avg", "min", "max", "collect", "stdev", "stdevp", "percentilecont", "percentiledisc":
		return true
	}
	return false
}

func findAggregates(e *ex, out *[]*ex) {
	if e == nil {
		return
	}
	if e.kind == exCall && isAggregateName(e.name) {
		*out = append(*out, e)
	}
	for _, a := range e.args {
		findAggregates(a, out)
	}
}

func hasAggregate(e *ex) bool {
	var a []*ex
	findAggregates(e, &a)
	return len(a) > 0
}

func noAggregate(e *ex, where string) error {
	if hasAggregate(e) {
		return compileError(e.pos, "aggregate functions cannot be used in %s", where)
	}
	return nil
}

func (c *cyCompiler) projection(cl *cyClause, scope *cyScope) (cyOp, *cyScope, error) {
	items := cl.items
	if cl.star {
		all := make([]cyItem, 0, len(scope.order)+len(items))
		names := slices.Clone(scope.order)
		if cl.kind == clReturn {
			slices.Sort(names)
		}
		for _, name := range names {
			all = append(all, cyItem{expr: &ex{kind: exVar, name: name, text: name + " "}, name: name})
		}
		if len(all) == 0 && cl.kind == clReturn {
			return nil, nil, compileError(cl.pos, "RETURN * without any variable")
		}
		items = append(all, items...)
	}
	next := newScope()
	aliases := map[string]*ex{}
	p := &cyProject{out: next.frame}
	for _, it := range items {
		if _, twice := next.vars[it.name]; twice {
			return nil, nil, compileError(it.expr.pos, "column %q is returned twice", it.name)
		}
		if from, ok := scope.vars[it.expr.name]; ok && it.expr.kind == exVar {
			v := next.define(it.name, from.kind)
			v.use, v.score = from.use, from.score
			v.use.kept = true
			next.vars[it.name] = v
		} else {
			v := next.define(it.name, 0)
			v.score = isScoreCall(it.expr)
			next.vars[it.name] = v
		}
		aliases[it.name] = it.expr
		p.grouped = p.grouped || hasAggregate(it.expr)
	}
	order := make([]*ex, len(cl.order))
	for i, o := range cl.order {
		order[i] = substitute(o.expr, aliases)
		p.desc = append(p.desc, o.desc)
		p.score = append(p.score, isScoreCall(order[i]) || order[i].kind == exVar && scope.vars[order[i].name].score)
		p.grouped = p.grouped || hasAggregate(order[i])
	}
	if cl.kind == clReturn {
		r := &cyRank{keys: map[string]int{}, similarity: len(order) > 0}
		items = slices.Clone(items)
		for i := range items {
			var err error
			if items[i].expr, err = c.rankCalls(items[i].expr, r, scope); err != nil {
				return nil, nil, err
			}
		}
		for i := range order {
			var err error
			if order[i], err = c.rankCalls(order[i], r, scope); err != nil {
				return nil, nil, err
			}
		}
		if len(r.calls) > 0 {
			p.rank = r // collects the rows
			for _, v := range scope.vars {
				v.use.kept = true
			}
		}
	}
	p.distinct = cl.distinct && p.grouped
	p.grouped = p.grouped || cl.distinct // DISTINCT groups by all columns

	// WITH hands a variable on; what is needed of it shows later.
	column := c.expr
	if cl.kind == clWith {
		column = c.light
	}
	from := scope
	g := &cyGrouping{keys: map[string]int{}}
	if p.grouped {
		for _, it := range items {
			if hasAggregate(it.expr) {
				continue
			}
			if _, ok := g.keys[it.expr.text]; ok {
				continue
			}
			f, err := column(it.expr, scope)
			if err != nil {
				return nil, nil, err
			}
			if v := scope.vars[it.expr.name]; it.expr.kind == exVar && v.kind == 'n' {
				p.nodes = append(p.nodes, v.slot)
			}
			g.keys[it.expr.text] = len(p.keys)
			p.keys = append(p.keys, f)
		}
		from = newScope()
		p.group = from.frame
		p.group.size = len(p.keys)
	}
	exprs := make([]*ex, 0, len(items)+len(order))
	for _, it := range items {
		exprs = append(exprs, it.expr)
	}
	exprs = append(exprs, order...)
	if p.grouped {
		// All aggregates get their slots before any expression is compiled.
		for i, e := range exprs {
			var err error
			if exprs[i], err = c.regroup(e, g, p, scope, nil); err != nil {
				return nil, nil, err
			}
		}
	}
	fns := make([]evalFn, len(exprs))
	for i, e := range exprs {
		compile := c.expr
		if i < len(items) {
			compile = column
		}
		var err error
		if fns[i], err = compile(e, from); err != nil {
			return nil, nil, err
		}
	}
	var err error
	p.items, p.order = fns[:len(items)], fns[len(items):]
	limits := newScope()
	p.limits = limits.frame
	for _, n := range []struct {
		e    *ex
		into *evalFn
	}{{cl.skip, &p.skip}, {cl.limit, &p.limit}} {
		if n.e == nil {
			continue
		}
		if v, ok := n.e.val.(int64); n.e.kind == exLit && (!ok || v < 0) {
			return nil, nil, compileError(n.e.pos, "SKIP and LIMIT need an integer that is not negative")
		}
		if *n.into, err = c.expr(n.e, limits); err != nil {
			return nil, nil, err
		}
	}
	if cl.where != nil {
		if err := noAggregate(cl.where, "WHERE"); err != nil {
			return nil, nil, err
		}
		if p.where, err = c.expr(cl.where, next); err != nil {
			// It may use variables that WITH does not pass on.
			hidden, err2 := c.expr(substitute(cl.where, aliases), scope)
			if p.grouped || err2 != nil {
				return nil, nil, err
			}
			slot := next.frame.slot()
			p.hidden, p.hiddenAt = hidden, slot
			p.where = func(_ *cyExec, row []any) (any, error) { return row[slot], nil }
		}
	}
	return p, next, nil
}

// substitute replaces names of columns in ORDER BY by their expressions.
func substitute(e *ex, aliases map[string]*ex) *ex {
	if e == nil {
		return nil
	}
	if e.kind == exVar {
		if a, ok := aliases[e.name]; ok {
			return a
		}
		return e
	}
	if e.name != "" && (e.kind == exListComp || e.kind == exQuant || e.kind == exReduce) {
		if _, shadowed := aliases[e.name]; shadowed {
			return e
		}
	}
	out := *e
	out.args = make([]*ex, len(e.args))
	for i, a := range e.args {
		out.args[i] = substitute(a, aliases)
	}
	return &out
}

type cyGrouping struct {
	keys map[string]int // text of a grouping expression → slot
}

// regroup rewrites an expression so that it can be computed from a group row.
func (c *cyCompiler) regroup(e *ex, g *cyGrouping, p *cyProject, scope *cyScope, locals []string) (*ex, error) {
	if e == nil {
		return nil, nil
	}
	if slot, ok := g.keys[e.text]; ok && e.text != "" && !mentions(e, locals) {
		return &ex{kind: exSlot, slot: slot, pos: e.pos}, nil
	}
	if e.kind == exCall && isAggregateName(e.name) {
		key := "agg " + e.text
		if slot, ok := g.keys[key]; ok {
			return &ex{kind: exSlot, slot: slot, pos: e.pos}, nil
		}
		a := cyAgg{name: e.name, distinct: e.distinct, star: e.star}
		want := 1
		if strings.HasPrefix(e.name, "percentile") {
			want = 2
		}
		if e.star && e.name != "count" || !e.star && len(e.args) != want {
			return nil, compileError(e.pos, "%s() takes %d argument(s)", e.name2, want)
		}
		for i, arg := range e.args {
			if err := noAggregate(arg, "an aggregate function"); err != nil {
				return nil, err
			}
			compile := c.expr
			if e.name == "count" {
				compile = c.light
			}
			f, err := compile(arg, scope)
			if err != nil {
				return nil, err
			}
			if i == 0 {
				a.arg = f
			} else {
				a.arg2 = f
			}
		}
		slot := p.group.slot()
		p.aggs = append(p.aggs, a)
		g.keys[key] = slot
		return &ex{kind: exSlot, slot: slot, pos: e.pos}, nil
	}
	switch e.kind {
	case exSlot:
		return nil, compileError(e.pos, "a search score is neither aggregated nor a column of its own, so it has no single value per row")
	case exVar:
		if slices.Contains(locals, e.name) {
			return e, nil
		}
		if _, ok := scope.vars[e.name]; !ok {
			return nil, compileError(e.pos, "variable %q is not defined", e.name)
		}
		return nil, compileError(e.pos, "%q is neither aggregated nor a column of its own, so it has no single value per row", e.name)
	case exExists, exCount, exCollect:
		return nil, compileError(e.pos, "a subquery cannot be combined with an aggregate or DISTINCT; compute it in WITH first")
	case exListComp, exQuant:
		locals = append(slices.Clone(locals), e.name)
	case exReduce:
		locals = append(slices.Clone(locals), e.name, e.name2)
	}
	out := *e
	out.args = make([]*ex, len(e.args))
	for i, a := range e.args {
		var err error
		if out.args[i], err = c.regroup(a, g, p, scope, locals); err != nil {
			return nil, err
		}
	}
	return &out, nil
}

func mentions(e *ex, names []string) bool {
	if e == nil || len(names) == 0 {
		return false
	}
	if e.kind == exVar && slices.Contains(names, e.name) {
		return true
	}
	return slices.ContainsFunc(e.args, func(a *ex) bool { return mentions(a, names) })
}

type cyOut struct {
	row  []any
	keys []any
}

func (p *cyProject) sink(x *cyExec, next cySink) cySink {
	s := p.project(x, next)
	if p.rank != nil {
		return p.rank.sink(x, s)
	}
	return s
}

func (p *cyProject) project(x *cyExec, next cySink) cySink {
	var skip, limit int64 = 0, -1
	var setup error
	count := func(f evalFn, into *int64) {
		if f == nil || setup != nil {
			return
		}
		v, err := f(x, make([]any, p.limits.size))
		n, ok := v.(int64)
		if err == nil && (!ok || n < 0) {
			err = fmt.Errorf("cypher exec: SKIP and LIMIT need an integer that is not negative, got %v", v)
		}
		*into, setup = n, err
	}
	count(p.skip, &skip)
	count(p.limit, &limit)

	// deliver applies SKIP, LIMIT and WHERE.
	deliver := func(row []any) error {
		if skip > 0 {
			skip--
			return nil
		}
		if limit == 0 {
			return errStop
		}
		limit--
		if p.where != nil {
			ok, err := x.isTrue(p.where, row)
			if err != nil {
				return err
			}
			if !ok {
				if limit == 0 {
					return errStop
				}
				return nil
			}
		}
		if err := next.row(row); err != nil {
			return err
		}
		if limit == 0 {
			return errStop
		}
		return nil
	}

	var rows []cyOut
	compare := func(a, b []any) int {
		for i := range a {
			c := orderValues(a[i], b[i])
			if p.score[i] {
				c = orderScores(a[i], b[i])
			}
			if c != 0 {
				if p.desc[i] {
					return -c
				}
				return c
			}
		}
		return 0
	}
	sorted := func() {
		slices.SortStableFunc(rows, func(a, b cyOut) int { return compare(a.keys, b.keys) })
	}
	// With ORDER BY and LIMIT most rows cannot be in the result. They are computed
	// in spare and compared with the keys of the last row that still can.
	top := limit > 0 && len(p.order) > 0 && !p.distinct && !x.db.plainReads
	var spare cyOut
	var last []any
	project := func(from []any) error {
		if err := x.tick(); err != nil {
			return err
		}
		out := spare
		if out.row == nil {
			out.row = make([]any, max(p.out.size, len(p.items)))
		}
		var err error
		for i, f := range p.items {
			if out.row[i], err = f(x, from); err != nil {
				return err
			}
		}
		if p.hidden != nil {
			if out.row[p.hiddenAt], err = p.hidden(x, from); err != nil {
				return err
			}
		}
		if len(p.order) == 0 && !p.distinct {
			return deliver(out.row)
		}
		if out.keys == nil {
			out.keys = make([]any, len(p.order))
		}
		for i, f := range p.order {
			if out.keys[i], err = f(x, from); err != nil {
				return err
			}
		}
		if spare = (cyOut{}); last != nil && compare(out.keys, last) >= 0 {
			clear(out.row)
			spare = out
			return nil
		}
		rows = append(rows, out)
		if top {
			// Only the first skip+limit rows can be in the result.
			if keep := skip + limit; int64(len(rows)) > 2*keep+1000 {
				sorted()
				clear(rows[keep:])
				rows = rows[:keep]
				last = rows[keep-1].keys
			}
		}
		return x.checkRows(len(rows))
	}
	finish := func() error {
		if setup != nil {
			return setup
		}
		if p.distinct {
			seen := map[string]bool{}
			var key []byte
			rows = slices.DeleteFunc(rows, func(o cyOut) bool {
				key = key[:0]
				for i := range p.items {
					key = appendValueKey(key, o.row[i])
				}
				if seen[string(key)] {
					return true
				}
				seen[string(key)] = true
				return false
			})
		}
		sorted()
		for _, o := range rows {
			if err := deliver(o.row); err == errStop {
				break
			} else if err != nil {
				return err
			}
		}
		rows = nil
		return next.done()
	}
	if !p.grouped {
		return cySink{row: func(row []any) error {
			if setup != nil {
				return setup
			}
			if limit == 0 {
				return errStop
			}
			return project(row)
		}, done: finish}
	}

	type group struct {
		keys []any
		aggs []aggState
	}
	groups := map[string]*group{}
	var order []*group
	open := func(keys []any) *group {
		g := &group{keys: keys, aggs: make([]aggState, len(p.aggs))}
		order = append(order, g)
		return g
	}
	keyBuf, keys := []byte(nil), make([]any, len(p.keys))
	// emit projects the groups so far.
	ended := false
	emit := func() error {
		if ended {
			return errStop
		}
		row := make([]any, p.group.size)
		for _, g := range order {
			copy(row, g.keys)
			for i := range p.aggs {
				v, err := g.aggs[i].result(&p.aggs[i])
				if err != nil {
					return err
				}
				row[len(g.keys)+i] = v
			}
			if err := project(row); err != nil {
				ended = err == errStop
				return err
			}
		}
		return nil
	}
	by, at := p.scanned(x), NodeID(0)
	return cySink{
		row: func(row []any) error {
			if err := x.tick(); err != nil {
				return err
			}
			if by >= 0 {
				// The scan went on to another node: no group gets more rows.
				if n, ok := row[by].(*Node); ok && n.ID != at {
					if setup != nil {
						return setup
					}
					if err := emit(); err != nil {
						return err
					}
					clear(groups)
					clear(order)
					order, at = order[:0], n.ID
				}
			}
			keyBuf = keyBuf[:0]
			for i, f := range p.keys {
				var err error
				if keys[i], err = f(x, row); err != nil {
					return err
				}
				keyBuf = appendValueKey(keyBuf, keys[i])
			}
			g := groups[string(keyBuf)]
			if g == nil {
				g = open(slices.Clone(keys))
				groups[string(keyBuf)] = g
				if err := x.checkRows(len(order)); err != nil {
					return err
				}
			}
			for i := range p.aggs {
				if err := g.aggs[i].add(x, &p.aggs[i], row); err != nil {
					return err
				}
			}
			return nil
		},
		done: func() error {
			if setup != nil {
				return setup
			}
			if len(order) == 0 && len(p.keys) == 0 {
				open(nil) // count(*) of nothing is 0
			}
			if err := emit(); err != nil && err != errStop {
				return err
			}
			return finish()
		},
	}
}

// scanned returns the slot of the node that a grouping can end its groups with, or
// -1. The rows of one node of the first scan follow each other.
func (p *cyProject) scanned(x *cyExec) int {
	if p.first == nil || x.st.writes || x.db.plainReads || len(p.nodes) == 0 {
		return -1
	}
	if s := x.plan(p.first).steps; len(s) > 0 && s[0].rel < 0 {
		if slot := p.first.nodes[s[0].node].slot; slices.Contains(p.nodes, slot) {
			return slot
		}
	}
	return -1
}

// ---------------- running -------------------------------------------------

// cyExec is one execution of a statement.
type cyExec struct {
	ctx    context.Context
	db     *DB
	st     *cyStatement
	params map[string]any
	view   *cyView
	ticks  int
	stats  *CreateStats
	plans  map[*cyMatch]*matchPlan

	merge   *mergeState // nil without MERGE
	now     int64       // of timestamp()
	vectors map[string]*boundVector
}

// tick ends a long execution when its context is done.
func (x *cyExec) tick() error {
	if x.ticks++; x.ticks&255 == 0 {
		return x.ctx.Err()
	}
	return nil
}

func (x *cyExec) checkRows(n int) error { return x.db.governor.checkRowCount(n) }

func (x *cyExec) isTrue(f evalFn, row []any) (bool, error) {
	v, err := f(x, row)
	if err != nil || isNull(v) {
		return false, err
	}
	b, ok := v.(bool)
	if !ok {
		return false, fmt.Errorf("cypher exec: expected a condition that is true or false, got %s", typeName(v))
	}
	return b, nil
}

func runOps(x *cyExec, ops []cyOp, row []any, last cySink) error {
	s := last
	for i := len(ops) - 1; i >= 0; i-- {
		s = ops[i].sink(x, s)
	}
	if err := s.row(row); err != nil && err != errStop {
		return err
	}
	return s.done()
}

// runStatement executes a compiled statement.
func (db *DB) runStatement(ctx context.Context, st *cyStatement, params map[string]any) (*CypherResult, error) {
	var stats CreateStats
	return db.runStatementStats(ctx, st, params, &stats)
}

func (db *DB) runStatementStats(ctx context.Context, st *cyStatement, params map[string]any, stats *CreateStats) (*CypherResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	values := make(map[string]any, len(st.params))
	if st.explain != ExplainOnly {
		for _, name := range st.params {
			v, err := paramValue(name, binding{values: params})
			if err != nil {
				return nil, err
			}
			values[name] = v
		}
	}
	x := &cyExec{ctx: ctx, db: db, st: st, params: values, stats: stats}
	if st.explain == ExplainOnly {
		return x.explain()
	}
	if !st.writes {
		return x.profiled(x.run)
	}
	if err := db.writeGuard(); err != nil {
		return nil, err
	}
	if !st.merges {
		return x.profiled(x.run)
	}
	return x.profiled(x.runMerging)
}

// profiled adds the plan with the measured time to the result of PROFILE.
func (x *cyExec) profiled(run func() (*CypherResult, error)) (*CypherResult, error) {
	if x.st.explain != ExplainProfile {
		return run()
	}
	plan, err := x.explain()
	if err != nil {
		return nil, err
	}
	start := time.Now()
	res, err := run()
	if err != nil {
		return nil, err
	}
	annotateProfileStats(plan.Plan.Root, len(res.Rows), time.Since(start))
	res.Plan = &QueryPlan{Root: plan.Plan.Root, Profile: true, Result: res}
	return res, nil
}

func (x *cyExec) run() (*CypherResult, error) {
	x.view = newCyView(x.ctx, x.db, x.st.writes)
	defer x.view.close()
	x.plans = map[*cyMatch]*matchPlan{}
	res := &CypherResult{Columns: x.st.columns, Rows: []map[string]any{}}
	if res.Columns == nil {
		res.Columns = []string{}
	}
	seen := map[string]bool{}
	var key []byte
	last := cySink{
		row: func(row []any) error {
			if x.st.columns == nil {
				return nil
			}
			if len(x.st.parts) > 1 && !x.st.all {
				key = key[:0]
				for i := range res.Columns {
					key = appendValueKey(key, row[i])
				}
				if seen[string(key)] {
					return nil
				}
				seen[string(key)] = true
			}
			m := make(map[string]any, len(res.Columns))
			for i, c := range res.Columns {
				if m[c] = row[i]; isNull(row[i]) {
					m[c] = nil
				}
			}
			res.Rows = append(res.Rows, m)
			return x.checkRows(len(res.Rows))
		},
		done: func() error { return nil },
	}
	for _, p := range x.st.parts {
		if err := runOps(x, p.ops, make([]any, p.frame.size), last); err != nil {
			return nil, err
		}
	}
	if err := x.view.flush(x); err != nil {
		return nil, err
	}
	return res, nil
}
