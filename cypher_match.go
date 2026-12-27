package graphdb

import (
	"fmt"
	"maps"
	"slices"
	"strings"
)

// ---------------------------------------------------------------------------
// MATCH for any pattern: a search that binds one node or relationship at a time
// and goes back when something does not fit.
//
// The rules of Cypher that it keeps:
//   - a variable used twice is the same node
//   - within one MATCH no relationship is used twice
//   - every different path is a result of its own, also with *
// ---------------------------------------------------------------------------

type qNode struct {
	name   string
	slot   int
	bound  bool // by an earlier clause
	labels *labelExpr
	load   bool // the node itself is needed, not only its ID
	use    *cyUse
}

type qRel struct {
	name     string
	slot     int
	bound    bool
	from, to int
	dir      Direction
	types    *labelExpr
	varLen   bool
	min, max int
	props    []qProp // of every relationship of a variable length
	load     bool
	unread   bool // variable length: nothing refers to its relationships
	use      *cyUse
	shortest bool
	all      bool
	path     int // shortest: index in paths, or -1
	// exhaustive: a condition refers to the path, so the shortest path that
	// fulfils it is wanted, and not whether the shortest path fulfils it.
	exhaustive bool
}

type qProp struct {
	name  string
	value evalFn
}

type qPath struct {
	slot  int
	use   *cyUse
	nodes []int
	rels  []int
}

// qCond is one condition, checked as soon as the slots it needs are filled.
type qCond struct {
	fn   evalFn
	deps []int // slots of this MATCH
	seek *qSeek
	text string
}

// qSeek says that a condition can be answered by an index on a node property.
type qSeek struct {
	node  int
	prop  string
	op    string // =, <, <=, >, >=, IN, STARTS; "id =" and "id IN" compare id(node)
	value evalFn
	deps  []int
}

type cyMatch struct {
	nodes    []qNode
	rels     []qRel
	paths    []qPath
	conds    []qCond
	optional bool
	anyPath  bool // the rest of the statement does not care how often a row appears
	slots    []int
}

func (m *cyMatch) allowsAnyPath() bool {
	return len(m.rels) == 1 && m.rels[0].varLen && m.rels[0].name == "" && len(m.paths) == 0 && !m.rels[0].shortest
}

// match compiles the pattern of a MATCH, a MERGE or a subquery.
func (c *cyCompiler) match(paths []cyPath, where *ex, scope *cyScope, merge bool) (*cyMatch, error) {
	m := &cyMatch{}
	before := map[string]cyVar{}
	maps.Copy(before, scope.vars)
	nodeOf := map[string]int{}
	produced := map[string]int{} // variable → slot, including internal ones
	var conds []*ex
	add := func(name string, kind byte, pos int) (string, cyVar, bool, error) {
		if name == "" {
			name = fmt.Sprintf(" %d", scope.frame.size)
			v := cyVar{slot: scope.frame.slot(), kind: kind, use: &cyUse{}}
			scope.vars[name] = v // no source text can name it
			produced[name] = v.slot
			m.slots = append(m.slots, v.slot)
			return name, v, false, nil
		}
		if v, ok := before[name]; ok {
			if v.kind != 0 && v.kind != kind {
				return name, v, true, compileError(pos, "variable %q is already defined as something else", name)
			}
			return name, v, true, nil
		}
		if _, ok := produced[name]; ok {
			return name, scope.vars[name], false, compileError(pos, "variable %q is already defined as something else", name)
		}
		v := scope.define(name, kind)
		produced[name] = v.slot
		m.slots = append(m.slots, v.slot)
		return name, v, false, nil
	}
	inline := func(name string, props *ex) error {
		if props == nil {
			return nil
		}
		if props.kind != exMap {
			return compileError(props.pos, "a parameter as the properties of a pattern can only be used in CREATE")
		}
		for i, key := range props.keys {
			if v := props.args[i]; v.kind == exCall && v.name == vectorFuncNew {
				return compileError(v.pos, "a pattern cannot match a vector; rank with vector.similarity.cosine()")
			}
			of := &ex{kind: exVar, name: name, text: name + " ", pos: props.pos}
			prop := &ex{kind: exProp, name: key, args: []*ex{of}, text: name + " . " + key + " ", pos: props.pos}
			conds = append(conds, &ex{kind: exBin, name: "=", args: []*ex{prop, props.args[i]}, pos: props.pos})
		}
		return nil
	}
	// Relationship names first: a node cannot have the name of a relationship.
	for _, p := range paths {
		var ids, rels []int
		if p.shortest && merge {
			return nil, compileError(p.nodes[0].pos, "shortestPath cannot be used here")
		}
		for _, n := range p.nodes {
			i, again := nodeOf[n.name]
			if n.name == "" || !again {
				name, v, bound, err := add(n.name, 'n', n.pos)
				if err != nil {
					return nil, err
				}
				i = len(m.nodes)
				m.nodes = append(m.nodes, qNode{name: n.name, slot: v.slot, bound: bound, load: n.name != "", labels: n.labels, use: v.use})
				if bound && n.labels != nil {
					v.use.labels = true
				}
				if n.name != "" {
					nodeOf[n.name] = i
				}
				if err := inline(name, n.props); err != nil {
					return nil, err
				}
			} else {
				if n.labels != nil {
					m.nodes[i].use.labels = true
					if m.nodes[i].labels == nil {
						m.nodes[i].labels = n.labels
					} else {
						m.nodes[i].labels = &labelExpr{op: '&', args: []*labelExpr{m.nodes[i].labels, n.labels}}
					}
				}
				if err := inline(n.name, n.props); err != nil {
					return nil, err
				}
			}
			ids = append(ids, i)
		}
		for i, r := range p.rels {
			kind := byte('r')
			if r.varLen && !p.shortest || p.shortest {
				kind = 'l'
			}
			if merge && r.varLen {
				return nil, compileError(r.pos, "a relationship of variable length cannot be used in MERGE")
			}
			var name string
			var v cyVar
			var bound bool
			var err error
			if j := slices.IndexFunc(m.rels, func(q qRel) bool { return r.name != "" && q.name == r.name }); j >= 0 {
				// The same relationship twice in one MATCH: never a result.
				conds = append(conds, &ex{kind: exLit, val: false})
				name, v, _, err = add("", kind, r.pos)
			} else {
				name, v, bound, err = add(r.name, kind, r.pos)
			}
			if err != nil {
				return nil, err
			}
			if bound && (kind == 'l' || v.kind == 'l') {
				return nil, compileError(r.pos, "relationship %q of variable length is already defined", r.name)
			}
			q := qRel{name: r.name, slot: v.slot, bound: bound, from: ids[i], to: ids[i+1], dir: r.dir, types: r.types,
				varLen: kind == 'l', min: r.min, max: r.max, load: r.name != "", use: v.use, shortest: p.shortest, all: p.all, path: -1}
			q.unread = q.varLen && !p.shortest && r.name == "" && p.name == "" && r.props == nil
			switch {
			case r.props == nil:
			case q.varLen:
				if r.props.kind != exMap {
					return nil, compileError(r.pos, "a parameter as the properties of a pattern can only be used in CREATE")
				}
				q.load = true
				for k, key := range r.props.keys {
					f, err := c.expr(r.props.args[k], scope)
					if err != nil {
						return nil, err
					}
					v.use.needProp(key)
					q.props = append(q.props, qProp{name: key, value: f})
				}
			default:
				q.load = true
				if err := inline(name, r.props); err != nil {
					return nil, err
				}
			}
			// Of the paths that are long enough, the shortest.
			q.exhaustive = p.shortest && r.min > 1
			rels = append(rels, len(m.rels))
			m.rels = append(m.rels, q)
		}
		if p.name != "" {
			_, v, bound, err := add(p.name, 'p', p.nodes[0].pos)
			if err == nil && bound {
				err = compileError(p.nodes[0].pos, "variable %q is already defined", p.name)
			}
			if err != nil {
				return nil, err
			}
			for _, i := range ids {
				v.use.parts = append(v.use.parts, m.nodes[i].use)
				m.nodes[i].load = true
				m.nodes[i].use.kept = true
			}
			for _, i := range rels {
				v.use.parts = append(v.use.parts, m.rels[i].use)
				m.rels[i].load = true
				if p.shortest {
					m.rels[i].path = len(m.paths)
				}
			}
			m.paths = append(m.paths, qPath{slot: v.slot, use: v.use, nodes: ids, rels: rels})
		}
	}
	if where != nil {
		if err := noAggregate(where, "WHERE"); err != nil {
			return nil, err
		}
		conds = append(conds, conjuncts(where)...)
	}
	for _, e := range conds {
		f, err := c.expr(e, scope)
		if err != nil {
			return nil, err
		}
		q := qCond{fn: f, deps: slotsOf(e, produced), text: strings.TrimSpace(e.text)}
		if q.seek, err = c.seek(e, m, scope, produced); err != nil {
			return nil, err
		}
		for i := range m.nodes {
			if slices.Contains(q.deps, m.nodes[i].slot) {
				m.nodes[i].load = true
			}
		}
		for i := range m.rels {
			r := &m.rels[i]
			if slices.Contains(q.deps, r.slot) || r.path >= 0 && slices.Contains(q.deps, m.paths[r.path].slot) {
				r.load = true
				r.exhaustive = r.exhaustive || r.shortest
			}
		}
		m.conds = append(m.conds, q)
	}
	return m, nil
}

func conjuncts(e *ex) []*ex {
	if e.kind == exBin && e.name == "AND" {
		return append(conjuncts(e.args[0]), conjuncts(e.args[1])...)
	}
	return []*ex{e}
}

// slotsOf returns the slots of an expression's variables. It may return too many.
func slotsOf(e *ex, produced map[string]int) []int {
	seen := map[int]bool{}
	var walk func(e *ex)
	add := func(name string) {
		if s, ok := produced[name]; ok && name != "" {
			seen[s] = true
		}
	}
	var clauses func(cls []*cyClause)
	clauses = func(cls []*cyClause) {
		for _, cl := range cls {
			for _, p := range cl.paths {
				for _, n := range p.nodes {
					add(n.name)
					walk(n.props)
				}
				for _, r := range p.rels {
					add(r.name)
					walk(r.props)
				}
			}
			walk(cl.where)
			walk(cl.expr)
			for _, it := range cl.items {
				walk(it.expr)
			}
			for _, o := range cl.order {
				walk(o.expr)
			}
			if cl.star {
				for name := range produced {
					add(name)
				}
			}
		}
	}
	walk = func(e *ex) {
		if e == nil {
			return
		}
		if e.kind == exVar {
			add(e.name)
		}
		for _, a := range e.args {
			walk(a)
		}
		if e.sub != nil {
			clauses(e.sub.clauses)
		}
	}
	walk(e)
	return slices.Sorted(maps.Keys(seen))
}

// seek recognises a condition that an index can answer.
func (c *cyCompiler) seek(e *ex, m *cyMatch, scope *cyScope, produced map[string]int) (*qSeek, error) {
	if e.kind != exBin {
		return nil, nil
	}
	op, prop, value := e.name, e.args[0], e.args[1]
	flip := map[string]string{"=": "=", "<": ">", "<=": ">=", ">": "<", ">=": "<="}
	nodeAt := func(p *ex) int {
		id := p.kind == exCall && p.name == "id" && len(p.args) == 1
		if !id && p.kind != exProp || p.args[0].kind != exVar {
			return -1
		}
		v, ok := scope.vars[p.args[0].name]
		if !ok {
			return -1
		}
		return slices.IndexFunc(m.nodes, func(n qNode) bool { return n.slot == v.slot && !n.bound })
	}
	at := nodeAt(prop)
	if at < 0 || slices.Contains(slotsOf(value, produced), m.nodes[at].slot) {
		if op = flip[op]; op == "" {
			return nil, nil
		}
		prop, value = value, prop
		if at = nodeAt(prop); at < 0 || slices.Contains(slotsOf(value, produced), m.nodes[at].slot) {
			return nil, nil
		}
	}
	if op != "IN" && op != "STARTS" && flip[op] == "" {
		return nil, nil
	}
	if prop.kind == exCall {
		if op != "=" && op != "IN" {
			return nil, nil
		}
		op = "id " + op
	}
	f, err := c.expr(value, scope)
	if err != nil {
		return nil, err
	}
	return &qSeek{node: at, prop: prop.name, op: op, value: f, deps: slotsOf(value, produced)}, nil
}

// ---------------- planning ------------------------------------------------

type matchStep struct {
	// A step finds a node by itself (rel < 0) or follows a relationship from a
	// node that is bound already.
	node    int
	rel     int
	reverse bool // from the end of the pattern to its start

	how   string // scan: unique, composite, index, range, label or all
	label string
	prop  string
	seeks []*qSeek
	eq    *qSeek // a property that must have a value, if known

	conds []int
}

type matchPlan struct {
	first []int // conditions that depend on earlier clauses only
	steps []matchStep
	last  []int // conditions on paths
}

func (x *cyExec) plan(m *cyMatch) *matchPlan {
	if p := x.plans[m]; p != nil {
		return p
	}
	p := &matchPlan{}
	known := map[int]bool{} // slots
	bound := make([]bool, len(m.nodes))
	used := make([]bool, len(m.conds))
	relDone := make([]bool, len(m.rels))
	for i, n := range m.nodes {
		bound[i] = n.bound
	}
	ready := func(deps []int) bool {
		for _, d := range deps {
			if !known[d] {
				return false
			}
		}
		return true
	}
	take := func() (out []int) {
		for i := range m.conds {
			if !used[i] && ready(m.conds[i].deps) {
				used[i] = true
				out = append(out, i)
			}
		}
		return out
	}
	p.first = take()
	reached := func(i int) {
		bound[i] = true
		known[m.nodes[i].slot] = true
	}
	for {
		best, rank := matchStep{rel: -1}, 100
		for i := range m.rels {
			if relDone[i] {
				continue
			}
			r := &m.rels[i]
			from, to := bound[r.from], bound[r.to]
			if !from && !to || r.shortest && !(from && to) {
				continue
			}
			k := 1
			if from && to {
				k = 0
			}
			if r.varLen {
				k += 2
			}
			if k < rank {
				rank, best = k, matchStep{rel: i, node: r.to, reverse: !from}
				if best.reverse {
					best.node = r.from
				}
			}
		}
		if best.rel < 0 {
			for i := range m.nodes {
				if bound[i] {
					continue
				}
				if s, k := x.start(m, i, ready); k < rank {
					rank, best = k, s
				}
			}
			if rank == 100 {
				break
			}
		}
		if best.rel >= 0 {
			r := &m.rels[best.rel]
			relDone[best.rel] = true
			known[r.slot] = true
			if r.path >= 0 {
				known[m.paths[r.path].slot] = true
			}
		}
		reached(best.node)
		best.conds = take()
		p.steps = append(p.steps, best)
	}
	for _, path := range m.paths {
		known[path.slot] = true
	}
	p.last = take()
	x.plans[m] = p
	return p
}

// start chooses the cheapest way to find a node without following a
// relationship. A lower rank is better.
func (x *cyExec) start(m *cyMatch, node int, ready func([]int) bool) (matchStep, int) {
	s := matchStep{node: node, rel: -1, how: "all"}
	rank := 60
	labels := m.nodes[node].labels.required()
	if len(labels) > 0 {
		s.how, s.label, rank = "label", labels[0], 50
	}
	equal := map[string]*qSeek{}
	try := func(k int, how, label, prop string, seeks ...*qSeek) {
		if k < rank {
			rank, s.how, s.label, s.prop, s.seeks = k, how, label, prop, seeks
		}
	}
	filters := 0
	var ranges []*qSeek
	for i := range m.conds {
		q := m.conds[i].seek
		if q == nil || q.node != node || !ready(q.deps) {
			continue
		}
		filters++
		if strings.HasPrefix(q.op, "id ") {
			try(0, "id", "", "id", q)
			continue
		}
		if q.op == "=" {
			equal[q.prop] = q
			s.eq = q
			for _, l := range labels {
				if x.db.HasUniqueConstraint(l, q.prop) {
					try(1, "unique", l, q.prop, q)
				}
			}
		}
		if !x.db.HasRangeIndex(q.prop) {
			continue
		}
		switch q.op {
		case "=":
			try(3, "index", "", q.prop, q)
		case "IN":
			try(4, "index", "", q.prop, q)
		default:
			ranges = append(ranges, q)
		}
	}
	if len(equal) > 1 {
		x.db.compositeIndexes.Range(func(_, v any) bool {
			def := v.(compositeIndexDef)
			var seeks []*qSeek
			for _, p := range def.Properties {
				if q := equal[p]; q != nil {
					seeks = append(seeks, q)
				}
			}
			if len(seeks) == len(def.Properties) {
				try(2, "composite", "", strings.Join(def.Properties, ","), seeks...)
			}
			return true
		})
	}
	for _, q := range ranges {
		var same []*qSeek
		for _, o := range ranges {
			if o.prop == q.prop {
				same = append(same, o)
			}
		}
		k := 20
		if len(same) > 1 {
			k = 10
		}
		try(k, "range", "", q.prop, same...)
	}
	if rank >= 50 && filters > 0 {
		rank -= 5 // among scans, one that keeps few nodes is the better start
	}
	return s, rank
}

// ---------------- execution -----------------------------------------------

type matcher struct {
	x    *cyExec
	m    *cyMatch
	plan *matchPlan
	row  []any
	ids  []NodeID
	used []EdgeID
	hops [][]*Edge // of variable-length relationships
	emit func() error

	scanned bool
}

func (m *cyMatch) sink(x *cyExec, next cySink) cySink {
	plan := x.plan(m)
	mt := &matcher{x: x, m: m, plan: plan, ids: make([]NodeID, len(m.nodes)), hops: make([][]*Edge, len(m.rels))}
	return cySink{done: next.done, row: func(row []any) error {
		found := false
		err := mt.run(row, func() error {
			found = true
			return next.row(row)
		})
		if err != nil || found || !m.optional {
			return err
		}
		for _, s := range m.slots {
			row[s] = nil
		}
		return next.row(row)
	}}
}

// run calls emit for every match. The variables of the pattern are then in row.
func (mt *matcher) run(row []any, emit func() error) error {
	mt.row, mt.emit, mt.used = row, emit, mt.used[:0]
	for i := range mt.m.nodes {
		q := &mt.m.nodes[i]
		if !q.bound {
			continue
		}
		if isNull(row[q.slot]) {
			return nil
		}
		n, ok := row[q.slot].(*Node)
		if !ok {
			return fmt.Errorf("cypher exec: %q is %s, not a node", q.name, typeName(row[q.slot]))
		}
		mt.ids[i] = n.ID
		if !q.labels.match(n.hasLabel) {
			return nil
		}
	}
	for i := range mt.m.rels {
		if q := &mt.m.rels[i]; q.bound {
			if isNull(row[q.slot]) {
				return nil
			}
			if _, ok := row[q.slot].(*Edge); !ok {
				return fmt.Errorf("cypher exec: %q is %s, not a relationship", q.name, typeName(row[q.slot]))
			}
		}
	}
	if ok, err := mt.check(mt.plan.first); !ok {
		return err
	}
	return mt.step(0)
}

// scanAhead is the first step of a read that scans a label or all nodes: it reads
// the nodes in blocks, on several cores, and continues with one after the other
// in the same order. Blocks start small, as a LIMIT may stop the scan early. Only
// for the first scan of a pattern: if it runs for many rows, cyView remembers
// the nodes.
func (mt *matcher) scanAhead(s *matchStep) (handled bool, err error) {
	v, q := mt.x.view, &mt.m.nodes[s.node]
	if v.writes || v.db.plainReads || s.how != "label" && s.how != "all" || !q.load || q.use == nil {
		return false, nil
	}
	all := q.use.all
	// The label index has only nodes with the label.
	labels := all || q.use.labels || q.labels != nil && !(s.how == "label" && q.labels.isOnly(s.label))
	props := q.use.props
	if all {
		props = nil
	} else if len(props) == 0 && !labels {
		return false, nil
	}
	// Without rows that keep a node, the next block uses the same objects.
	reuse := !all && !q.use.kept
	var ids []NodeID
	var nodes []Node
	var found []bool
	size := 256
	flush := func() error {
		if n := len(ids); !reuse || cap(nodes) < n {
			nodes, found = make([]Node, n), make([]bool, n)
		} else {
			nodes, found = nodes[:n], found[:n]
		}
		err := inParallel(len(ids), func(from, to int) error {
			readers := make([]*txReader, len(v.db.shards))
			ordered := make([]*orderedNodeLookup, len(v.db.shards)) // the IDs of a shard ascend
			for i := from; i < to; i++ {
				sh := slices.Index(v.db.shards, v.db.shardFor(ids[i]))
				if readers[sh] == nil {
					readers[sh] = newTxReader(v.txs[sh])
					ordered[sh] = newOrderedNodeLookup(v.txs[sh].Bucket(bucketNodes))
				}
				var err error
				if found[i], err = readers[sh].fill(ordered[sh].get(ids[i]), &nodes[i], ids[i], all || len(props) > 0, labels, props); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
		for i := range nodes {
			n := &nodes[i]
			if !found[i] || labels && !q.labels.match(n.hasLabel) {
				continue
			}
			mt.ids[s.node], mt.row[q.slot] = ids[i], n
			if ok, err := mt.check(s.conds); err != nil {
				return err
			} else if !ok {
				continue
			}
			if err := mt.step(1); err != nil {
				return err
			}
		}
		ids, size = ids[:0], min(2*size, 4096)
		return mt.x.ctx.Err()
	}
	for i := range v.db.shards { // open the transactions
		if _, err := v.reader(v.db.shards[i]); err != nil {
			return true, err
		}
	}
	err = mt.x.scan(s, mt.row, func(id NodeID) error {
		if ids = append(ids, id); len(ids) < size {
			return nil
		}
		return flush()
	})
	if err != nil {
		return true, err
	}
	return true, flush()
}

func (n *Node) hasLabel(l string) bool { return slices.Contains(n.Labels, l) }

func (mt *matcher) check(conds []int) (bool, error) {
	for _, i := range conds {
		ok, err := mt.x.isTrue(mt.m.conds[i].fn, mt.row)
		if !ok || err != nil {
			return false, err
		}
	}
	return true, nil
}

func (mt *matcher) step(k int) error {
	if err := mt.x.tick(); err != nil {
		return err
	}
	if k == len(mt.plan.steps) {
		for _, p := range mt.m.paths {
			if !mt.m.rels0Shortest(p) {
				mt.row[p.slot] = mt.path(p)
			}
		}
		if ok, err := mt.check(mt.plan.last); !ok {
			return err
		}
		return mt.emit()
	}
	s := &mt.plan.steps[k]
	if s.rel < 0 {
		if k == 0 && !mt.scanned {
			mt.scanned = true
			if handled, err := mt.scanAhead(s); handled {
				return err
			}
		}
		return mt.x.scan(s, mt.row, func(id NodeID) error {
			ok, err := mt.bind(s.node, id)
			if err == nil && ok {
				ok, err = mt.check(s.conds)
			}
			if err != nil || !ok {
				return err
			}
			return mt.step(k + 1)
		})
	}
	r := &mt.m.rels[s.rel]
	from, to, dir := r.from, r.to, r.dir
	if s.reverse {
		from, to, dir = to, from, oppositeDirection(dir)
	}
	// The end may be bound already: by an earlier clause or by a step before.
	end := mt.isBound(k, to)
	switch {
	case r.shortest:
		return mt.shortest(k, s, r)
	case r.varLen && mt.m.anyPath:
		return mt.anyPath(k, s, r, from, to, dir, end)
	case r.varLen:
		return mt.trails(r, mt.ids[from], dir, r.min, r.max, func(at NodeID, hops []*Edge) error {
			if end && at != mt.ids[to] {
				return nil
			}
			if ok, err := mt.bindIf(!end, to, at); !ok {
				return err
			}
			if !r.unread {
				hops = slices.Clone(hops)
				if s.reverse {
					slices.Reverse(hops)
				}
				mt.setHops(s.rel, hops)
			}
			if ok, err := mt.check(s.conds); !ok {
				return err
			}
			return mt.step(k + 1)
		})
	}
	var want EdgeID
	if r.bound {
		want = mt.row[r.slot].(*Edge).ID
	}
	return mt.x.view.adjacent(mt.ids[from], dir, r.types, func(a adjEntry) error {
		if slices.Contains(mt.used, a.edge) || r.bound && a.edge != want {
			return nil
		}
		at := a.other(mt.ids[from])
		if end && at != mt.ids[to] {
			return nil
		}
		if ok, err := mt.bindIf(!end, to, at); !ok {
			return err
		}
		if !r.bound {
			if r.load {
				e, err := mt.x.view.loadEdge(a, r.use)
				if err != nil || e == nil {
					return err
				}
				mt.row[r.slot] = e
			} else {
				mt.row[r.slot] = nil
			}
		}
		if ok, err := mt.check(s.conds); !ok {
			return err
		}
		mt.used = append(mt.used, a.edge)
		err := mt.step(k + 1)
		mt.used = mt.used[:len(mt.used)-1]
		return err
	})
}

// rels0Shortest reports whether the search of a shortest path fills p.
func (m *cyMatch) rels0Shortest(p qPath) bool { return len(p.rels) == 1 && m.rels[p.rels[0]].shortest }

func (mt *matcher) isBound(k, node int) bool {
	if mt.m.nodes[node].bound {
		return true
	}
	for _, s := range mt.plan.steps[:k] {
		if s.node == node {
			return true
		}
	}
	return false
}

func (mt *matcher) bindIf(needed bool, node int, id NodeID) (bool, error) {
	if !needed {
		return true, nil
	}
	return mt.bind(node, id)
}

// bind puts a node into its slot and reports whether its labels fit.
func (mt *matcher) bind(i int, id NodeID) (bool, error) {
	q := &mt.m.nodes[i]
	mt.ids[i] = id
	if !q.load && q.labels == nil {
		return true, nil
	}
	n, err := mt.x.view.load(id, q.use, q.labels != nil)
	if err != nil || n == nil || !q.labels.match(n.hasLabel) {
		return false, err
	}
	mt.row[q.slot] = n
	return true, nil
}

func (mt *matcher) setHops(rel int, hops []*Edge) {
	mt.hops[rel] = hops
	r := &mt.m.rels[rel]
	list := make([]any, len(hops))
	for i, e := range hops {
		list[i] = e
	}
	mt.row[r.slot] = list
}

func (mt *matcher) path(p qPath) *PathValue {
	first := mt.row[mt.m.nodes[p.nodes[0]].slot].(*Node)
	out := &PathValue{Nodes: []*Node{first}}
	at := first
	for i, ri := range p.rels {
		r := &mt.m.rels[ri]
		if !r.varLen {
			at = mt.row[mt.m.nodes[p.nodes[i+1]].slot].(*Node)
			out.Edges = append(out.Edges, mt.row[r.slot].(*Edge))
			out.Nodes = append(out.Nodes, at)
			continue
		}
		mt.follow(out, mt.hops[ri], p.use)
		at = out.Nodes[len(out.Nodes)-1]
	}
	return out
}

// follow extends a path by relationships.
func (mt *matcher) follow(p *PathValue, hops []*Edge, use *cyUse) {
	for _, e := range hops {
		at := p.Nodes[len(p.Nodes)-1].ID
		next := e.To
		if at == e.To {
			next = e.From
		}
		n, err := mt.x.view.load(next, use, false)
		if err != nil || n == nil {
			n = &Node{ID: next}
		}
		p.Edges, p.Nodes = append(p.Edges, e), append(p.Nodes, n)
	}
}

const maxHops = 100_000

// someEdge stands for the relationships that nobody reads.
var someEdge = &Edge{}

// allowed loads a relationship of a variable length and checks its properties.
func (mt *matcher) allowed(r *qRel, a adjEntry) (*Edge, error) {
	if r.unread {
		return someEdge, nil
	}
	if !r.load {
		return &Edge{ID: a.edge, From: a.from, To: a.to, Label: a.label}, nil
	}
	e, err := mt.x.view.loadEdge(a, r.use)
	if err != nil || e == nil {
		return nil, err
	}
	for _, p := range r.props {
		v, err := p.value(mt.x, mt.row)
		if err != nil || equalValues(e.Props[p.name], v) != true {
			return nil, err
		}
	}
	return e, nil
}

// trails calls fn for every path from a node that uses no relationship twice.
// hops is reused.
func (mt *matcher) trails(r *qRel, from NodeID, dir Direction, min, max int, fn func(at NodeID, hops []*Edge) error) error {
	base := len(mt.used)
	var hops []*Edge
	var walk func(at NodeID) error
	walk = func(at NodeID) error {
		if err := mt.x.tick(); err != nil {
			return err
		}
		if len(hops) >= min {
			if err := fn(at, hops); err != nil {
				return err
			}
		}
		if max >= 0 && len(hops) >= max {
			return nil
		}
		if len(hops) >= maxHops {
			return fmt.Errorf("cypher exec: a path is longer than %d relationships; give a maximum length", maxHops)
		}
		return mt.x.view.adjacent(at, dir, r.types, func(a adjEntry) error {
			if slices.Contains(mt.used, a.edge) {
				return nil
			}
			e, err := mt.allowed(r, a)
			if err != nil || e == nil {
				return err
			}
			mt.used, hops = append(mt.used, a.edge), append(hops, e)
			err = walk(a.other(at))
			mt.used, hops = mt.used[:len(mt.used)-1], hops[:len(hops)-1]
			return err
		})
	}
	err := walk(from)
	mt.used = mt.used[:base]
	return err
}

// anyPath finds every end of a variable length once instead of once per path, in
// time proportional to the graph and not to the number of paths. The pattern has
// no other relationship, and nobody asks for the paths.
func (mt *matcher) anyPath(k int, s *matchStep, r *qRel, from, to int, dir Direction, end bool) error {
	start := mt.ids[from]
	mt.row[r.slot] = nil
	found := func(at NodeID) error {
		if end && at != mt.ids[to] {
			return nil
		}
		if ok, err := mt.bindIf(!end, to, at); !ok {
			return err
		}
		if ok, err := mt.check(s.conds); !ok {
			return err
		}
		return mt.step(k + 1)
	}
	if r.min > 1 {
		// The shortest path may be too short while a longer one exists.
		seen := map[NodeID]bool{}
		return mt.trails(r, start, dir, r.min, r.max, func(at NodeID, _ []*Edge) error {
			if seen[at] {
				return nil
			}
			seen[at] = true
			return found(at)
		})
	}
	// reach visits every node except start in the order of distance.
	reach := func(first NodeID, without EdgeID, depth int, visit func(at NodeID) error) error {
		seen := map[NodeID]bool{first: true}
		level := []NodeID{first}
		for ; len(level) > 0 && (r.max < 0 || depth < r.max); depth++ {
			var next []NodeID
			for _, at := range level {
				err := mt.x.view.adjacent(at, dir, r.types, func(a adjEntry) error {
					to := a.other(at)
					if a.edge == without && without != 0 || seen[to] {
						return nil
					}
					if e, err := mt.allowed(r, a); err != nil || e == nil {
						return err
					}
					if err := mt.x.tick(); err != nil {
						return err
					}
					seen[to] = true
					next = append(next, to)
					return visit(to)
				})
				if err != nil {
					return err
				}
			}
			level = next
		}
		return nil
	}
	if r.min == 0 {
		if err := found(start); err != nil {
			return err
		}
	}
	if err := reach(start, 0, 0, found); err != nil || r.min == 0 {
		return err
	}
	if end && mt.ids[to] != start {
		return nil
	}
	// Is there a way back to the start that uses no relationship twice?
	back := false
	err := mt.x.view.adjacent(start, dir, r.types, func(a adjEntry) error {
		if r.max == 0 {
			return nil
		}
		if e, err := mt.allowed(r, a); err != nil || e == nil {
			return err
		}
		first := a.other(start)
		if first == start {
			back = true
			return errStop
		}
		return reach(first, a.edge, 1, func(at NodeID) error {
			if at == start {
				back = true
				return errStop
			}
			return nil
		})
	})
	if err != nil && err != errStop {
		return err
	}
	if back {
		return found(start)
	}
	return nil
}

// shortest handles shortestPath() and allShortestPaths(). Both ends are bound.
func (mt *matcher) shortest(k int, s *matchStep, r *qRel) error {
	from, to := mt.ids[r.from], mt.ids[r.to]
	if from == to && r.min > 0 {
		return fmt.Errorf("cypher exec: shortestPath needs two different nodes; use *0.. to allow a path of length 0")
	}
	first, _ := mt.x.view.load(from, mt.m.nodes[r.from].use, false)
	found := func(hops []*Edge) (bool, error) {
		hops = slices.Clone(hops)
		mt.setHops(s.rel, hops)
		if r.path >= 0 {
			p := &PathValue{Nodes: []*Node{first}}
			mt.follow(p, hops, mt.m.paths[r.path].use)
			mt.row[mt.m.paths[r.path].slot] = p
		}
		ok, err := mt.check(s.conds)
		if err == nil && ok {
			err = mt.step(k + 1)
		}
		return ok, err
	}
	if r.exhaustive {
		for n := r.min; r.max < 0 || n <= r.max; n++ {
			any, ok := false, false
			err := mt.trails(r, from, r.dir, n, n, func(at NodeID, hops []*Edge) error {
				any = true
				if at != to || ok && !r.all {
					return nil
				}
				fits, err := found(hops)
				ok = ok || fits
				return err
			})
			if err != nil || ok || !any {
				return err
			}
		}
		return nil
	}
	if from == to {
		_, err := found(nil)
		return err
	}
	// Breadth first; parents holds the relationships by which a node was reached
	// on a shortest way.
	type parent struct {
		node NodeID
		edge *Edge
	}
	parents := map[NodeID][]parent{from: nil}
	dist := map[NodeID]int{from: 0}
	level := []NodeID{from}
	for depth := 1; len(level) > 0 && (r.max < 0 || depth <= r.max); depth++ {
		var next []NodeID
		for _, at := range level {
			err := mt.x.view.adjacent(at, r.dir, r.types, func(a adjEntry) error {
				if err := mt.x.tick(); err != nil {
					return err
				}
				other := a.other(at)
				d, seen := dist[other]
				if seen && (d < depth || !r.all) {
					return nil
				}
				e, err := mt.allowed(r, a)
				if err != nil || e == nil {
					return err
				}
				if !seen {
					dist[other] = depth
					next = append(next, other)
				}
				parents[other] = append(parents[other], parent{at, e})
				if other == to && !r.all {
					return errStop
				}
				return nil
			})
			if err == errStop {
				break
			} else if err != nil {
				return err
			}
		}
		if _, ok := dist[to]; ok {
			hops := make([]*Edge, depth)
			var back func(at NodeID, i int) error
			back = func(at NodeID, i int) error {
				if i < 0 {
					_, err := found(hops)
					return err
				}
				for _, p := range parents[at] {
					hops[i] = p.edge
					if err := back(p.node, i-1); err != nil {
						return err
					}
				}
				return nil
			}
			return back(to, depth-1)
		}
		level = next
	}
	return nil
}

// ---------------- EXPLAIN -------------------------------------------------

// explain describes how the statement would run, without running it.
func (x *cyExec) explain() (*CypherResult, error) {
	x.plans = map[*cyMatch]*matchPlan{}
	var root *PlanNode
	for _, part := range x.st.parts {
		node := x.explainOps(part.ops)
		if root == nil {
			root = node
		} else {
			root = &PlanNode{Operator: "Union", Children: []*PlanNode{root, node}}
		}
	}
	root = &PlanNode{Operator: OpProduceResult, Details: strings.Join(x.st.columns, ", "), Children: []*PlanNode{root}}
	return &CypherResult{Plan: &QueryPlan{Root: root}}, nil
}

func (x *cyExec) explainOps(ops []cyOp) *PlanNode {
	var at *PlanNode
	push := func(op PlanOperator, details string) {
		n := &PlanNode{Operator: op, Details: details}
		if at != nil {
			n.Children = []*PlanNode{at}
		}
		at = n
	}
	for _, op := range ops {
		switch o := op.(type) {
		case *cyMatch:
			x.explainMatch(o, push)
		case *cyUnwind:
			push("Unwind", "")
		case *cyProject:
			switch {
			case len(o.aggs) > 0:
				push("Aggregation", fmt.Sprintf("%d grouping, %d aggregate", len(o.keys), len(o.aggs)))
			case o.grouped:
				push("Distinct", "")
			default:
				push(OpProject, "")
			}
			if len(o.order) > 0 {
				push(OpSort, "")
			}
			if o.limit != nil {
				push(OpLimitOp, "")
			}
			if o.where != nil {
				push(OpFilter, "WHERE clause")
			}
		case *cyWrite:
			push(PlanOperator([]string{clCreate: "Create", clMerge: "Merge", clSet: "SetProperties", clDelete: "Delete", clForeach: "Foreach"}[o.kind]), "")
		}
	}
	if at == nil {
		push(OpProject, "")
	}
	return at
}

func (x *cyExec) explainMatch(m *cyMatch, push func(PlanOperator, string)) {
	name := func(i int) string {
		if n := m.nodes[i].name; n != "" {
			return n
		}
		return "_"
	}
	filter := func(conds []int) {
		if len(conds) == 0 {
			return
		}
		var parts []string
		for _, i := range conds {
			t := m.conds[i].text
			if t == "" {
				t = "inline properties"
			}
			if !slices.Contains(parts, t) {
				parts = append(parts, t)
			}
		}
		push(OpFilter, strings.Join(parts, " AND "))
	}
	p := x.plan(m)
	filter(p.first)
	for _, s := range p.steps {
		if s.rel >= 0 {
			r := &m.rels[s.rel]
			from, to, dir := r.from, r.to, r.dir
			if s.reverse {
				from, to, dir = to, from, oppositeDirection(dir)
			}
			left, right := "-", "->"
			if dir == Incoming {
				left, right = "<-", "-"
			} else if dir == Both {
				right = "-"
			}
			types := ""
			if r.types != nil {
				types = ":" + r.types.String()
			}
			op := OpExpand
			if r.varLen {
				op = OpExpandVarLen
				types += fmt.Sprintf("*%d..", r.min)
				if r.max >= 0 {
					types += fmt.Sprint(r.max)
				}
			}
			if r.shortest {
				op = "ShortestPath"
			}
			push(op, fmt.Sprintf("(%s)%s[%s%s]%s(%s)", name(from), left, r.name, types, right, name(to)))
		} else {
			n := name(s.node)
			switch s.how {
			case "all":
				push(OpAllNodesScan, n)
			case "label":
				push(OpLabelScan, n+":"+s.label)
			case "id":
				push("NodeByIdSeek", n)
			case "range":
				push("NodeIndexRangeSeek", n+"."+s.prop)
			case "unique":
				push("NodeUniqueIndexSeek", n+":"+s.label+"."+s.prop)
			default:
				push(OpIndexSeek, n+"."+s.prop)
			}
		}
		filter(s.conds)
	}
	filter(p.last)
}

func oppositeDirection(dir Direction) Direction {
	switch dir {
	case Outgoing:
		return Incoming
	case Incoming:
		return Outgoing
	default:
		return Both
	}
}
