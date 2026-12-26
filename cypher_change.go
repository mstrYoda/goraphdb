package graphdb

import (
	"errors"
	"fmt"
	"maps"
	"slices"
)

// The write clauses of the statement compiler (see cypher_compile.go): CREATE,
// MERGE, SET, REMOVE, DELETE and FOREACH. They change the statement's view; the
// changes are stored when the statement is done (cyView.flush).

// cyWrite first takes all rows of the clauses before it, so that a MATCH never
// sees what the clause changes.
type cyWrite struct {
	kind cyClauseKind
	last bool // no write clause follows

	create   *cyCreate // CREATE, MERGE
	match    *cyMatch  // MERGE
	onCreate []cyAssign
	onMatch  []cyAssign

	sets   []cyAssign
	exprs  []evalFn // DELETE
	detach bool

	list evalFn // FOREACH
	slot int
	body []*cyWrite
}

type cyAssign struct {
	target evalFn
	prop   string
	labels []string
	value  evalFn // nil: REMOVE
	merge  bool
	remove bool // labels
}

type cyCreate struct {
	steps []createStep
	paths []qPath // slots of the nodes and relationships
}

// createStep creates a node, or a relationship between two slots.
type createStep struct {
	slot     int
	rel      bool
	from, to int
	label    string
	labels   []string
	props    evalFn
	name     string
	// bound: the slot has a value from before; it is only checked.
	bound bool
}

func (c *cyCompiler) write(cl *cyClause, scope *cyScope) (*cyWrite, error) {
	w := &cyWrite{kind: cl.kind, detach: cl.detach}
	var err error
	switch cl.kind {
	case clCreate:
		w.create, err = c.create(cl.paths, scope, false)
	case clMerge:
		c.st.merges = true
		// ON CREATE and the pattern itself see the same variables, so the
		// pattern is compiled twice into the same slots.
		before := scope.child()
		if w.match, err = c.match(cl.paths, nil, scope, true); err != nil {
			return nil, err
		}
		if w.create, err = c.createMerged(cl.paths, before, scope); err != nil {
			return nil, err
		}
		if w.onCreate, err = c.assigns(cl.onCreate, scope); err != nil {
			return nil, err
		}
		w.onMatch, err = c.assigns(cl.onMatch, scope)
	case clSet:
		w.sets, err = c.assigns(cl.sets, scope)
	case clDelete:
		for _, e := range cl.exprs {
			if err := noAggregate(e, "DELETE"); err != nil {
				return nil, err
			}
		}
		w.exprs, err = c.exprs(cl.exprs, scope)
	case clForeach:
		if err := noAggregate(cl.expr, "FOREACH"); err != nil {
			return nil, err
		}
		if w.list, err = c.expr(cl.expr, scope); err != nil {
			return nil, err
		}
		inner := scope.child()
		w.slot = inner.define(cl.name, 0).slot
		for _, b := range cl.body {
			bw, err := c.write(b, inner)
			if err != nil {
				return nil, err
			}
			w.body = append(w.body, bw)
		}
	}
	return w, err
}

func (c *cyCompiler) assigns(sets []cySet, scope *cyScope) ([]cyAssign, error) {
	out := make([]cyAssign, len(sets))
	for i, s := range sets {
		a := cyAssign{prop: s.prop, labels: s.labels, merge: s.merge, remove: s.remove}
		var err error
		if a.target, err = c.expr(s.target, scope); err != nil {
			return nil, err
		}
		if s.value != nil {
			if err := noAggregate(s.value, "SET"); err != nil {
				return nil, err
			}
			if a.value, err = c.expr(s.value, scope); err != nil {
				return nil, err
			}
		}
		out[i] = a
	}
	return out, nil
}

func (c *cyCompiler) relType(r cyRel, merge bool) (string, error) {
	switch {
	case r.varLen:
		return "", compileError(r.pos, "a relationship of variable length cannot be created")
	case r.types == nil || r.types.op != 0:
		return "", compileError(r.pos, "a new relationship needs exactly one type")
	case r.dir == Both && !merge:
		return "", compileError(r.pos, "a new relationship needs a direction")
	}
	return r.types.name, nil
}

func plainNodeLabels(n cyNode) ([]string, error) {
	labels := slices.Clone(n.labels.required())
	for _, l := range labels {
		if l == "" {
			return nil, compileError(n.pos, "empty label")
		}
	}
	if n.labels != nil && !onlyAnd(n.labels) {
		return nil, compileError(n.pos, "labels to write cannot use | or !")
	}
	slices.Sort(labels)
	return slices.Compact(labels), nil
}

func onlyAnd(l *labelExpr) bool {
	return l.op == 0 || l.op == '&' && !slices.ContainsFunc(l.args, func(a *labelExpr) bool { return !onlyAnd(a) })
}

func (c *cyCompiler) props(e *ex, scope *cyScope) (evalFn, error) {
	if e == nil {
		return nil, nil
	}
	if err := noAggregate(e, "a pattern"); err != nil {
		return nil, err
	}
	return c.expr(e, scope)
}

func (c *cyCompiler) create(paths []cyPath, scope *cyScope, merge bool) (*cyCreate, error) {
	out := &cyCreate{}
	for _, p := range paths {
		if p.shortest {
			return nil, compileError(p.nodes[0].pos, "shortestPath can only be used in MATCH")
		}
		var qp qPath
		for _, n := range p.nodes {
			if v, ok := scope.vars[n.name]; ok && n.name != "" {
				if n.labels != nil || n.props != nil || len(p.nodes) == 1 {
					return nil, compileError(n.pos, "variable %q is already defined", n.name)
				}
				if v.kind != 'n' && v.kind != 0 {
					return nil, compileError(n.pos, "variable %q is not a node", n.name)
				}
				out.steps = append(out.steps, createStep{slot: v.slot, name: n.name, bound: true})
				qp.nodes = append(qp.nodes, v.slot)
				continue
			}
			labels, err := plainNodeLabels(n)
			if err != nil {
				return nil, err
			}
			props, err := c.props(n.props, scope)
			if err != nil {
				return nil, err
			}
			slot := 0
			if n.name != "" {
				slot = scope.define(n.name, 'n').slot
			} else {
				slot = scope.frame.slot()
			}
			out.steps = append(out.steps, createStep{slot: slot, labels: labels, props: props, name: n.name})
			qp.nodes = append(qp.nodes, slot)
		}
		for i, r := range p.rels {
			label, err := c.relType(r, merge)
			if err != nil {
				return nil, err
			}
			if _, ok := scope.vars[r.name]; ok && r.name != "" {
				return nil, compileError(r.pos, "variable %q is already defined", r.name)
			}
			props, err := c.props(r.props, scope)
			if err != nil {
				return nil, err
			}
			slot := 0
			if r.name != "" {
				slot = scope.define(r.name, 'r').slot
			} else {
				slot = scope.frame.slot()
			}
			from, to := qp.nodes[i], qp.nodes[i+1]
			if r.dir == Incoming {
				from, to = to, from
			}
			out.steps = append(out.steps, createStep{slot: slot, rel: true, from: from, to: to, label: label, props: props, name: r.name})
			qp.rels = append(qp.rels, slot)
		}
		if p.name != "" {
			if _, ok := scope.vars[p.name]; ok {
				return nil, compileError(p.nodes[0].pos, "variable %q is already defined", p.name)
			}
			qp.slot = scope.define(p.name, 'p').slot
			out.paths = append(out.paths, qp)
		}
	}
	return out, nil
}

// createMerged compiles the CREATE half of a MERGE. Its variables get the slots
// that the MATCH half defined in after.
func (c *cyCompiler) createMerged(paths []cyPath, before, after *cyScope) (*cyCreate, error) {
	p := paths[0]
	if len(p.nodes) == 1 {
		if _, ok := before.vars[p.nodes[0].name]; ok && p.nodes[0].name != "" {
			return nil, compileError(p.nodes[0].pos, "variable %q is already defined", p.nodes[0].name)
		}
	}
	out, err := c.create(paths, before, true)
	if err != nil {
		return nil, err
	}
	move := map[int]int{}
	for i := range out.steps {
		s := &out.steps[i]
		if v, ok := after.vars[s.name]; ok && s.name != "" && !s.bound {
			move[s.slot] = v.slot
		}
	}
	at := func(slot int) int {
		if to, ok := move[slot]; ok {
			return to
		}
		return slot
	}
	for i := range out.steps {
		s := &out.steps[i]
		s.slot, s.from, s.to = at(s.slot), at(s.from), at(s.to)
	}
	for i := range out.paths {
		q := &out.paths[i]
		q.slot = after.vars[p.name].slot
		for j := range q.nodes {
			q.nodes[j] = at(q.nodes[j])
		}
		for j := range q.rels {
			q.rels[j] = at(q.rels[j])
		}
	}
	return out, nil
}

// ---------------- execution -----------------------------------------------

func (w *cyWrite) sink(x *cyExec, next cySink) cySink {
	var rows [][]any
	return cySink{
		row: func(row []any) error {
			rows = append(rows, slices.Clone(row))
			return x.tick()
		},
		done: func() error {
			var out [][]any
			for _, row := range rows {
				if err := x.tick(); err != nil {
					return err
				}
				if err := w.apply(x, row, func(r []any) { out = append(out, r) }); err != nil {
					return err
				}
			}
			rows = nil
			if w.last && x.st.usesID {
				if err := x.view.flush(x); err != nil {
					return err
				}
			}
			for _, row := range out {
				if err := next.row(row); err == errStop {
					break
				} else if err != nil {
					return err
				}
			}
			return next.done()
		},
	}
}

// apply runs the clause for one row and calls emit for every resulting row.
func (w *cyWrite) apply(x *cyExec, row []any, emit func([]any)) error {
	switch w.kind {
	case clCreate:
		if err := w.create.run(x, row, nil); err != nil {
			return err
		}
	case clMerge:
		return w.merge(x, row, emit)
	case clSet:
		if err := x.assign(w.sets, row); err != nil {
			return err
		}
	case clDelete:
		for _, f := range w.exprs {
			v, err := f(x, row)
			if err != nil {
				return err
			}
			if err := x.delete(v, w.detach); err != nil {
				return err
			}
		}
	case clForeach:
		v, err := w.list(x, row)
		if err != nil {
			return err
		}
		if !isNull(v) {
			items, ok := plainValue(v).([]any)
			if !ok {
				return fmt.Errorf("cypher exec: FOREACH expects a list, got %s", typeName(v))
			}
			for _, item := range items {
				if err := x.tick(); err != nil {
					return err
				}
				in := slices.Clone(row)
				in[w.slot] = item
				rows := [][]any{in}
				for _, b := range w.body {
					var after [][]any
					for _, r := range rows {
						if err := b.apply(x, r, func(r []any) { after = append(after, r) }); err != nil {
							return err
						}
					}
					rows = after
				}
			}
		}
	}
	emit(row)
	return nil
}

// storable checks a property value.
func storable(name string, v any) error {
	switch v := v.(type) {
	case *Node, *Edge, *PathValue:
		return fmt.Errorf("cypher exec: %s cannot be stored in property %q", typeName(v), name)
	case []any:
		for _, e := range v {
			if isNull(e) {
				return fmt.Errorf("cypher exec: a list with null cannot be stored in property %q", name)
			}
			if err := storable(name, e); err != nil {
				return err
			}
		}
	case map[string]any:
		for _, e := range v {
			if err := storable(name, e); err != nil {
				return err
			}
		}
	}
	return nil
}

func evalProps(x *cyExec, row []any, f evalFn) (Props, error) {
	if f == nil {
		return Props{}, nil
	}
	v, err := f(x, row)
	if err != nil {
		return nil, err
	}
	m, ok := mapOf(v)
	if !ok || isNull(v) {
		return nil, fmt.Errorf("cypher exec: properties must be a map, not %s", typeName(v))
	}
	out := make(Props, len(m))
	for k, v := range m {
		if isNull(v) {
			continue
		}
		v = plainValue(v)
		if err := storable(k, v); err != nil {
			return nil, err
		}
		out[k] = v
	}
	return out, nil
}

// run creates what the pattern describes. made gets every new node, relationship.
func (cr *cyCreate) run(x *cyExec, row []any, made func(s *createStep, props Props)) error {
	for i := range cr.steps {
		s := &cr.steps[i]
		if s.bound {
			if _, ok := row[s.slot].(*Node); !ok || isNull(row[s.slot]) {
				return fmt.Errorf("cypher exec: cannot create a relationship: %q is %s, not a node", s.name, typeName(row[s.slot]))
			}
			continue
		}
		props, err := evalProps(x, row, s.props)
		if err != nil {
			return err
		}
		if s.rel {
			e, err := x.view.addEdge(row[s.from].(*Node), row[s.to].(*Node), s.label, props)
			if err != nil {
				return err
			}
			row[s.slot] = e
		} else {
			row[s.slot] = x.view.addNode(s.labels, props)
		}
		if made != nil {
			made(s, props)
		}
	}
	for _, p := range cr.paths {
		v := &PathValue{}
		for _, s := range p.nodes {
			v.Nodes = append(v.Nodes, row[s].(*Node))
		}
		for _, s := range p.rels {
			v.Edges = append(v.Edges, row[s].(*Edge))
		}
		row[p.slot] = v
	}
	return nil
}

func (w *cyWrite) merge(x *cyExec, row []any, emit func([]any)) error {
	// Null equals nothing, so such a MERGE would create a copy every time.
	for i := range w.create.steps {
		s := &w.create.steps[i]
		if s.bound {
			if _, ok := row[s.slot].(*Node); !ok || isNull(row[s.slot]) {
				return fmt.Errorf("cypher exec: cannot MERGE a relationship: %q is %s, not a node", s.name, typeName(row[s.slot]))
			}
		} else if s.props != nil {
			v, err := s.props(x, row)
			if err != nil {
				return err
			}
			m, _ := mapOf(v)
			for name, v := range m {
				if isNull(v) {
					return fmt.Errorf("cypher exec: MERGE cannot use null for property %q", name)
				}
			}
		}
	}
	mt := &matcher{x: x, m: w.match, plan: x.plan(w.match), ids: make([]NodeID, len(w.match.nodes)), hops: make([][]*Edge, len(w.match.rels))}
	var found [][]any
	err := mt.run(row, func() error {
		found = append(found, slices.Clone(row))
		return nil
	})
	if err != nil {
		return err
	}
	if len(found) == 0 {
		var keys []string
		if err := w.create.run(x, row, func(s *createStep, props Props) {
			switch {
			case !s.rel:
				if !x.db.constraintDecides(s.labels, props) {
					keys = append(keys, mergeNodeKey(s.labels, props))
				}
			default:
				a, b := row[s.from].(*Node).ID, row[s.to].(*Node).ID
				if a < firstTemp && b < firstTemp {
					keys = append(keys, fmt.Sprint("edge ", min(a, b), " ", max(a, b)))
				}
			}
		}); err != nil {
			return err
		}
		x.merge.need(keys)
		if err := x.assign(w.onCreate, row); err != nil {
			return err
		}
		emit(row)
		return nil
	}
	for _, r := range found {
		if err := x.assign(w.onMatch, r); err != nil {
			return err
		}
		emit(r)
	}
	return nil
}

func (x *cyExec) assign(sets []cyAssign, row []any) error {
	for i := range sets {
		a := &sets[i]
		of, err := a.target(x, row)
		if err != nil {
			return err
		}
		if isNull(of) {
			continue
		}
		if len(a.labels) > 0 {
			n, ok := of.(*Node)
			if !ok {
				return fmt.Errorf("cypher exec: labels can only be set on a node, not on %s", typeName(of))
			}
			x.view.setLabels(n, a.labels, !a.remove)
			continue
		}
		var v any
		if a.value != nil {
			if v, err = a.value(x, row); err != nil {
				return err
			}
			v = plainValue(v)
		}
		if _, ok := of.(map[string]any); ok {
			return fmt.Errorf("cypher exec: SET needs a node or relationship, not a map")
		}
		if a.prop != "" {
			if err := x.view.set(of, Props{a.prop: v}); err != nil {
				return err
			}
			continue
		}
		// SET n = map, SET n += map
		m, ok := mapOf(v)
		if !ok || isNull(v) {
			return fmt.Errorf("cypher exec: expected a map of properties, got %s", typeName(v))
		}
		change := make(Props, len(m))
		for k, v := range m {
			change[k] = plainValue(v)
		}
		if !a.merge {
			old, _ := mapOf(of)
			for k := range old {
				if _, ok := change[k]; !ok {
					change[k] = nil
				}
			}
		}
		if err := x.view.set(of, change); err != nil {
			return err
		}
	}
	return nil
}

func (x *cyExec) delete(v any, detach bool) error {
	if isNull(v) {
		return nil
	}
	switch v := v.(type) {
	case *Edge:
		x.view.deleteEdge(v)
		return nil
	case *Node:
		return x.view.deleteNode(v, detach)
	case *PathValue:
		for _, e := range v.Edges {
			x.view.deleteEdge(e)
		}
		for _, n := range v.Nodes {
			if err := x.view.deleteNode(n, detach); err != nil {
				return err
			}
		}
		return nil
	}
	return fmt.Errorf("cypher exec: cannot DELETE %s", typeName(v))
}

// ---------------- changes of the view -------------------------------------

func (v *cyView) temp() uint64 {
	v.nextTemp++
	return v.nextTemp
}

func (v *cyView) addNode(labels []string, props Props) *Node {
	n := &Node{ID: NodeID(v.temp()), Labels: slices.Clone(labels), Props: Props{}}
	v.nodes[n.ID], v.created[n.ID] = viewNode{n: n}, n
	v.createdOrder = append(v.createdOrder, n)
	plain, vectors := splitVectors(props)
	for name, vec := range vectors {
		v.setVector(n.ID, name, vec)
	}
	maps.Copy(n.Props, plain)
	v.indexChanged(n, n.Props)
	return n
}

func (v *cyView) addEdge(from, to *Node, label string, props Props) (*Edge, error) {
	for _, n := range []*Node{from, to} {
		if _, gone := v.gone[n.ID]; gone {
			return nil, fmt.Errorf("cypher exec: cannot create a relationship to a node that was deleted")
		}
	}
	if _, vectors := splitVectors(props); vectors != nil {
		return nil, errEdgeVector
	}
	e := &Edge{ID: EdgeID(v.temp()), From: from.ID, To: to.ID, Label: label, Props: props}
	v.edges[e.ID], v.createdEdges[e.ID] = e, e
	v.edgesOrder = append(v.edgesOrder, e)
	v.out[e.From] = append(v.out[e.From], e)
	v.in[e.To] = append(v.in[e.To], e)
	return e, nil
}

func (v *cyView) setVector(id NodeID, name string, vec Vector) {
	if v.vectors[id] == nil {
		v.vectors[id] = map[string]Vector{}
	}
	v.vectors[id][name] = vec
}

// set changes properties of a node or relationship; null removes one.
func (v *cyView) set(of any, props Props) error {
	for name, val := range props {
		if err := storable(name, val); err != nil {
			return err
		}
	}
	plain, vectors := splitVectors(props)
	apply := func(to, change Props) {
		for name, val := range plain {
			if isNull(val) {
				delete(to, name)
				val = nil
			} else {
				to[name] = val
			}
			if change != nil {
				change[name] = val
			}
		}
	}
	switch o := of.(type) {
	case *Node:
		if _, gone := v.gone[o.ID]; gone {
			return fmt.Errorf("cypher exec: cannot SET a property of a node that was deleted")
		}
		if len(vectors) > 0 {
			// A vector replaces a plain property of the same name.
			plain = maps.Clone(plain)
			for name := range vectors {
				if _, ok := o.Props[name]; ok {
					plain[name] = nil
				}
			}
		}
		if o.Props == nil {
			o.Props = Props{}
		}
		var change Props
		if v.created[o.ID] == nil {
			if change = v.nodeSets[o.ID]; change == nil {
				change = Props{}
				v.nodeSets[o.ID] = change
			}
		}
		for name := range plain {
			if v.vectors[o.ID] != nil {
				delete(v.vectors[o.ID], name)
			}
		}
		apply(o.Props, change)
		for name, vec := range vectors {
			v.setVector(o.ID, name, vec)
		}
		v.indexChanged(o, plain)
		return nil
	case *Edge:
		if len(vectors) > 0 {
			return errEdgeVector
		}
		if v.goneEdges[o.ID] != nil {
			return fmt.Errorf("cypher exec: cannot SET a property of a relationship that was deleted")
		}
		if o.Props == nil {
			o.Props = Props{}
		}
		var change Props
		if v.createdEdges[o.ID] == nil {
			if change = v.edgeSets[o.ID]; change == nil {
				change = Props{}
				v.edgeSets[o.ID] = change
			}
		}
		apply(o.Props, change)
		return nil
	}
	return fmt.Errorf("cypher exec: SET needs a node or relationship, not %s", typeName(of))
}

func (v *cyView) setLabels(n *Node, labels []string, add bool) {
	if _, gone := v.gone[n.ID]; gone {
		return
	}
	if v.created[n.ID] == nil {
		if _, ok := v.oldLabels[n.ID]; !ok {
			v.oldLabels[n.ID] = slices.Clone(n.Labels)
		}
	}
	for _, l := range labels {
		has := n.hasLabel(l)
		switch {
		case add && !has:
			n.Labels = append(slices.Clone(n.Labels), l)
		case !add && has:
			n.Labels = slices.DeleteFunc(slices.Clone(n.Labels), func(o string) bool { return o == l })
		}
	}
	v.indexChanged(n, nil)
}

func (v *cyView) deleteEdge(e *Edge) { v.goneEdges[e.ID] = e }

func (v *cyView) deleteNode(n *Node, detach bool) error {
	if detach {
		err := v.adjacent(n.ID, Both, nil, func(a adjEntry) error {
			v.goneEdges[a.edge] = &Edge{ID: a.edge, From: a.from, To: a.to, Label: a.label}
			return nil
		})
		if err != nil {
			return err
		}
	}
	v.gone[n.ID] = v.gone[n.ID] || detach
	return nil
}

func (v *cyView) isChanged(id NodeID) bool {
	if _, ok := v.nodeSets[id]; ok {
		return true
	}
	_, ok := v.oldLabels[id]
	return ok
}

// indexChanged remembers the values that a node got, for changedNodes.
func (v *cyView) indexChanged(n *Node, props Props) {
	if v.byValue == nil {
		v.byValue = map[string]map[string][]NodeID{}
	}
	if !v.seen[n.ID] {
		if v.seen == nil {
			v.seen = map[NodeID]bool{}
		}
		v.seen[n.ID] = true
		v.changedOrder = append(v.changedOrder, n)
		// From now on scans take the node from here, so all its values count.
		props = n.Props
	}
	for name, val := range props {
		if isNull(val) {
			continue
		}
		ids := v.byValue[name]
		if ids == nil {
			ids = map[string][]NodeID{}
			v.byValue[name] = ids
		}
		key := string(appendValueKey(nil, val))
		if !slices.Contains(ids[key][max(0, len(ids[key])-1):], n.ID) {
			ids[key] = append(ids[key], n.ID)
		}
	}
}

// changedNodes returns the nodes that the statement created or changed: the
// stored indexes do not know them. With a property, only those that may have
// this value.
func (v *cyView) changedNodes(prop string, val any) []NodeID {
	if !v.writes {
		return nil
	}
	var out []NodeID
	if prop != "" {
		ids := v.byValue[prop][string(appendValueKey(nil, val))]
		seen := map[NodeID]bool{}
		for _, id := range ids {
			if !seen[id] {
				seen[id] = true
				out = append(out, id)
			}
		}
	} else {
		for _, n := range v.changedOrder {
			out = append(out, n.ID)
		}
	}
	return slices.DeleteFunc(out, func(id NodeID) bool { _, gone := v.gone[id]; return gone })
}

// vector calls fn with a node's vector, unless it has none.
func (v *cyView) vector(id NodeID, name string, fn func([]float32, float32) error) error {
	if v.writes {
		if vec, ok := v.vectors[id][name]; ok {
			norm, err := checkVector(vec)
			if err != nil {
				return err
			}
			return fn(vec, norm)
		}
		if change, ok := v.nodeSets[id]; ok {
			if val, ok := change[name]; ok && isNull(val) {
				return nil
			}
		}
	}
	if id >= firstTemp {
		return nil
	}
	r, err := v.reader(v.db.shardFor(id))
	if err != nil {
		return err
	}
	data := r.tx.Bucket(bucketVectors).Get(vectorKey(name, id))
	if data == nil {
		return nil
	}
	vals, norm, err := vectorValues(data, &v.scratch)
	if err != nil {
		return fmt.Errorf("node %d, vector %q: %w", id, name, err)
	}
	// A comparison of two stored vectors needs both at once.
	v.scratch = nil
	return fn(vals, norm)
}

// flush stores the changes. The view then shows the stored data again.
func (v *cyView) flush(x *cyExec) error {
	if !v.writes {
		return nil
	}
	// Neo4j's rule: without DETACH a node must not have relationships left.
	for id, detach := range v.gone {
		if detach {
			continue
		}
		err := v.adjacent(id, Both, nil, func(adjEntry) error {
			return fmt.Errorf("cypher exec: cannot delete a node that still has relationships; use DETACH DELETE to delete them too")
		})
		if err != nil {
			return err
		}
	}
	v.close()
	if x.merge != nil {
		if err := x.merge.check(); err != nil {
			return err
		}
	}
	w := v.db.newCypherWriter(v.ctx)
	if err := v.send(w); err != nil {
		return raceIfTakenIn(x, err)
	}
	if err := w.commit(); err != nil {
		return raceIfTakenIn(x, err)
	}
	for _, n := range v.createdOrder {
		if !v.isGone(n.ID) {
			x.stats.NodesCreated++
			x.stats.LabelsSet += len(n.Labels)
			x.stats.PropsSet += len(n.Props)
		}
	}
	for _, e := range v.edgesOrder {
		if v.goneEdges[e.ID] == nil {
			x.stats.EdgesCreated++
			x.stats.PropsSet += len(e.Props)
		}
	}
	nodes, edges := v.nodes, v.edges
	v.reset()
	// Rows keep their nodes and relationships, which now have real IDs.
	for _, c := range nodes {
		v.nodes[c.n.ID] = c
	}
	for _, e := range edges {
		v.edges[e.ID] = e
	}
	return nil
}

func raceIfTakenIn(x *cyExec, err error) error {
	if x.merge != nil {
		return raceIfTaken(err)
	}
	return err
}

func (v *cyView) send(w cypherWriter) error {
	for _, id := range slices.Sorted(maps.Keys(v.goneEdges)) {
		e := v.goneEdges[id]
		if id >= firstTemp || v.isGone(e.From) || v.isGone(e.To) {
			continue // never stored, or deleted with its node
		}
		if err := w.deleteEdge(id); err != nil {
			return err
		}
	}
	for _, id := range slices.Sorted(maps.Keys(v.gone)) {
		if id >= firstTemp {
			continue
		}
		if err := w.deleteNode(id); err != nil {
			return err
		}
	}
	// Labels go before properties and come after them, so that unique
	// constraints are checked with the final values.
	ids := slices.Sorted(maps.Keys(v.oldLabels))
	for _, id := range ids {
		var removed []string
		for _, l := range v.oldLabels[id] {
			if !v.nodes[id].n.hasLabel(l) {
				removed = append(removed, l)
			}
		}
		if len(removed) > 0 && !v.isGone(id) {
			if err := w.removeLabels(id, removed); err != nil {
				return err
			}
		}
	}
	for _, id := range slices.Sorted(maps.Keys(v.nodeSets)) {
		if len(v.nodeSets[id]) > 0 && !v.isGone(id) {
			if err := w.updateNode(id, v.nodeSets[id]); err != nil {
				return err
			}
		}
	}
	for _, id := range ids {
		var added []string
		for _, l := range v.nodes[id].n.Labels {
			if !slices.Contains(v.oldLabels[id], l) {
				added = append(added, l)
			}
		}
		if len(added) > 0 && !v.isGone(id) {
			if err := w.addLabels(id, added); err != nil {
				return err
			}
		}
	}
	for _, id := range slices.Sorted(maps.Keys(v.edgeSets)) {
		if len(v.edgeSets[id]) > 0 && v.goneEdges[id] == nil {
			if e := v.edges[id]; v.isGone(e.From) || v.isGone(e.To) {
				continue
			}
			if err := w.updateEdge(id, v.edgeSets[id]); err != nil {
				return err
			}
		}
	}
	real := map[NodeID]NodeID{}
	for _, n := range v.createdOrder {
		if v.isGone(n.ID) {
			continue
		}
		stored, err := w.addNode(n.Labels, clonePropsMap(n.Props))
		if err != nil {
			return err
		}
		real[n.ID] = stored.ID
		n.ID = stored.ID
	}
	at := func(id NodeID) NodeID {
		if r, ok := real[id]; ok {
			return r
		}
		return id
	}
	for _, id := range slices.Sorted(maps.Keys(v.vectors)) {
		if v.isGone(id) {
			continue
		}
		if err := writeVectors(w, at(id), v.vectors[id]); err != nil {
			return err
		}
	}
	for _, e := range v.edgesOrder {
		if v.goneEdges[e.ID] != nil {
			continue
		}
		e.From, e.To = at(e.From), at(e.To)
		stored, err := w.addEdge(e.From, e.To, e.Label, clonePropsMap(e.Props))
		if err != nil {
			return err
		}
		e.ID = stored.ID
	}
	return nil
}

func (v *cyView) isGone(id NodeID) bool {
	_, gone := v.gone[id]
	return gone
}

// ---------------- MERGE under concurrency ---------------------------------

// errNeedLocks: nothing was written, because the MERGE clauses would create
// something that is not locked yet.
var errNeedLocks = errors.New("cypher: MERGE needs more locks")

// mergeState holds the locks of one execution, see cypher_merge_lock.go.
type mergeState struct {
	wanted map[int]bool // stripes
	held   map[int]bool
	all    bool // everything is locked
}

func (m *mergeState) need(keys []string) {
	for _, k := range keys {
		m.wanted[mergeStripe(k)] = true
	}
}

func (m *mergeState) check() error {
	if m.all {
		return nil
	}
	for i := range m.wanted {
		if !m.held[i] {
			return errNeedLocks
		}
	}
	return nil
}

// runMerging runs a statement with MERGE. The first attempt needs no locks: if
// everything is found, there is nothing to protect. Otherwise nothing was
// written, and the next attempt first locks what would be created.
func (x *cyExec) runMerging() (*CypherResult, error) {
	x.merge = &mergeState{held: map[int]bool{}, wanted: map[int]bool{}}
	x.merge.all = x.ctx.Value(sharedCypherBatchKey{}) != nil // CypherBatch locked it
	for attempt := 1; ; attempt++ {
		unlock := func() {}
		switch {
		case x.merge.all:
		case attempt == mergeAttempts || attempt > 1 && !x.db.atomicWrites():
			// Its keys keep changing, or others could see half of it: run alone.
			x.db.mergeLocks.batch.Lock()
			x.merge.all, unlock = true, x.db.mergeLocks.batch.Unlock
		case len(x.merge.wanted) > 0:
			unlock = x.db.lockMergeStripes(slices.Sorted(maps.Keys(x.merge.wanted)))
			x.merge.held = maps.Clone(x.merge.wanted)
		}
		res, err := func() (*CypherResult, error) {
			defer unlock()
			return x.run()
		}()
		x.merge.held = map[int]bool{}
		var lost *mergeRaceError
		switch {
		case err == nil:
			return res, nil
		case errors.Is(err, errNeedLocks):
		case errors.As(err, &lost):
			if attempt >= mergeAttempts || x.ctx.Err() != nil {
				return nil, lost.err
			}
		default:
			return nil, err
		}
		if err := x.ctx.Err(); err != nil {
			return nil, err
		}
	}
}

// lockMergeStripes locks sorted stripes and returns the function to unlock them.
func (db *DB) lockMergeStripes(stripes []int) func() {
	l := &db.mergeLocks
	l.batch.RLock()
	for _, i := range stripes {
		l.nodes[i].Lock()
	}
	return func() {
		for _, i := range stripes {
			l.nodes[i].Unlock()
		}
		l.batch.RUnlock()
	}
}
