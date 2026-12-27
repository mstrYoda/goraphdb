package graphdb

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
)

// cyUse records what a statement needs of a variable, so that a read decodes
// only that. It is filled while compiling, and WITH passes it on: b in
//
//	MATCH (a)-->(b) WITH b AS x RETURN x.name
//
// needs the property name and no labels. A value that leaves the reach of the
// compiler (it is returned, collected, passed to a function) is needed in full.
type cyUse struct {
	all    bool
	labels bool
	kept   bool // rows that outlive the match hold it: a scan must not reuse it
	props  map[string]bool
	parts  []*cyUse // of a path: its nodes and relationships
}

func (u *cyUse) needAll() {
	if u == nil || u.all {
		return
	}
	u.all = true
	for _, p := range u.parts {
		p.needAll()
	}
}

func (u *cyUse) needProp(name string) {
	if u == nil {
		return
	}
	if u.props == nil {
		u.props = map[string]bool{}
	}
	u.props[name] = true
}

// light compiles an expression of which the caller only needs the identity. For
// anything but a variable that is the same as expr.
func (c *cyCompiler) light(e *ex, scope *cyScope) (evalFn, error) {
	if e == nil || e.kind != exVar {
		return c.expr(e, scope)
	}
	v, ok := scope.vars[e.name]
	if !ok {
		return nil, compileError(e.pos, "variable %q is not defined", e.name)
	}
	return func(_ *cyExec, row []any) (any, error) { return row[v.slot], nil }, nil
}

// operands compiles the parts of an expression and records what it uses.
func (c *cyCompiler) operands(e *ex, scope *cyScope) ([]evalFn, error) {
	var use *cyUse
	if len(e.args) > 0 && e.args[0] != nil && e.args[0].kind == exVar {
		use = scope.vars[e.args[0].name].use
	}
	first := false // only the first operand is light
	switch e.kind {
	case exProp:
		use.needProp(e.name)
		first = true
	case exMapProj:
		first = true
		for i, key := range e.keys {
			if e.args[i+1] != nil {
				continue
			}
			if key == "*" {
				first = false
			} else {
				use.needProp(key)
			}
		}
	case exLabels:
		if use != nil {
			use.labels = true
		}
		first = true
	case exIsNull, exNotNull:
		first = true
	case exCall:
		switch e.name {
		case "labels":
			if use != nil {
				use.labels = true
			}
			first = true
		case "id", "elementid", "type", "length", "startnode", "endnode":
			first = true
		}
	case exBin:
		if e.name == "=" || e.name == "<>" {
			l, err := c.light(e.args[0], scope)
			if err != nil {
				return nil, err
			}
			r, err := c.light(e.args[1], scope)
			return []evalFn{l, r}, err
		}
	}
	if !first {
		return c.exprs(e.args, scope)
	}
	of, err := c.light(e.args[0], scope)
	if err != nil {
		return nil, err
	}
	rest, err := c.exprs(e.args[1:], scope)
	return append([]evalFn{of}, rest...), err
}

// viewNode is a node in the cache of a view, with what was loaded of it.
type viewNode struct {
	n      *Node
	use    *cyUse // nil: everything
	labels bool
}

// load returns a node of which only use, and its labels if asked for, is filled.
// The node must exist or have been found by an index.
func (v *cyView) load(id NodeID, use *cyUse, labels bool) (*Node, error) {
	if v.writes || use == nil || use.all {
		return v.node(id)
	}
	labels = labels || use.labels
	if len(use.props) == 0 && !labels {
		return &Node{ID: id}, nil
	}
	if c, ok := v.nodes[id]; ok && (c.use == nil || c.use == use && (c.labels || !labels)) {
		return c.n, nil
	}
	r, err := v.reader(v.db.shardFor(id))
	if err != nil {
		return nil, err
	}
	n, err := r.node(id, len(use.props) > 0, labels, use.props)
	if err != nil {
		return nil, err
	}
	v.keep(id, viewNode{n, use, labels})
	return n, nil
}

func (v *cyView) keep(id NodeID, n viewNode) {
	if v.writes || len(v.nodes) < 20_000 {
		v.nodes[id] = n
	}
}

// loadEdge is load for a relationship.
func (v *cyView) loadEdge(a adjEntry, use *cyUse) (*Edge, error) {
	if v.writes || use == nil || use.all {
		return v.edge(a)
	}
	e := &Edge{ID: a.edge, From: a.from, To: a.to, Label: a.label}
	if len(use.props) == 0 {
		return e, nil
	}
	r, err := v.reader(v.db.shardForEdge(a.from))
	if err != nil {
		return nil, err
	}
	data := r.edgeData(a.edge)
	if data == nil {
		return nil, nil
	}
	e.Props, err = decodeEdgeProps(data, use.props)
	return e, err
}

func decodeEdgeProps(data []byte, wanted map[string]bool) (Props, error) {
	if n := len(data) - 4; n >= 28 && binary.BigEndian.Uint32(data[n:]) == crc32.Checksum(data[:n], crc32Table) {
		data = data[:n]
	}
	if len(data) < 28 || 28+uint64(binary.BigEndian.Uint32(data[24:28])) > uint64(len(data)) {
		return nil, fmt.Errorf("graphdb: edge data corrupted")
	}
	data = data[28+binary.BigEndian.Uint32(data[24:28]):]
	if len(data) == 0 {
		return Props{}, nil
	}
	return decodePropsSelective(data, wanted)
}
