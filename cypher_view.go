package graphdb

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"slices"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
)

// ---------------------------------------------------------------------------
// cyView is the graph as one statement sees it: the stored data of the moment
// the statement first read it, plus the statement's own changes.
//
// Changes stay in memory until flush sends them to a cypherWriter. A statement
// that fails before changes nothing, and a later clause sees what an earlier one
// did, in all storage modes.
// ---------------------------------------------------------------------------

type cyView struct {
	ctx    context.Context
	db     *DB
	writes bool
	txs    []*bolt.Tx
	read   []*txReader

	nodes  map[NodeID]viewNode // one object per node, so that all rows see a SET
	edges  map[EdgeID]*Edge
	labels map[string]string
	bufs   [][]adjEntry

	// Changes.
	nextTemp     uint64
	created      map[NodeID]*Node
	createdOrder []*Node
	edgesOrder   []*Edge
	createdEdges map[EdgeID]*Edge
	out, in      map[NodeID][]*Edge // created relationships
	nodeSets     map[NodeID]Props
	edgeSets     map[EdgeID]Props
	oldLabels    map[NodeID][]string
	vectors      map[NodeID]map[string]Vector // nil: removed
	gone         map[NodeID]bool              // true: with DETACH
	goneEdges    map[EdgeID]*Edge

	// Created and changed nodes, also by property and value.
	changedOrder []*Node
	seen         map[NodeID]bool
	byValue      map[string]map[string][]NodeID

	scratch []float32
}

// firstTemp is where the IDs of nodes and relationships begin that are not
// stored yet.
const firstTemp = 1 << 63

func newCyView(ctx context.Context, db *DB, writes bool) *cyView {
	v := &cyView{ctx: ctx, db: db, writes: writes, nextTemp: firstTemp, labels: map[string]string{}}
	v.reset()
	return v
}

func (v *cyView) reset() {
	v.close()
	v.txs = make([]*bolt.Tx, len(v.db.shards))
	v.read = make([]*txReader, len(v.db.shards))
	v.nodes, v.edges = map[NodeID]viewNode{}, map[EdgeID]*Edge{}
	if v.writes {
		v.created, v.createdEdges = map[NodeID]*Node{}, map[EdgeID]*Edge{}
		v.createdOrder, v.edgesOrder = nil, nil
		v.out, v.in = map[NodeID][]*Edge{}, map[NodeID][]*Edge{}
		v.nodeSets, v.edgeSets = map[NodeID]Props{}, map[EdgeID]Props{}
		v.oldLabels, v.vectors = map[NodeID][]string{}, map[NodeID]map[string]Vector{}
		v.gone, v.goneEdges = map[NodeID]bool{}, map[EdgeID]*Edge{}
		v.changedOrder, v.seen, v.byValue = nil, nil, nil
	}
}

// close ends the read transactions. A commit may have to wait for them, so it
// must not be called while they are open.
func (v *cyView) close() {
	for i, tx := range v.txs {
		if tx != nil && v.db.shards[i].pinned == nil {
			_ = tx.Rollback()
		}
		v.txs[i], v.read[i] = nil, nil
	}
}

func (v *cyView) reader(s *shard) (*txReader, error) {
	i := slices.Index(v.db.shards, s)
	if v.read[i] == nil {
		tx := s.pinned
		if tx == nil {
			var err error
			if tx, err = s.beginRead(); err != nil {
				return nil, err
			}
		}
		v.txs[i], v.read[i] = tx, newTxReader(tx)
	}
	return v.read[i], nil
}

// node returns a node, or nil if there is none.
func (v *cyView) node(id NodeID) (*Node, error) {
	if c, ok := v.nodes[id]; ok && c.use == nil {
		return c.n, nil
	}
	if _, gone := v.gone[id]; gone || id >= firstTemp {
		return nil, nil
	}
	r, err := v.reader(v.db.shardFor(id))
	if err != nil {
		return nil, err
	}
	if r.nodeData(id) == nil {
		return nil, nil
	}
	n, err := r.node(id, true, true, nil)
	if err != nil {
		return nil, err
	}
	v.keep(id, viewNode{n: n})
	return n, nil
}

type adjEntry struct {
	edge     EdgeID
	from, to NodeID
	label    string
}

func (a adjEntry) other(at NodeID) NodeID {
	if a.from == at {
		return a.to
	}
	return a.from
}

func (v *cyView) edge(a adjEntry) (*Edge, error) {
	if e, ok := v.edges[a.edge]; ok {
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
	e, err := decodeEdge(data)
	if err != nil {
		return nil, err
	}
	if e.Props == nil {
		e.Props = Props{}
	}
	if v.writes {
		v.edges[a.edge] = e
	}
	return e, nil
}

// adjacent calls fn for a node's relationships. fn may use the view.
func (v *cyView) adjacent(id NodeID, dir Direction, types *labelExpr, fn func(adjEntry) error) error {
	var list []adjEntry
	if n := len(v.bufs); n > 0 {
		list, v.bufs = v.bufs[n-1][:0], v.bufs[:n-1]
	}
	defer func() { v.bufs = append(v.bufs, list) }()
	if id < firstTemp {
		r, err := v.reader(v.db.shardFor(id))
		if err != nil {
			return err
		}
		scan := func(dir Direction) {
			r.forEachAdj(id, dir, func(edge EdgeID, from, to NodeID, label []byte) bool {
				if dir == Incoming && from == to && len(list) > 0 && v.both(list, edge) {
					return true // a loop is one relationship, not two
				}
				name, ok := v.labels[string(label)]
				if !ok {
					name = string(label)
					v.labels[name] = name
				}
				list = append(list, adjEntry{edge, from, to, name})
				return true
			})
		}
		if dir != Incoming {
			scan(Outgoing)
		}
		if dir != Outgoing {
			scan(Incoming)
		}
	}
	if v.writes {
		if dir != Incoming {
			for _, e := range v.out[id] {
				list = append(list, adjEntry{e.ID, e.From, e.To, e.Label})
			}
		}
		if dir != Outgoing {
			for _, e := range v.in[id] {
				if dir != Both || e.From != e.To {
					list = append(list, adjEntry{e.ID, e.From, e.To, e.Label})
				}
			}
		}
	}
	for i := 0; i < len(list); i++ {
		a := list[i]
		if types != nil && !types.isOnly(a.label) && (types.op == 0 || !types.match(func(t string) bool { return t == a.label })) {
			continue
		}
		if v.writes && v.goneEdges[a.edge] != nil {
			continue
		}
		if err := fn(a); err != nil {
			return err
		}
	}
	return nil
}

func (v *cyView) both(list []adjEntry, edge EdgeID) bool {
	return slices.ContainsFunc(list, func(a adjEntry) bool { return a.edge == edge })
}

// scan calls fn with every node that a step may start from. It may include nodes
// that do not fit: the conditions of the step are checked afterwards.
func (x *cyExec) scan(s *matchStep, row []any, fn func(NodeID) error) error {
	v := x.view
	err := x.scanStored(s, row, func(id NodeID) error {
		if v.writes && (v.isGone(id) || v.isChanged(id)) {
			return nil
		}
		return fn(id)
	})
	if err != nil || !v.writes {
		return err
	}
	prop, val := "", any(nil)
	if s.eq != nil {
		prop = s.eq.prop
		if val, err = s.eq.value(x, row); err != nil {
			return err
		}
	}
	for _, id := range v.changedNodes(prop, val) {
		if err := fn(id); err != nil {
			return err
		}
	}
	return nil
}

func (x *cyExec) scanStored(s *matchStep, row []any, visit func(NodeID) error) error {
	v := x.view
	// each calls visit for the IDs at the end of all keys that ok accepts.
	each := func(bucket, from []byte, ok func(k []byte) bool) error {
		for _, sh := range v.db.shards {
			r, err := v.reader(sh)
			if err != nil {
				return err
			}
			b := r.tx.Bucket(bucket)
			if b == nil {
				continue
			}
			c := b.Cursor()
			for k, _ := c.Seek(from); k != nil && ok(k); k, _ = c.Next() {
				if err := x.tick(); err != nil {
					return err
				}
				if err := visit(NodeID(binary.BigEndian.Uint64(k[len(k)-8:]))); err != nil {
					return err
				}
			}
		}
		return nil
	}
	label := func(name string) error {
		p := encodeLabelIndexPrefix(name)
		return each(bucketIdxNodeLabel, p, func(k []byte) bool { return bytes.HasPrefix(k, p) })
	}
	all := func() error {
		if s.label != "" {
			return label(s.label)
		}
		return each(bucketNodes, nil, func(k []byte) bool { return len(k) == 8 })
	}
	values := make([]any, len(s.seeks))
	for i, q := range s.seeks {
		val, err := q.value(x, row)
		if err != nil || isNull(val) {
			return err // nothing equals null
		}
		values[i] = plainValue(val)
	}
	equal := func(prop string, val any) error {
		p, ok := appendRangeLookupPrefix(nil, prop, val)
		if !ok {
			return all()
		}
		for _, sh := range v.db.shards {
			r, err := v.reader(sh)
			if err != nil {
				return err
			}
			c := r.tx.Bucket(bucketIdxRange).Cursor()
			for k, _ := c.Seek(p); k != nil && bytes.HasPrefix(k, p); k, _ = c.Next() {
				if err := x.tick(); err != nil {
					return err
				}
				if len(k) != len(p)+8 {
					continue // a longer string with the same start
				}
				if err := visit(NodeID(binary.BigEndian.Uint64(k[len(p):]))); err != nil {
					return err
				}
			}
		}
		return nil
	}
	switch s.how {
	case "id":
		ids := []any{values[0]}
		if s.seeks[0].op == "id IN" {
			var ok bool
			if ids, ok = values[0].([]any); !ok {
				return fmt.Errorf("cypher exec: IN expects a list, got %s", typeName(values[0]))
			}
		}
		seen := map[int64]bool{}
		for _, id := range ids {
			f, ok := toFloat64(id)
			n := int64(f)
			if i, isInt := id.(int64); isInt {
				n = i
			}
			if !ok || n < 0 || seen[n] || float64(n) != f {
				continue
			}
			seen[n] = true
			if node, err := v.node(NodeID(n)); err != nil {
				return err
			} else if node != nil {
				if err := visit(NodeID(n)); err != nil {
					return err
				}
			}
		}
		return nil
	case "label", "all":
		return all()
	case "unique":
		switch values[0].(type) {
		case string, bool, int64, float64:
		default:
			return label(s.label)
		}
		for _, key := range uniqueTexts(values[0]) {
			for _, sh := range v.db.shards {
				r, err := v.reader(sh)
				if err != nil {
					return err
				}
				if id := r.tx.Bucket(bucketIdxUnique).Get(encodeUniqueKey(s.label, s.prop, key)); id != nil {
					if err := visit(decodeNodeID(id)); err != nil {
						return err
					}
				}
			}
		}
		return nil
	case "composite":
		filters := map[string]any{}
		def := compositeIndexDef{}
		for i, q := range s.seeks {
			def.Properties = append(def.Properties, q.prop)
			filters[q.prop] = values[i]
			// The index compares texts, and large numbers have several.
			switch n := values[i].(type) {
			case string:
			case int64:
				if n > 999_999 || n < -999_999 {
					return all()
				}
			default:
				return all()
			}
		}
		p := buildCompositePrefix(def, filters)
		return each(bucketIdxComposite, p, func(k []byte) bool { return bytes.HasPrefix(k, p) })
	case "index":
		if s.seeks[0].op == "=" {
			return equal(s.prop, values[0])
		}
		list, ok := values[0].([]any)
		if !ok {
			return fmt.Errorf("cypher exec: IN expects a list, got %s", typeName(values[0]))
		}
		for _, val := range list {
			if _, ok := encodeRangeValue(plainValue(val)); !ok {
				return all() // the index does not know lists and maps
			}
		}
		seen := map[string]bool{}
		for _, val := range list {
			key := string(appendValueKey(nil, val))
			if isNull(val) || seen[key] {
				continue
			}
			seen[key] = true
			if err := equal(s.prop, val); err != nil {
				return err
			}
		}
		return nil
	case "range":
		// All conditions are on one property, and must all hold.
		prefix := rangeKeyPrefix(s.prop)
		var low, high []byte
		for i, q := range s.seeks {
			enc, ok := encodeRangeValue(values[i])
			if !ok {
				return all()
			}
			key := append(slices.Clone(prefix), enc...)
			from, to := append(slices.Clone(prefix), enc[0]), append(slices.Clone(prefix), enc[0]+1)
			switch q.op {
			case "<", "<=":
				// The key continues with the node's ID.
				to = append(key, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff)
			case ">", ">=":
				from = key
			case "STARTS":
				if enc[0] != rangeTypeString {
					return nil
				}
				from, to = key, append(slices.Clone(key), bytes.Repeat([]byte{0xff}, 9)...)
			}
			if low == nil || bytes.Compare(from, low) > 0 {
				low = from
			}
			if high == nil || bytes.Compare(to, high) < 0 {
				high = to
			}
		}
		return each(bucketIdxRange, low, func(k []byte) bool { return bytes.Compare(k, high) <= 0 && bytes.HasPrefix(k, prefix) })
	}
	return fmt.Errorf("cypher exec: unknown scan %q", s.how)
}
