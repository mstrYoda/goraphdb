package graphdb

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
)

// Schema describes what a graph contains. GoraphDB has no declared schema:
// labels and relationship types are listed completely, while properties and
// connections come from a sample.
type Schema struct {
	Labels        []SchemaLabel      `json:"labels"`
	Relationships []SchemaRel        `json:"relationships"`
	Vectors       []SchemaVector     `json:"vectors"`
	Indexes       []string           `json:"indexes"`
	Composite     [][]string         `json:"composite_indexes"`
	Constraints   []UniqueConstraint `json:"constraints"`
	Nodes         uint64             `json:"nodes"`
	Edges         uint64             `json:"edges"`
}

// SchemaLabel is a node label.
type SchemaLabel struct {
	Name       string           `json:"name"`
	Count      uint64           `json:"count"`
	AtLeast    bool             `json:"at_least,omitempty"` // counting stopped early
	Sampled    int              `json:"sampled"`
	Properties []SchemaProperty `json:"properties"`
}

// SchemaProperty is a property seen in the sample.
type SchemaProperty struct {
	Name  string   `json:"name"`
	Types []string `json:"types"`
	Seen  int      `json:"seen"` // how many sampled nodes have it
}

// SchemaRel is a relationship type.
type SchemaRel struct {
	Type        string             `json:"type"`
	Count       uint64             `json:"count"`
	AtLeast     bool               `json:"at_least,omitempty"`
	Connections []SchemaConnection `json:"connections"`
}

// SchemaConnection says that a relationship type was seen between two labels
// (empty for nodes without a label).
type SchemaConnection struct {
	From string `json:"from"`
	To   string `json:"to"`
	Seen int    `json:"seen"`
}

// SchemaVector is a property that holds vectors.
type SchemaVector struct {
	Property   string `json:"property"`
	Dimensions int    `json:"dimensions"`
	Count      uint64 `json:"count"`
	AtLeast    bool   `json:"at_least,omitempty"`
}

const (
	schemaSample   = 200                    // nodes per label and edges per type, per shard
	schemaCountMax = 200_000                // entries counted per name and shard
	schemaBudget   = 500 * time.Millisecond // for counting everything
	schemaMaxNames = 500                    // labels, types and vector properties
)

// Schema inspects the graph. It takes about half a second at most for
// counting, so counts of large graphs can be lower bounds (AtLeast).
func (db *DB) Schema(ctx context.Context) (*Schema, error) {
	if db.isClosed() {
		return nil, fmt.Errorf("graphdb: database is closed")
	}
	out := &Schema{
		Labels: []SchemaLabel{}, Relationships: []SchemaRel{}, Vectors: []SchemaVector{},
		Indexes: db.ListIndexes(), Composite: db.ListCompositeIndexes(), Constraints: db.ListUniqueConstraints(),
		Nodes: db.NodeCount(), Edges: db.EdgeCount(),
	}
	if out.Indexes == nil {
		out.Indexes = []string{}
	}
	if out.Composite == nil {
		out.Composite = [][]string{}
	}
	if out.Constraints == nil {
		out.Constraints = []UniqueConstraint{}
	}
	slices.Sort(out.Indexes)
	deadline := time.Now().Add(schemaBudget)

	labels := map[string]*SchemaLabel{}
	props := map[string]map[string]*SchemaProperty{}
	types := map[string]*SchemaRel{}
	vectors := map[string]*SchemaVector{}
	type end struct{ from, to NodeID }
	ends := map[string][]end{}

	for _, s := range db.shards {
		err := s.view(func(tx *bolt.Tx) error {
			nodes, edges := tx.Bucket(bucketNodes), tx.Bucket(bucketEdges)
			err := eachName(ctx, tx.Bucket(bucketIdxNodeLabel), deadline, len(labels), func(name string, ids []uint64, _ []byte, n uint64, more bool) error {
				l := labels[name]
				if l == nil {
					l = &SchemaLabel{Name: name}
					labels[name], props[name] = l, map[string]*SchemaProperty{}
				}
				l.Count += n
				l.AtLeast = l.AtLeast || more
				for _, id := range ids {
					data := nodes.Get(encodeNodeID(NodeID(id)))
					if data == nil {
						continue
					}
					p, err := decodeProps(data)
					if err != nil {
						continue
					}
					l.Sampled++
					for k, v := range p {
						sp := props[name][k]
						if sp == nil {
							sp = &SchemaProperty{Name: k}
							props[name][k] = sp
						}
						sp.Seen++
						if t := schemaType(v); !slices.Contains(sp.Types, t) {
							sp.Types = append(sp.Types, t)
						}
					}
				}
				return nil
			})
			if err != nil {
				return err
			}
			err = eachName(ctx, tx.Bucket(bucketIdxEdgeTyp), deadline, len(types), func(name string, ids []uint64, _ []byte, n uint64, more bool) error {
				r := types[name]
				if r == nil {
					r = &SchemaRel{Type: name, Connections: []SchemaConnection{}}
					types[name] = r
				}
				r.Count += n
				r.AtLeast = r.AtLeast || more
				for _, id := range ids {
					data := edges.Get(encodeEdgeID(EdgeID(id)))
					if data == nil {
						continue
					}
					if e, err := decodeEdgeHeader(data); err == nil {
						ends[name] = append(ends[name], end{e.From, e.To})
					}
				}
				return nil
			})
			if err != nil {
				return err
			}
			return eachName(ctx, tx.Bucket(bucketVectors), deadline, len(vectors), func(name string, _ []uint64, first []byte, n uint64, more bool) error {
				v := vectors[name]
				if v == nil {
					v = &SchemaVector{Property: name}
					if checkVectorData(first) == nil {
						v.Dimensions = (len(first) - vectorHeaderSize) / 4
					}
					vectors[name] = v
				}
				v.Count += n
				v.AtLeast = v.AtLeast || more
				return nil
			})
		})
		if err != nil {
			return nil, err
		}
	}

	// The other end of an edge can live in another shard.
	seen := map[NodeID][]string{}
	labelsOf := func(id NodeID) []string {
		l, ok := seen[id]
		if !ok {
			l, _ = db.GetLabels(id)
			if len(l) == 0 {
				l = []string{""}
			}
			seen[id] = l
		}
		return l
	}
	for name, list := range ends {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		pairs := map[[2]string]int{}
		for _, e := range list {
			for _, f := range labelsOf(e.from) {
				for _, t := range labelsOf(e.to) {
					pairs[[2]string{f, t}]++
				}
			}
		}
		r := types[name]
		for p, n := range pairs {
			r.Connections = append(r.Connections, SchemaConnection{From: p[0], To: p[1], Seen: n})
		}
		slices.SortFunc(r.Connections, func(a, b SchemaConnection) int {
			if a.Seen != b.Seen {
				return b.Seen - a.Seen
			}
			return strings.Compare(a.From+"\x00"+a.To, b.From+"\x00"+b.To)
		})
	}
	for name, l := range labels {
		l.Properties = []SchemaProperty{}
		for _, p := range props[name] {
			slices.Sort(p.Types)
			l.Properties = append(l.Properties, *p)
		}
		slices.SortFunc(l.Properties, func(a, b SchemaProperty) int { return strings.Compare(a.Name, b.Name) })
		out.Labels = append(out.Labels, *l)
	}
	for _, r := range types {
		out.Relationships = append(out.Relationships, *r)
	}
	for _, v := range vectors {
		out.Vectors = append(out.Vectors, *v)
	}
	slices.SortFunc(out.Labels, func(a, b SchemaLabel) int { return strings.Compare(a.Name, b.Name) })
	slices.SortFunc(out.Relationships, func(a, b SchemaRel) int { return strings.Compare(a.Type, b.Type) })
	slices.SortFunc(out.Vectors, func(a, b SchemaVector) int { return strings.Compare(a.Property, b.Property) })
	return out, nil
}

// eachName walks a bucket with keys "name\x00" + 8-byte id and calls fn once
// per name with its first ids, its first value and its number of entries.
func eachName(ctx context.Context, b *bolt.Bucket, deadline time.Time, names int, fn func(name string, ids []uint64, first []byte, n uint64, more bool) error) error {
	if b == nil {
		return nil
	}
	c := b.Cursor()
	k, v := c.First()
	for k != nil && names < schemaMaxNames {
		if err := ctx.Err(); err != nil {
			return err
		}
		if len(k) < 9 || k[len(k)-9] != 0 {
			k, v = c.Next()
			continue
		}
		prefix := bytes.Clone(k[:len(k)-8])
		first := v
		var ids []uint64
		var n uint64
		more := false
		for ; k != nil && bytes.HasPrefix(k, prefix); k, _ = c.Next() {
			if len(k) != len(prefix)+8 {
				continue
			}
			if n >= schemaCountMax || n%1024 == 1023 && (ctx.Err() != nil || time.Now().After(deadline)) {
				more = true
				break
			}
			n++
			if len(ids) < schemaSample {
				ids = append(ids, uint64(decodeNodeID(k[len(prefix):])))
			}
		}
		if err := fn(string(prefix[:len(prefix)-1]), ids, first, n, more); err != nil {
			return err
		}
		names++
		// Jump over the rest of this name.
		next := bytes.Clone(prefix)
		next[len(next)-1] = 1
		k, v = c.Seek(next)
	}
	return nil
}

func schemaType(v any) string {
	switch v.(type) {
	case nil:
		return "null"
	case string:
		return "string"
	case bool:
		return "boolean"
	case float32, float64:
		return "float"
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return "integer"
	case []any, []string, []float64, []int64:
		return "list"
	case map[string]any, Props:
		return "map"
	}
	return fmt.Sprintf("%T", v)
}
