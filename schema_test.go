package graphdb

import (
	"context"
	"fmt"
	"reflect"
	"testing"
)

func TestSchema(t *testing.T) {
	for _, shards := range []int{1, 3} {
		o := DefaultOptions()
		o.ShardCount = shards
		db, err := Open(t.TempDir(), o)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		ctx := context.Background()
		if s, err := db.Schema(ctx); err != nil || len(s.Labels)+len(s.Relationships)+len(s.Vectors) != 0 {
			t.Fatalf("empty graph: %+v %v", s, err)
		}
		var prev NodeID
		for i := 0; i < 900; i++ {
			p := Props{"id": i}
			if i%2 == 0 {
				p["name"] = fmt.Sprint("n", i)
			}
			labels := []string{"Person"}
			if i%3 == 0 {
				labels = []string{"Person", "Per"} // a name that is a prefix of another
			}
			id, err := db.AddNodeWithLabels(labels, p)
			if err != nil {
				t.Fatal(err)
			}
			if i > 0 {
				if _, err := db.AddEdge(prev, id, "KNOWS", nil); err != nil {
					t.Fatal(err)
				}
			}
			prev = id
		}
		plain, _ := db.AddNode(Props{"x": 1})
		db.AddEdge(prev, plain, "OWNS", nil)
		for i := 1; i <= 5; i++ {
			if err := db.SetVector(ctx, NodeID(i), "embedding", []float32{1, 2, 3}); err != nil {
				t.Fatal(err)
			}
		}
		db.CreateIndex("id")
		db.CreateUniqueConstraint("Person", "id")

		s, err := db.Schema(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(s.Labels) != 2 || s.Labels[0].Name != "Per" || s.Labels[0].Count != 300 || s.Labels[1].Count != 900 || s.Labels[1].AtLeast {
			t.Fatalf("%d shards: %+v", shards, s.Labels)
		}
		p := s.Labels[1].Properties
		if len(p) != 2 || p[0].Name != "id" || !reflect.DeepEqual(p[0].Types, []string{"integer"}) || p[0].Seen != s.Labels[1].Sampled || p[1].Seen*2 < s.Labels[1].Sampled-9 {
			t.Errorf("%d shards: %+v of %d", shards, p, s.Labels[1].Sampled)
		}
		if len(s.Relationships) != 2 || s.Relationships[0].Count != 899 || s.Relationships[1].Connections[0] != (SchemaConnection{"Person", "", 1}) {
			t.Errorf("%d shards: %+v", shards, s.Relationships)
		}
		if len(s.Relationships[0].Connections) != 3 || s.Relationships[0].Connections[0].To != "Person" {
			t.Errorf("%d shards: %+v", shards, s.Relationships[0].Connections)
		}
		if len(s.Vectors) != 1 || s.Vectors[0] != (SchemaVector{Property: "embedding", Dimensions: 3, Count: 5}) {
			t.Errorf("%d shards: %+v", shards, s.Vectors)
		}
		if !reflect.DeepEqual(s.Indexes, []string{"id"}) || len(s.Constraints) != 1 || s.Nodes != 901 {
			t.Errorf("%d shards: %+v", shards, s)
		}
		c, cancel := context.WithCancel(ctx)
		cancel()
		if _, err := db.Schema(c); err == nil {
			t.Error("cancelled context")
		}
	}
}

func TestPlanNamesProperties(t *testing.T) {
	db := obsDB(t)
	r, err := db.Cypher(context.Background(), "EXPLAIN MATCH (n:P) RETURN n.name")
	if err != nil || r.Plan.Root.Details != "n.name" {
		t.Fatalf("%v %+v", err, r.Plan.Root)
	}
}
