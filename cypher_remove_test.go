package graphdb

import (
	"context"
	"fmt"
	"testing"
)

func TestRemoveAndDetachDelete(t *testing.T) {
	ctx := context.Background()
	const seed = `CREATE (a:P:Old {n: "a", x: 1, u: "ua"})-[:R {w: 1, k: 2}]->(b:P:Old {n: "b", x: 2, u: "ub"})`
	count := func(pattern string) string { return "MATCH " + pattern + " RETURN count(*) AS c" }

	cases := []struct {
		name, query string
		ret         string         // expected rows, "" for none
		want        map[string]int // count query -> count afterwards
	}{
		{"property", `MATCH (a:P {n: "a"}) REMOVE a.x RETURN a.x, a.n`, "[map[a.n:a a.x:<nil>]]",
			map[string]int{count(`(a {x: 1})`): 0, count(`(a) WHERE a.x >= 1`): 1, count(`(a {n: "a"})`): 1}},
		{"several", `MATCH (a:P {n: "a"})-[r:R]->(b) REMOVE a.x, r.w, b:Old`, "",
			map[string]int{count(`(a {x: 1})`): 0, count(`()-[r:R {w: 1}]->()`): 0, count(`()-[r:R {k: 2}]->()`): 1, count(`(b:Old)`): 1, count(`(b:P)`): 2}},
		{"labels", `MATCH (a {n: "a"}) REMOVE a:P:Old RETURN a.n`, "[map[a.n:a]]",
			map[string]int{count(`(b:Old)`): 1, count(`(b:P)`): 1, count(`(a {n: "a"})`): 1}},
		{"missing", `MATCH (a:P) REMOVE a.nope, a:Nope`, "",
			map[string]int{count(`(b:P)`): 2, count(`(a {x: 1})`): 1}},
		{"set then remove", `MATCH (a:P {n: "a"}) SET a.x = 5, a.y = 1 REMOVE a.x RETURN a.x, a.y`, "[map[a.x:<nil> a.y:1]]",
			map[string]int{count(`(a {x: 5})`): 0, count(`(a {y: 1})`): 1}},
		{"remove then set", `MATCH (a:P {n: "a"}) REMOVE a.x SET a.x = 5`, "",
			map[string]int{count(`(a {x: 5})`): 1, count(`(a {x: 1})`): 0}},
		// All rows finish one clause before the next clause starts.
		{"clause by clause", `MATCH (a:P), (b:P) WHERE a.n <> b.n SET a.z = 1 REMOVE b.z`, "",
			map[string]int{count(`(a {z: 1})`): 0}},
		{"set null", `MATCH (a:P {n: "a"})-[r:R]->(b) SET a.x = null, r.w = null`, "",
			map[string]int{count(`(a {x: 1})`): 0, count(`()-[r:R {w: 1}]->()`): 0}},
		{"optional null", `MATCH (b:P {n: "b"}) OPTIONAL MATCH (b)-[r:R]->(c) REMOVE r.w, c.x, c:P`, "",
			map[string]int{count(`(b:P)`): 2, count(`()-[r:R {w: 1}]->()`): 1}},
		{"remove and delete", `MATCH (a:P {n: "a"})-[r:R]->(b) REMOVE b.x DELETE r`, "",
			map[string]int{count(`()-[r:R]->()`): 0, count(`(b {x: 2})`): 0}},
		{"detach delete", `MATCH (a:P {n: "a"}) DETACH DELETE a`, "",
			map[string]int{count(`(b:P)`): 1, count(`()-[r:R]->()`): 0, count(`(a {x: 1})`): 0}},
		{"detach delete all", `match (n) detach delete n`, "",
			map[string]int{count(`(n)`): 0, count(`()-[r]->()`): 0}},
		{"detach delete list", `MATCH (a:P {n: "a"})-[r:R]->(b) SET b.x = 9 DETACH DELETE r, a RETURN b.x`, "[map[b.x:9]]",
			map[string]int{count(`(b:P)`): 1, count(`()-[r]->()`): 0}},
		{"explain remove", `EXPLAIN MATCH (a:P) REMOVE a.x`, "",
			map[string]int{count(`(a {x: 1})`): 1}},
		{"explain detach", `EXPLAIN MATCH (a:P) DETACH DELETE a`, "",
			map[string]int{count(`(a:P)`): 2}},
	}
	for mode, open := range cypherModes {
		for _, c := range cases {
			t.Run(mode+"/"+c.name, func(t *testing.T) {
				db, replica := open(t)
				if err := db.CreateIndex("x"); err != nil {
					t.Fatal(err)
				}
				mustCypher(t, db, seed)
				res, err := db.Cypher(ctx, c.query)
				if err != nil {
					t.Fatal(err)
				}
				if got := fmt.Sprint(res.Rows); c.ret != "" && got != c.ret {
					t.Errorf("rows = %s, want %s", got, c.ret)
				}
				for q, want := range c.want {
					for i, d := range []*DB{db, replica} {
						if d == nil {
							continue
						}
						if got := countOf(t, d, q); got != int64(want) {
							t.Errorf("db %d: %s = %d, want %d", i, q, got, want)
						}
					}
				}
			})
		}

		// A removed label or property gives its unique value back.
		t.Run(mode+"/unique", func(t *testing.T) {
			db, _ := open(t)
			if err := db.CreateUniqueConstraint("P", "u"); err != nil {
				t.Fatal(err)
			}
			mustCypher(t, db, seed)
			mustCypher(t, db, `MATCH (a {n: "a"}) REMOVE a:P`)
			mustCypher(t, db, `MATCH (b {n: "b"}) REMOVE b.u`)
			mustCypher(t, db, `CREATE (c:P {u: "ua"})`)
			mustCypher(t, db, `CREATE (c:P {u: "ub"})`)
			// Several shards only check uniqueness within each shard.
			if _, err := db.Cypher(ctx, `CREATE (c:P {u: "ub"})`); err == nil && mode != "sharded" {
				t.Error("duplicate accepted")
			}
		})
	}
}

func TestRemoveAndDetachDeleteErrors(t *testing.T) {
	db := paramGraph(t)
	for _, q := range []string{
		`MATCH (n:Person) REMOVE n`,
		`MATCH (n:Person) REMOVE n.`,
		`MATCH (n:Person) REMOVE n:`,
		`MATCH (n:Person) REMOVE z.age`,
		`MATCH (n:Person) REMOVE z:Person`,
		`MATCH (a:Person)-[r:FOLLOWS]->(b) REMOVE r:FOLLOWS`,
		`MATCH (n:Person) DETACH n`,
		`MATCH (n:Person) DETACH DELETE`,
		`MATCH (n:Person) DETACH DELETE z`,
		`MATCH (n:Person) REMOVE n.age CREATE (m:X)`,
		`MATCH (n:Person) REMOVE n.age RETURN n.name UNION MATCH (n:Person) RETURN n.name`,
	} {
		if _, err := db.Cypher(context.Background(), q); err == nil {
			t.Errorf("%s: no error", q)
		}
	}
	if n := countOf(t, db, `MATCH (n:Person) WHERE n.age > 0 RETURN count(*) AS c`); n != 2 {
		t.Errorf("%d people with an age left, want 2", n)
	}
	// DETACH is not reserved.
	mustCypher(t, db, `MATCH (detach:Person) SET detach.detach = 1 RETURN detach.detach AS detach`)
}

// A nil value in an update removes the property in every write path.
func TestUpdateNilRemovesProperty(t *testing.T) {
	for mode, open := range cypherModes {
		t.Run(mode, func(t *testing.T) {
			db, _ := open(t)
			check := func(what string, props Props, err error) {
				t.Helper()
				if _, has := props["x"]; err != nil || has || props["y"] == nil {
					t.Errorf("%s: %v %v", what, props, err)
				}
			}
			a, err := db.AddNode(Props{"x": 1, "y": 1})
			if err != nil {
				t.Fatal(err)
			}
			b, _ := db.AddNode(Props{"x": 1, "y": 1})
			e, err := db.AddEdge(a, b, "R", Props{"x": 1, "y": 1})
			if err != nil {
				t.Fatal(err)
			}
			if err := db.UpdateNode(a, Props{"x": nil}); err != nil {
				t.Fatal(err)
			}
			n, err := db.GetNode(a)
			check("UpdateNode", n.Props, err)
			if err := db.UpdateEdge(e, Props{"x": nil}); err != nil {
				t.Fatal(err)
			}
			edge, err := db.GetEdge(e)
			check("UpdateEdge", edge.Props, err)
			tx, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			if err := tx.UpdateNode(b, Props{"x": nil}); err != nil {
				t.Fatal(err)
			}
			if n, err = tx.GetNode(b); err == nil {
				check("Tx read", n.Props, err)
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			n, err = db.GetNode(b)
			check("Tx.UpdateNode", n.Props, err)
		})
	}
}
