package graphdb

import (
	"context"
	"fmt"
	"testing"
)

// The label of the node at the other end of a relationship must be checked,
// whichever way a pattern of one hop is executed.
func TestOneHopChecksTargetLabel(t *testing.T) {
	for name, shards := range map[string]int{"standalone": 1, "sharded": 3} {
		t.Run(name, func(t *testing.T) {
			opts := DefaultOptions()
			opts.ShardCount = shards
			db := testDB(t, opts)
			ctx := context.Background()
			node := func(label string, props Props) NodeID {
				id, err := db.AddNodeWithLabels([]string{label}, props)
				if err != nil {
					t.Fatal(err)
				}
				return id
			}
			hub := node("Hub", Props{"name": "h"})
			for i := range 6 {
				id := node([]string{"Wanted", "Other"}[i%2], Props{"n": i})
				for _, e := range [][2]NodeID{{hub, id}, {id, hub}} {
					if _, err := db.AddEdge(e[0], e[1], "LINK", Props{"w": 1}); err != nil {
						t.Fatal(err)
					}
				}
			}

			for _, pattern := range []string{
				`(h:Hub {name: "h"})-[:LINK]->(m:Wanted)`,
				`(h:Hub {name: "h"})<-[:LINK]-(m:Wanted)`,
				`(h:Hub {name: "h"})-[r:LINK]->(m:Wanted)`,
				`(h:Hub {name: "h"})-[r:LINK {w: 1}]->(m:Wanted)`,
				`(h:Hub {name: "h"})-[]->(m:Wanted)`,
				`(h:Hub)-[:LINK]->(m:Wanted)`,
				`(m:Wanted)-[:LINK]->(h:Hub {name: "h"})`,
			} {
				for rest, rows := range map[string]int{
					` RETURN m.n AS n`:                3,
					` RETURN m`:                       3,
					` RETURN h, m`:                    3,
					` RETURN m.n AS n ORDER BY n`:     3,
					` RETURN m.n AS n LIMIT 3`:        3,
					` WHERE m.n >= 0 RETURN m.n AS n`: 3,
					` RETURN DISTINCT m.n AS n`:       3,
					` RETURN m.n AS n, count(*) AS c`: 3,
					` WITH m RETURN m.n AS n`:         3,
					` RETURN count(m) AS total`:       1,
					` RETURN count(*) AS total`:       1,
				} {
					q := "MATCH " + pattern + rest
					res, err := db.Cypher(ctx, q)
					if err != nil {
						t.Fatalf("%s: %v", q, err)
					}
					if len(res.Rows) != rows {
						t.Errorf("%s: %d rows, want %d", q, len(res.Rows), rows)
					}
					for _, row := range res.Rows {
						if total, ok := row["total"]; ok && fmt.Sprint(total) != "3" {
							t.Errorf("%s: counted %v, want 3", q, total)
						}
						n := row["n"]
						if m, ok := row["m"].(*Node); ok {
							n = m.Props["n"]
						}
						if n != nil && fmt.Sprint(n) != "0" && fmt.Sprint(n) != "2" && fmt.Sprint(n) != "4" {
							t.Errorf("%s: returned node %v of another label", q, n)
						}
					}
				}
				it, err := db.CypherStream(ctx, "MATCH "+pattern+" RETURN m.n AS n")
				if err != nil {
					t.Fatal(err)
				}
				streamed := 0
				for it.Next() {
					streamed++
				}
				if err := it.Err(); err != nil || streamed != 3 {
					t.Errorf("stream %s: %d rows, %v, want 3", pattern, streamed, err)
				}
				it.Close()
			}

			if _, err := db.Cypher(ctx, `MATCH (h:Hub {name: "h"})-[:LINK]->(m:Wanted) DETACH DELETE m`); err != nil {
				t.Fatal(err)
			}
			res, err := db.Cypher(ctx, `MATCH (m:Other) RETURN m.n AS n`)
			if err != nil || len(res.Rows) != 3 {
				t.Errorf("DELETE of Wanted left %d Other nodes, %v, want 3", len(res.Rows), err)
			}
		})
	}
}
