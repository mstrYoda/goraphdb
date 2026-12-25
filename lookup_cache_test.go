package graphdb

import (
	"context"
	"fmt"
	"testing"
)

// Index lookups are cached until the next write. Raft commits used to leave the
// cache as it was, so a value looked up before it existed was never found.
func TestLookupsSeeLaterWrites(t *testing.T) {
	ctx := context.Background()
	for mode, open := range cypherModes {
		t.Run(mode, func(t *testing.T) {
			db, replica := open(t)
			if err := db.CreateUniqueConstraint("U", "k"); err != nil {
				t.Fatal(err)
			}
			if err := db.CreateIndex("x"); err != nil {
				t.Fatal(err)
			}
			check := func(when string, want int) {
				t.Helper()
				for i, d := range []*DB{db, replica} {
					if d == nil {
						continue
					}
					for _, q := range []string{
						`MATCH (n:U {k: "a"}) RETURN n.k AS k`,
						`MATCH (n:U) WHERE n.k = "a" RETURN n.k AS k`,
						`MATCH (n {x: 1}) RETURN n.k AS k`,
					} {
						res, err := d.Cypher(ctx, q)
						if err != nil || len(res.Rows) != want {
							t.Errorf("%s, db %d: %s: %v %v, want %d rows", when, i, q, res, err, want)
						}
					}
				}
			}
			check("before", 0)
			mustCypher(t, db, `CREATE (n:U {k: "a", x: 1})`)
			check("created", 1)
			mustCypher(t, db, `MATCH (n:U {k: "a"}) SET n.k = "b", n.x = 2`)
			check("changed", 0)
			mustCypher(t, db, `MATCH (n:U {k: "b"}) SET n.k = "a", n.x = 1`)
			check("changed back", 1)
			for i := range 3 {
				res, err := db.Cypher(ctx, `MERGE (n:U {k: "m"}) RETURN n.k AS k`)
				if err != nil || fmt.Sprint(res.Rows[0]["k"]) != "m" {
					t.Errorf("MERGE %d: %v %v", i, res, err)
				}
			}
			mustCypher(t, db, `MATCH (n:U {k: "a"}) DELETE n`)
			check("deleted", 0)
		})
	}
}
