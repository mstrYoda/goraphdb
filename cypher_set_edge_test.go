package graphdb

import (
	"context"
	"testing"
)

// cypherModes opens a database per write path; the second one, if any, is its
// Raft replica.
var cypherModes = map[string]func(t *testing.T) (*DB, *DB){
	"standalone": func(t *testing.T) (*DB, *DB) {
		db, err := Open(t.TempDir(), Options{ShardCount: 1, NoSync: true})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		return db, nil
	},
	"sharded": func(t *testing.T) (*DB, *DB) {
		db, err := Open(t.TempDir(), Options{ShardCount: 3, NoSync: true})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		return db, nil
	},
	"raft": func(t *testing.T) (*DB, *DB) {
		db, replica, _ := raftPair(t)
		return db, replica
	},
}

// SET on a relationship used to report success and store nothing.
func TestSetRelationshipProperty(t *testing.T) {
	ctx := context.Background()
	for name, open := range cypherModes {
		t.Run(name, func(t *testing.T) {
			db, replica := open(t)
			run := func(q string) *CypherResult {
				t.Helper()
				res, err := db.Cypher(ctx, q)
				if err != nil {
					t.Fatalf("%s: %v", q, err)
				}
				return res
			}
			check := func(q string, want ...any) {
				t.Helper()
				for _, d := range []*DB{db, replica} {
					if d == nil {
						continue
					}
					res, err := d.Cypher(ctx, q)
					if err != nil || len(res.Rows) != 1 {
						t.Fatalf("%s: %v %v", q, res, err)
					}
					for i, c := range res.Columns {
						if valueString(res.Rows[0][c]) != valueString(want[i]) {
							t.Errorf("%s: %s = %v, want %v", q, c, res.Rows[0][c], want[i])
						}
					}
				}
			}
			run(`CREATE (a:P {n: "a"})-[:X {keep: "k", w: 0}]->(b:P {n: "b"})`)
			run(`CREATE (a:P {n: "c"})-[:Y]->(b:P {n: "d"})`)

			res := run(`MATCH (a:P)-[r:X]->(b) SET r.w = 1, r.v = r.w, a.seen = r.w RETURN r.w, r.v`)
			if len(res.Rows) != 1 || valueString(res.Rows[0]["r.w"]) != "1" || valueString(res.Rows[0]["r.v"]) != "1" {
				t.Errorf("RETURN after SET: %v", res.Rows)
			}
			check(`MATCH (a:P)-[r:X]->(b) RETURN r.w, r.v, r.keep, a.seen`, 1, 1, "k", 1)

			run(`MATCH (a:P)-[r:Y]->(b) SET r.w = 5`) // had no properties
			check(`MATCH (a:P)-[r:Y]->(b) RETURN r.w`, 5)

			run(`MATCH (a:P {n: "a"}), (b:P {n: "b"}) MERGE (a)-[r:X]->(b) ON MATCH SET r.w = 2`)
			check(`MATCH (a:P)-[r:X]->(b) RETURN r.w, r.keep`, 2, "k")
			run(`MATCH (a:P {n: "a"}), (b:P {n: "b"}) MERGE (a)-[r:Z]->(b) ON CREATE SET r.w = 3`)
			check(`MATCH (a:P)-[r:Z]->(b) RETURN r.w`, 3)

			// Null after OPTIONAL MATCH: nothing to set, no error.
			run(`MATCH (a:P {n: "b"}) OPTIONAL MATCH (a)-[r:NONE]->(c) SET r.w = 1`)

			for _, q := range []string{`MATCH (a:P) SET z.w = 1`, `MATCH (a:P) DELETE z`} {
				if _, err := db.Cypher(ctx, q); err == nil {
					t.Errorf("%s: no error for an undefined variable", q)
				}
			}
			if n := db.EdgeCount(); n != 3 {
				t.Errorf("%d edges, want 3", n)
			}
		})
	}
}
