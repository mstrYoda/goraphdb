package graphdb

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"
	"testing"
)

// Callers that merge the same new node at once all get the one that was
// created; the slower ones used to get a unique constraint violation.
func TestMergeConcurrently(t *testing.T) {
	ctx := context.Background()
	for _, mode := range []string{"standalone", "raft"} { // shards check uniqueness on their own
		t.Run(mode, func(t *testing.T) {
			db, _ := cypherModes[mode](t)
			for _, p := range []string{"k", "other"} {
				if err := db.CreateUniqueConstraint("U", p); err != nil {
					t.Fatal(err)
				}
			}
			const rounds, callers = 60, 8
			for round := range rounds {
				var wg sync.WaitGroup
				start := make(chan struct{})
				for range callers {
					wg.Add(1)
					go func() {
						defer wg.Done()
						<-start
						res, err := db.CypherWithParams(ctx, `MERGE (n:U {k: $k}) ON CREATE SET n.c = 1 ON MATCH SET n.m = 1 RETURN n.k AS k`, map[string]any{"k": round})
						if err != nil || len(res.Rows) != 1 || fmt.Sprint(res.Rows[0]["k"]) != fmt.Sprint(round) {
							t.Errorf("round %d: %v %v", round, res, err)
						}
					}()
				}
				close(start)
				wg.Wait()
			}
			if n := countOf(t, db, `MATCH (n:U) RETURN count(n) AS c`); n != rounds {
				t.Errorf("%d nodes, want %d", n, rounds)
			}
			if n := countOf(t, db, `MATCH (n:U) WHERE n.c = 1 RETURN count(n) AS c`); n != rounds {
				t.Errorf("ON CREATE ran for %d nodes, want %d", n, rounds)
			}

			// Another caller has committed, but not yet reset the lookup cache.
			mustCypher(t, db, `CREATE (n:U {k: "late"})`)
			cache, _ := db.lookupCacheForRead()
			cache.put(lookupCacheKey{kind: 0, label: "U", prop: "k", value: lookupValue("late")}, lookupCacheEntry{})
			mustCypher(t, db, `MERGE (n:U {k: "late"}) RETURN n`)
			mustCypher(t, db, `MATCH (n:U {k: "late"}) DELETE n`)

			// A value that another node really has is still an error.
			mustCypher(t, db, `CREATE (n:U {k: "x", other: "taken"})`)
			for _, q := range []string{
				`MERGE (n:U {k: "x", other: "free"}) RETURN n`,
				`MERGE (n:U {k: "y", other: "taken"}) RETURN n`,
			} {
				if _, err := db.Cypher(ctx, q); !errors.Is(err, ErrUniqueConstraintViolation) {
					t.Errorf("%s: %v", q, err)
				}
			}
			if n := countOf(t, db, `MATCH (n:U) RETURN count(n) AS c`); n != rounds+1 {
				t.Errorf("%d nodes after refused merges, want %d", n, rounds+1)
			}
		})
	}
}

// Without a unique constraint, and for relationships, simultaneous merges of
// the same thing used to create it several times.
func TestMergeConcurrentlyWithoutConstraint(t *testing.T) {
	ctx := context.Background()
	modes := maps.Clone(cypherModes)
	modes["wal"] = func(t *testing.T) (*DB, *DB) { // like shards, saves nodes before their relationship
		db, err := Open(t.TempDir(), Options{ShardCount: 1, NoSync: true, EnableWAL: true, WALNoSync: true})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		return db, nil
	}
	for mode, open := range modes {
		t.Run(mode, func(t *testing.T) {
			db, _ := open(t)
			const rounds, callers = 25, 8
			mustCypher(t, db, `CREATE (n:Hub {k: 0})`)
			run := func(name string, call func(round, caller int) error) {
				t.Helper()
				for round := range rounds {
					var wg sync.WaitGroup
					start := make(chan struct{})
					for caller := range callers {
						wg.Add(1)
						go func() {
							defer wg.Done()
							<-start
							if err := call(round, caller); err != nil {
								t.Errorf("%s, round %d: %v", name, round, err)
							}
						}()
					}
					close(start)
					wg.Wait()
				}
			}
			cypher := func(q string) func(round, caller int) error {
				return func(round, caller int) error {
					_, err := db.CypherWithParams(ctx, q, map[string]any{"k": round})
					return err
				}
			}
			check := func(q string, want int64) {
				t.Helper()
				if got := countOf(t, db, q); got != want {
					t.Errorf("%s = %d, want %d", q, got, want)
				}
			}

			run("nodes", cypher(`MERGE (n:N {k: $k, c: "x"}) RETURN n`))
			check(`MATCH (n:N) RETURN count(n) AS c`, rounds)

			run("relationships", func(round, caller int) error {
				q := `MATCH (h:Hub), (n:N {k: $k}) MERGE (h)-[r:R]->(n) RETURN r`
				if caller%2 == 1 { // the same relationship, written from the other end
					q = `MATCH (h:Hub), (n:N {k: $k}) MERGE (n)<-[r:R]-(h) RETURN r`
				}
				_, err := db.CypherWithParams(ctx, q, map[string]any{"k": round})
				return err
			})
			check(`MATCH (h:Hub)-[r:R]->(n:N) RETURN count(r) AS c`, rounds)

			// Endpoints that do not exist yet, given in both orders.
			run("paths", func(round, caller int) error {
				q := `MERGE (a:A {k: $k})-[:S]->(b:B {k: $k})`
				if caller%2 == 1 {
					q = `MERGE (b:B {k: $k})<-[:S]-(a:A {k: $k})`
				}
				_, err := db.CypherWithParams(ctx, q, map[string]any{"k": round})
				return err
			})
			check(`MATCH (a:A) RETURN count(a) AS c`, rounds)
			check(`MATCH (b:B) RETURN count(b) AS c`, rounds)
			check(`MATCH (a:A)-[r:S]->(b:B) RETURN count(r) AS c`, rounds)

			// Different relationships between the same nodes stay different.
			run("properties", func(round, caller int) error {
				_, err := db.CypherWithParams(ctx, `MATCH (h:Hub), (n:N {k: $k}) MERGE (h)-[r:P {v: $v}]->(n)`, map[string]any{"k": round, "v": caller % 2})
				return err
			})
			check(`MATCH (h:Hub)-[r:P]->(n:N) RETURN count(r) AS c`, 2*rounds)

			run("batches", func(round, caller int) error {
				p := map[string]any{"k": round}
				q := []string{`MERGE (n:Batch {k: $k}) RETURN n`, `MATCH (h:Hub), (n:N {k: $k}) MERGE (h)-[:Q]->(n)`}
				if caller%2 == 1 {
					for _, s := range q {
						if _, err := db.CypherWithParams(ctx, s, p); err != nil {
							return err
						}
					}
					return nil
				}
				_, err := db.CypherBatchWithParams(ctx, q, []map[string]any{p, p})
				return err
			})
			check(`MATCH (n:Batch) RETURN count(n) AS c`, rounds)
			check(`MATCH (h:Hub)-[r:Q]->(n:N) RETURN count(r) AS c`, rounds)

			if err := db.CreateUniqueConstraint("V", "k"); err != nil {
				t.Fatal(err)
			}
			run("constraint", func(round, caller int) error {
				p := map[string]any{"k": round}
				switch caller % 3 {
				case 0:
					_, err := db.CypherWithParams(ctx, `MERGE (h:Side {k: $k}) MERGE (v:V {k: $k}) MERGE (h)-[:T]->(v)`, p)
					return err
				case 1:
					_, err := db.CypherBatchWithParams(ctx, []string{`MERGE (v:V {k: $k}) RETURN v`}, []map[string]any{p})
					return err
				}
				_, err := db.CypherWithParams(ctx, `MERGE (v:V {k: $k}) RETURN v`, p)
				return err
			})
			check(`MATCH (v:V) RETURN count(v) AS c`, rounds)
			check(`MATCH (h:Side)-[r:T]->(v:V) RETURN count(r) AS c`, rounds)
		})
	}
}
