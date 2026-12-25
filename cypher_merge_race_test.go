package graphdb

import (
	"context"
	"errors"
	"fmt"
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
			cache.put(lookupCacheKey{kind: 0, label: "U", prop: "k", value: "late"}, lookupCacheEntry{})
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
