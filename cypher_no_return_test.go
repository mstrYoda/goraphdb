package graphdb

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func countOf(t *testing.T, db *DB, q string) int64 {
	t.Helper()
	res := mustCypher(t, db, q)
	if len(res.Rows) != 1 {
		t.Fatalf("%s: %d rows, want 1", q, len(res.Rows))
	}
	n, ok := res.Rows[0]["c"].(int64)
	if !ok {
		t.Fatalf("%s: count = %v (%T)", q, res.Rows[0]["c"], res.Rows[0]["c"])
	}
	return n
}

// noReturnCases are write statements without RETURN on paramGraph (Alice 30
// FOLLOWS Bob 25) with a query that proves what was stored.
var noReturnCases = []struct {
	name, query string
	params      map[string]any
	check       string // returns a count as c
	before      int64
	after       int64
}{
	{"create", `CREATE (n:Person {name: "Eve"})`, nil, `MATCH (n:Person {name: "Eve"}) RETURN count(n) AS c`, 0, 1},
	{"create param", `CREATE (n:Person {name: $n})`, map[string]any{"n": "Eve"}, `MATCH (n:Person {name: "Eve"}) RETURN count(n) AS c`, 0, 1},
	{"set", `MATCH (n:Person {name: "Alice"}) SET n.age = 3`, nil, `MATCH (n:Person) WHERE n.age = 3 RETURN count(n) AS c`, 0, 1},
	{"set param", `MATCH (n:Person) WHERE n.name = $n SET n.age = $a, n.x = $a`, map[string]any{"n": "Alice", "a": 3}, `MATCH (n:Person) WHERE n.age = 3 AND n.x = 3 RETURN count(n) AS c`, 0, 1},
	{"set via hop", `MATCH (a:Person)-[:FOLLOWS]->(b) SET b.age = 3`, nil, `MATCH (n:Person {name: "Bob"}) WHERE n.age = 3 RETURN count(n) AS c`, 0, 1},
	{"delete node", `MATCH (n:Person {name: "Alice"}) DETACH DELETE n`, nil, `MATCH (n:Person) RETURN count(n) AS c`, 2, 1},
	{"delete edge", `MATCH (a:Person)-[r:FOLLOWS]->(b) DELETE r`, nil, `MATCH (a:Person)-[r:FOLLOWS]->(b) RETURN count(r) AS c`, 1, 0},
	{"set and delete", `MATCH (a:Person)-[r:FOLLOWS]->(b) SET a.age = 3 DELETE r`, nil, `MATCH (n:Person) WHERE n.age = 3 RETURN count(n) AS c`, 0, 1},
	{"merge create", `MERGE (n:Person {name: "Eve"}) ON CREATE SET n.age = 3`, nil, `MATCH (n:Person {name: "Eve"}) WHERE n.age = 3 RETURN count(n) AS c`, 0, 1},
	{"merge match", `MERGE (n:Person {name: "Alice"}) ON MATCH SET n.age = 3`, nil, `MATCH (n:Person {name: "Alice"}) WHERE n.age = 3 RETURN count(n) AS c`, 0, 1},
	{"match merge rel", `MATCH (a:Person {name: "Bob"}), (b:Person {name: "Alice"}) MERGE (a)-[:X]->(b)`, nil, `MATCH (a)-[r:X]->(b) RETURN count(r) AS c`, 0, 1},
	{"match create rel", `MATCH (a:Person {name: "Alice"}) MATCH (b:Person {name: "Bob"}) CREATE (a)-[:X]->(b)`, nil, `MATCH (a:Person {name: "Alice"})-[r:X]->(b) RETURN count(r) AS c`, 0, 1},
}

func TestWriteWithoutReturn(t *testing.T) {
	for name, run := range paramRunners {
		for _, c := range noReturnCases {
			t.Run(name+"/"+c.name, func(t *testing.T) {
				db := paramGraph(t)
				if got := countOf(t, db, c.check); got != c.before {
					t.Fatalf("before: count = %d, want %d", got, c.before)
				}
				res, err := run(db, c.query, c.params)
				if err != nil {
					t.Fatal(err)
				}
				if len(res.Rows) != 0 || len(res.Columns) != 0 {
					t.Errorf("columns %v rows %v, want none", res.Columns, res.Rows)
				}
				if got := countOf(t, db, c.check); got != c.after {
					t.Errorf("after: count = %d, want %d", got, c.after)
				}
			})
		}
	}
}

func TestWriteWithoutReturn_SurvivesReopen(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	mustCypher(t, db, `CREATE (n:Person {name: "Alice", age: 1})`)
	mustCypher(t, db, `MATCH (n:Person {name: "Alice"}) SET n.age = 3`)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if db, err = Open(dir, DefaultOptions()); err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if got := ageOf(t, db, "Alice"); got != int64(3) && got != int8(3) {
		t.Fatalf("age after reopen = %v (%T), want 3", got, got)
	}
}

// All statements of a batch, with and without RETURN, take effect.
func TestWriteWithoutReturn_MixedBatch(t *testing.T) {
	db := paramGraph(t)
	res, err := db.CypherBatch(context.Background(), []string{
		`MATCH (n:Person {name: "Alice"}) SET n.age = 3`,
		`MATCH (n:Person) RETURN count(n) AS c`,
		`MATCH (n:Person {name: "Bob"}) DETACH DELETE n`,
	})
	if err != nil || len(res) != 3 {
		t.Fatalf("batch: %v %v", res, err)
	}
	if len(res[0].Rows) != 0 || len(res[1].Rows) != 1 || len(res[2].Rows) != 0 {
		t.Fatalf("rows: %v %v %v", res[0].Rows, res[1].Rows, res[2].Rows)
	}
	if n := countOf(t, db, `MATCH (n:Person) RETURN count(n) AS c`); n != 1 {
		t.Fatalf("%d persons left, want 1", n)
	}
}

func TestWriteWithoutReturn_Raft(t *testing.T) {
	for _, c := range noReturnCases {
		t.Run(c.name, func(t *testing.T) {
			db, replica, _ := raftPair(t)
			mustCypher(t, db, `CREATE (a:Person {name: "Alice", age: 30})-[:FOLLOWS]->(b:Person {name: "Bob", age: 25})`)
			if _, err := db.CypherWithParams(context.Background(), c.query, c.params); err != nil {
				t.Fatal(err)
			}
			for name, d := range map[string]*DB{"leader": db, "replica": replica} {
				if got := countOf(t, d, c.check); got != c.after {
					t.Errorf("%s: count = %d, want %d", name, got, c.after)
				}
			}
			sameState(t, db, replica)
		})
	}
}

// A follower must send every write to the leader, even if its own (maybe
// stale) data has nothing to change.
func TestWriteOnFollowerIsRejected(t *testing.T) {
	db := paramGraph(t)
	db.SetRole("follower")
	queries := []string{
		`MATCH (n:Person {name: "Nobody"}) SET n.age = 3`,
		`MATCH (n:Person {name: "Nobody"}) DELETE n`,
		`MATCH (a:Person {name: "Nobody"}) MATCH (b:Person) CREATE (a)-[:X]->(b)`,
		`MATCH (a:Person {name: "Nobody"}) MERGE (b:Person {name: "Bob"})`,
		`MERGE (n:Person {name: "Alice"})`,
	}
	for _, c := range noReturnCases {
		queries = append(queries, c.query)
	}
	for _, q := range queries {
		params := map[string]any{"n": "Alice", "a": 1}
		if _, err := db.CypherWithParams(context.Background(), q, params); !errors.Is(err, ErrReadOnlyReplica) {
			t.Errorf("%s: err = %v, want ErrReadOnlyReplica", q, err)
		}
	}
	// EXPLAIN is not a write.
	if _, err := db.Cypher(context.Background(), `EXPLAIN MATCH (n:Person) SET n.age = 3`); err != nil {
		t.Errorf("EXPLAIN on a follower: %v", err)
	}
}

func TestExplainAndProfileWithoutReturn(t *testing.T) {
	ctx := context.Background()
	for _, c := range noReturnCases {
		t.Run(c.name, func(t *testing.T) {
			db := paramGraph(t)
			res, err := db.CypherWithParams(ctx, `EXPLAIN `+c.query, c.params)
			if err != nil {
				t.Fatal(err)
			}
			if res.Plan == nil {
				t.Error("EXPLAIN returned no plan")
			}
			_, _ = db.CypherCreate(ctx, `EXPLAIN `+c.query)
			if got := countOf(t, db, c.check); got != c.before {
				t.Fatalf("EXPLAIN executed the write: count = %d, want %d", got, c.before)
			}
			if _, err := db.CypherWithParams(ctx, `PROFILE `+c.query, c.params); err != nil {
				t.Fatal(err)
			}
			if got := countOf(t, db, c.check); got != c.after {
				t.Fatalf("PROFILE did not execute the write: count = %d, want %d", got, c.after)
			}
		})
	}
}

func TestReadOnlyEntryPointsRejectWritesWithoutReturn(t *testing.T) {
	db := paramGraph(t)
	ctx := context.Background()
	s, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Release()
	for _, c := range noReturnCases {
		_, streamErr := db.CypherStreamWithParams(ctx, c.query, c.params)
		_, snapErr := s.CypherWithParams(ctx, c.query, c.params)
		for name, err := range map[string]error{"stream": streamErr, "snapshot": snapErr} {
			if err == nil || !strings.Contains(err.Error(), "does not support write") {
				t.Errorf("%s %s: err = %v, want a rejection", name, c.query, err)
			}
		}
	}
}

func TestMissingReturnStaysAnError(t *testing.T) {
	db := paramGraph(t)
	for _, q := range []string{
		`MATCH (n)`,
		`MATCH (n:Person) WHERE n.age > 1`,
		`MATCH (n) OPTIONAL MATCH (n)-[:X]->(m)`,
		`MATCH (n) WITH n`,
		`UNWIND [1, 2] AS x`,
		`EXPLAIN MATCH (n)`,
		`MATCH (n) SET n.age = 0 WITH n`,
		`MATCH (n) SET n.age = 0 LIMIT 1`,
		`MATCH (n) DELETE n ORDER BY n.age`,
		// Writes in a UNION are not executed, so they must not be accepted.
		`MATCH (n) RETURN n UNION MATCH (m) SET m.age = 0`,
		`MATCH (n) RETURN n UNION MATCH (m) SET m.age = 0 RETURN m`,
		`MATCH (n) SET n.age = 0 RETURN n UNION MATCH (m) RETURN m`,
		`MATCH (n) RETURN n UNION MATCH (m) CREATE (x:Y)`,
		`MATCH (n) RETURN n UNION MATCH (m) MERGE (x:Y)`,
	} {
		if _, err := db.Cypher(context.Background(), q); err == nil || !strings.Contains(err.Error(), "cypher parser") {
			t.Errorf("%s: err = %v, want a parse error", q, err)
		}
	}
	if n := countOf(t, db, `MATCH (n:Person) WHERE n.age > 1 RETURN count(n) AS c`); n != 2 {
		t.Errorf("rejected statements changed the graph")
	}
}
