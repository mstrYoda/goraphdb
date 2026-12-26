package graphdb

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
)

// paramGraph is a standalone database with Alice (age 30) FOLLOWS Bob (25).
func paramGraph(t *testing.T) *DB {
	t.Helper()
	db := testDB(t)
	mustCypher(t, db, `CREATE (a:Person {name: "Alice", age: 30})-[:FOLLOWS]->(b:Person {name: "Bob", age: 25})`)
	return db
}

func mustCypher(t *testing.T, db *DB, q string) *CypherResult {
	t.Helper()
	res, err := db.Cypher(context.Background(), q)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return res
}

func ageOf(t *testing.T, db *DB, name string) any {
	t.Helper()
	res := mustCypher(t, db, `MATCH (p:Person {name: "`+name+`"}) RETURN p.age`)
	if len(res.Rows) != 1 {
		t.Fatalf("%s: got %d rows, want 1", name, len(res.Rows))
	}
	return res.Rows[0]["p.age"]
}

// paramRunners are the ways a caller can run a parameterized statement; all
// of them must have the same effect.
var paramRunners = map[string]func(*DB, string, map[string]any) (*CypherResult, error){
	"CypherWithParams": func(db *DB, q string, p map[string]any) (*CypherResult, error) {
		return db.CypherWithParams(context.Background(), q, p)
	},
	"Prepared": func(db *DB, q string, p map[string]any) (*CypherResult, error) {
		pq, err := db.PrepareCypher(q)
		if err != nil {
			return nil, err
		}
		return db.ExecutePreparedWithParams(context.Background(), pq, p)
	},
	"Batch": func(db *DB, q string, p map[string]any) (*CypherResult, error) {
		res, err := db.CypherBatchWithParams(context.Background(), []string{q}, []map[string]any{p})
		if err != nil {
			return nil, err
		}
		return res[0], nil
	},
}

func TestParams_WritesPersist(t *testing.T) {
	for name, run := range paramRunners {
		t.Run(name, func(t *testing.T) {
			db := paramGraph(t)
			do := func(q string, p map[string]any) *CypherResult {
				t.Helper()
				res, err := run(db, q, p)
				if err != nil {
					t.Fatalf("%s: %v", q, err)
				}
				return res
			}

			// SET, twice with different values: the cached AST must not keep
			// the first call's values.
			for _, v := range []int64{41, 42} {
				res := do(`MATCH (p:Person {name: $n}) SET p.age = $v RETURN p.age`, map[string]any{"n": "Alice", "v": v})
				if len(res.Rows) != 1 || res.Rows[0]["p.age"] != v {
					t.Fatalf("SET returned %v, want age %d", res.Rows, v)
				}
				if got := ageOf(t, db, "Alice"); got != v {
					t.Fatalf("stored age = %v (%T), want %d", got, got, v)
				}
			}

			// CREATE node and MATCH ... CREATE edge with parameterized props.
			do(`CREATE (p:Person {name: $n, age: $v}) RETURN p.name`, map[string]any{"n": "Carol", "v": 7})
			if got := ageOf(t, db, "Carol"); got != int64(7) {
				t.Fatalf("Carol age = %v (%T), want int64 7", got, got)
			}
			do(`MATCH (a:Person {name: $a}) MATCH (b:Person {name: $b}) CREATE (a)-[:KNOWS {since: $y}]->(b) RETURN 1`,
				map[string]any{"a": "Carol", "b": "Bob", "y": 2026})
			res := mustCypher(t, db, `MATCH (a:Person {name: "Carol"})-[r:KNOWS]->(b) RETURN b.name, r.since`)
			if len(res.Rows) != 1 || res.Rows[0]["b.name"] != "Bob" || res.Rows[0]["r.since"] != int64(2026) {
				t.Fatalf("edge = %v", res.Rows)
			}

			// MERGE: create, then match.
			merge := `MERGE (p:Person {name: $n}) ON CREATE SET p.age = $c ON MATCH SET p.age = $m RETURN p.age`
			p := map[string]any{"n": "Dan", "c": 1, "m": 2}
			do(merge, p)
			if got := ageOf(t, db, "Dan"); got != int64(1) {
				t.Fatalf("MERGE create: age = %v", got)
			}
			do(merge, p)
			if got := ageOf(t, db, "Dan"); got != int64(2) {
				t.Fatalf("MERGE match: age = %v", got)
			}
			do(`MATCH (a:Person {name: $a}) MATCH (b:Person {name: $b}) MERGE (a)-[r:LIKES {w: $w}]->(b) RETURN 1`,
				map[string]any{"a": "Dan", "b": "Bob", "w": 3})
			if res := mustCypher(t, db, `MATCH (a:Person {name: "Dan"})-[r:LIKES]->(b) RETURN r.w`); len(res.Rows) != 1 || res.Rows[0]["r.w"] != int64(3) {
				t.Fatalf("MERGE relationship = %v", res.Rows)
			}

			// DELETE.
			do(`MATCH (p:Person {name: $n}) DETACH DELETE p RETURN 1`, map[string]any{"n": "Alice"})
			if res := mustCypher(t, db, `MATCH (p:Person {name: "Alice"}) RETURN p.name`); len(res.Rows) != 0 {
				t.Fatalf("Alice still present after DELETE")
			}
		})
	}
}

func TestParams_ReadsMatchLiterals(t *testing.T) {
	cases := []struct {
		param, literal string
		params         map[string]any
	}{
		{`MATCH (p:Person {name: $n}) RETURN p.age`, `MATCH (p:Person {name: "Alice"}) RETURN p.age`, map[string]any{"n": "Alice"}},
		{`MATCH (p:Person) WHERE p.age > $a RETURN p.name`, `MATCH (p:Person) WHERE p.age > 26 RETURN p.name`, map[string]any{"a": 26}},
		{`MATCH (p:Person {name: $n})-[:FOLLOWS]->(f) RETURN f.name`, `MATCH (p:Person {name: "Alice"})-[:FOLLOWS]->(f) RETURN f.name`, map[string]any{"n": "Alice"}},
		{`MATCH (a:Person {name: $a}), (b:Person {name: $b}), p = shortestPath((a)-[:FOLLOWS*..5]->(b)) RETURN length(p)`,
			`MATCH (a:Person {name: "Alice"}), (b:Person {name: "Bob"}), p = shortestPath((a)-[:FOLLOWS*..5]->(b)) RETURN length(p)`,
			map[string]any{"a": "Alice", "b": "Bob"}},
		{`MATCH (p:Person) RETURN p.name ORDER BY p.name SKIP $s LIMIT $l`, `MATCH (p:Person) RETURN p.name ORDER BY p.name SKIP 1 LIMIT 1`, map[string]any{"s": 1, "l": 1}},
		{`MATCH (p:Person) WITH p ORDER BY p.name LIMIT $l RETURN p.name`, `MATCH (p:Person) WITH p ORDER BY p.name LIMIT 1 RETURN p.name`, map[string]any{"l": 1}},
		{`UNWIND $xs AS x RETURN x`, `UNWIND [1,2] AS x RETURN x`, map[string]any{"xs": []any{1, 2}}},
		{`MATCH (p:Person {name: $a}) RETURN p.name UNION MATCH (p:Person {name: $b}) RETURN p.name`,
			`MATCH (p:Person {name: "Alice"}) RETURN p.name UNION MATCH (p:Person {name: "Bob"}) RETURN p.name`,
			map[string]any{"a": "Alice", "b": "Bob"}},
	}
	db := paramGraph(t)
	for _, indexed := range []bool{false, true} {
		if indexed {
			if err := db.CreateIndex("name"); err != nil {
				t.Fatal(err)
			}
			if err := db.CreateIndex("age"); err != nil {
				t.Fatal(err)
			}
		}
		for _, c := range cases {
			want := mustCypher(t, db, c.literal)
			if len(want.Rows) == 0 {
				t.Fatalf("bad case, no rows: %s", c.literal)
			}
			for name, run := range paramRunners {
				got, err := run(db, c.param, c.params)
				if err != nil {
					t.Errorf("%s %s: %v", name, c.param, err)
					continue
				}
				if !reflect.DeepEqual(got.Rows, want.Rows) {
					t.Errorf("%s indexed=%v %s\n got %v\nwant %v", name, indexed, c.param, got.Rows, want.Rows)
				}
			}
			it, err := db.CypherStreamWithParams(context.Background(), c.param, c.params)
			if err != nil {
				t.Errorf("stream %s: %v", c.param, err)
				continue
			}
			var rows []map[string]any
			for it.Next() {
				rows = append(rows, it.Row())
			}
			it.Close()
			if !reflect.DeepEqual(rows, want.Rows) {
				t.Errorf("stream %s\n got %v\nwant %v", c.param, rows, want.Rows)
			}
		}
	}
}

// A parameter without a value must fail before anything is read or written,
// on every entry point.
func TestParams_MissingIsAnError(t *testing.T) {
	db := paramGraph(t)
	ctx := context.Background()
	queries := []string{
		`MATCH (p:Person {name: $n}) RETURN p.name`,
		`MATCH (p:Person) WHERE p.name = $n RETURN p.name`,
		`MATCH (p:Person) RETURN p.name LIMIT $n`,
		`MATCH (p:Person) SET p.age = $n RETURN p.name`,
		`CREATE (p:Person {name: $n}) RETURN p.name`,
		`MERGE (p:Person {name: $n}) RETURN p.name`,
	}
	for _, q := range queries {
		calls := map[string]func() error{
			"Cypher":           func() error { _, err := db.Cypher(ctx, q); return err },
			"CypherWithParams": func() error { _, err := db.CypherWithParams(ctx, q, map[string]any{"other": 1}); return err },
			"CypherBatch":      func() error { _, err := db.CypherBatch(ctx, []string{q}); return err },
			"CypherStream":     func() error { _, err := db.CypherStream(ctx, q); return err },
			"ExecutePrepared": func() error {
				pq, err := db.PrepareCypher(q)
				if err != nil {
					t.Fatalf("prepare %s: %v", q, err)
				}
				_, err = db.ExecutePrepared(ctx, pq)
				return err
			},
			"CypherCreate": func() error { _, err := db.CypherCreate(ctx, q); return err },
			"Snapshot": func() error {
				s, err := db.Snapshot()
				if err != nil {
					t.Fatal(err)
				}
				defer s.Release()
				_, err = s.Cypher(ctx, q)
				return err
			},
		}
		for name, call := range calls {
			err := call()
			if err == nil {
				t.Errorf("%s(%s) succeeded without $n", name, q)
			} else if errors.Is(err, ErrQueryPanic) {
				t.Errorf("%s(%s) panicked", name, q)
			}
		}
	}
	if res := mustCypher(t, db, `MATCH (p:Person) RETURN p.name`); len(res.Rows) != 2 {
		t.Fatalf("rejected queries changed the graph: %v", res.Rows)
	}
	if got := ageOf(t, db, "Alice"); got != int64(30) {
		t.Fatalf("rejected SET changed age to %v", got)
	}
}

func TestParams_BadLimit(t *testing.T) {
	db := paramGraph(t)
	for _, v := range []any{-1, "10", 1.5, nil} {
		_, err := db.CypherWithParams(context.Background(), `MATCH (p:Person) RETURN p.name LIMIT $l`, map[string]any{"l": v})
		if err == nil || !strings.Contains(err.Error(), "LIMIT") {
			t.Errorf("LIMIT %v: err = %v, want a LIMIT error", v, err)
		}
	}
}

// Preparing a write must not make later plain calls with the same text run
// as a read and drop the mutation.
func TestPrepareWriteDoesNotPoisonCache(t *testing.T) {
	db := paramGraph(t)
	q := `MATCH (p:Person {name: "Alice"}) SET p.age = 99 RETURN p.age`
	pq, err := db.PrepareCypher(q)
	if err != nil {
		t.Fatal(err)
	}
	mustCypher(t, db, q)
	if got := ageOf(t, db, "Alice"); got != int64(99) {
		t.Fatalf("after prepare + Cypher: age = %v, want 99", got)
	}
	mustCypher(t, db, `MATCH (p:Person {name: "Alice"}) SET p.age = 1 RETURN p.age`)
	if _, err := db.ExecutePrepared(context.Background(), pq); err != nil {
		t.Fatal(err)
	}
	if got := ageOf(t, db, "Alice"); got != int64(99) {
		t.Fatalf("after ExecutePrepared: age = %v, want 99", got)
	}
}

// Read-only entry points must refuse writes instead of ignoring them.
func TestReadOnlyEntryPointsRejectWrites(t *testing.T) {
	db := paramGraph(t)
	ctx := context.Background()
	for _, q := range []string{
		`MATCH (p:Person) SET p.age = 0 RETURN p.name`,
		`MATCH (p:Person) DELETE p RETURN 1`,
		`MERGE (p:Person {name: "Zed"}) RETURN p.name`,
		`CREATE (p:Person {name: "Zed"})`,
	} {
		s, err := db.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		_, snapErr := s.Cypher(ctx, q)
		s.Release()
		_, streamErr := db.CypherStream(ctx, q)
		for name, err := range map[string]error{"snapshot": snapErr, "stream": streamErr} {
			if err == nil || errors.Is(err, ErrQueryPanic) {
				t.Errorf("%s %s: err = %v, want a clean rejection", name, q, err)
			}
		}
	}
}

func TestExplainDoesNotWrite(t *testing.T) {
	db := paramGraph(t)
	res := mustCypher(t, db, `EXPLAIN MATCH (p:Person {name: "Alice"}) SET p.age = 0 RETURN p.name`)
	if res.Plan == nil {
		t.Error("EXPLAIN returned no plan")
	}
	if got := ageOf(t, db, "Alice"); got != int64(30) {
		t.Fatalf("EXPLAIN changed age to %v", got)
	}
}
