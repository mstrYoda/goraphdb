package graphdb

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

// limitQueries cover the execution paths that apply a final LIMIT. %s is the
// operand of LIMIT.
var limitQueries = []string{
	`MATCH (n) RETURN n LIMIT %s`,
	`MATCH (n) RETURN n.name AS name SKIP 1 LIMIT %s`,
	`MATCH (n:Person) RETURN n.name LIMIT %s`,
	`MATCH (n:Person) RETURN DISTINCT n.city LIMIT %s`,
	`MATCH (n:Person) RETURN count(*) LIMIT %s`,
	`MATCH (n:Person) RETURN count(n) AS c LIMIT %s`,
	`MATCH (n:Person) RETURN n.city, count(*) AS c, avg(n.age) ORDER BY c DESC LIMIT %s`,
	`MATCH (n:Person) RETURN n.name ORDER BY n.age LIMIT %s`,
	`MATCH (n:Person) RETURN n.name AS x ORDER BY x DESC SKIP 1 LIMIT %s`,
	`MATCH (n:Person) RETURN n.name ORDER BY n.age, n.name LIMIT %s`,
	`MATCH (n:Person) RETURN n.name ORDER BY n.idx LIMIT %s`,
	`MATCH (n) RETURN n.name ORDER BY n.age LIMIT %s`,
	`MATCH (n:Person) WHERE n.age > 1 RETURN n.name LIMIT %s`,
	`MATCH (n:Person) WHERE n.idx > 1 RETURN n.name LIMIT %s`,
	`MATCH (n:Person {idx: 3}) RETURN n.name LIMIT %s`,
	`MATCH (n:Person {uid: 3}) RETURN n.name LIMIT %s`,
	`MATCH (a:Person)-[r:KNOWS]->(b) RETURN a.name, type(r), b.name LIMIT %s`,
	`MATCH (a:Person)-[:KNOWS]->(b) RETURN a, b ORDER BY a.age LIMIT %s`,
	`MATCH (a:Person)-[:KNOWS]->(b) RETURN a.name, count(b) AS c ORDER BY c LIMIT %s`,
	`MATCH (a:Person)-[:KNOWS]->(b)-[:KNOWS]->(c) RETURN a.name, c.name LIMIT %s`,
	`MATCH (a:Person)-[:KNOWS*1..2]->(b) RETURN a.name, b.name LIMIT %s`,
	`MATCH (a:Person {idx: 1}), (b:Person {idx: 2}) RETURN a.name, b.name LIMIT %s`,
	`MATCH (a:Person) MATCH (a)-[:KNOWS]->(b) RETURN b.name LIMIT %s`,
	`MATCH (a:Person) OPTIONAL MATCH (a)-[:KNOWS]->(b) RETURN a.name, b.name LIMIT %s`,
	`MATCH (a:Person)-[:KNOWS]->(b) WITH a, count(b) AS c RETURN a.name, c LIMIT %s`,
	`MATCH (a:Person)-[:KNOWS]->(b) WITH a, count(b) AS c WHERE c > 0 RETURN a.name, c ORDER BY c LIMIT %s`,
	`UNWIND [1, 2, 3] AS x RETURN x LIMIT %s`,
}

func limitGraph(t *testing.T, opts ...Options) *DB {
	t.Helper()
	db := testDB(t, opts...)
	for i := 0; i < 6; i++ {
		mustCypher(t, db, fmt.Sprintf(`CREATE (n:Person {name: "p%d", age: %d, idx: %d, uid: %d, city: "c%d"})`, i, i+10, i, i, i%2))
	}
	for i := 0; i < 6; i++ {
		mustCypher(t, db, fmt.Sprintf(`MATCH (a:Person {idx: %d}), (b:Person {idx: %d}) CREATE (a)-[:KNOWS]->(b)`, i, (i+1)%6))
	}
	if err := db.CreateIndex("idx"); err != nil {
		t.Fatal(err)
	}
	if err := db.CreateUniqueConstraint("Person", "uid"); err != nil {
		t.Fatal(err)
	}
	return db
}

func TestLimitZero_ReturnsNoRows(t *testing.T) {
	sharded := DefaultOptions()
	sharded.ShardCount = 3
	for name, opts := range map[string]Options{"single": DefaultOptions(), "sharded": sharded} {
		t.Run(name, func(t *testing.T) {
			db := limitGraph(t, opts)
			ctx := context.Background()
			for _, q := range limitQueries {
				ref := mustCypher(t, db, fmt.Sprintf(q, "2"))
				if len(ref.Rows) == 0 {
					t.Fatalf("%s: no rows with LIMIT 2, the case proves nothing", q)
				}
				zero, param := fmt.Sprintf(q, "0"), fmt.Sprintf(q, "$l")
				p := map[string]any{"l": 0}
				got := map[string]*CypherResult{"literal": mustCypher(t, db, zero)}
				for rn, run := range paramRunners {
					res, err := run(db, param, p)
					if err != nil {
						t.Fatalf("%s %s: %v", rn, param, err)
					}
					got[rn] = res
				}
				for sn, sq := range map[string]string{"stream": zero, "stream param": param} {
					it, err := db.CypherStreamWithParams(ctx, sq, p)
					if err != nil {
						t.Fatalf("%s %s: %v", sn, sq, err)
					}
					if got[sn], err = collectIterator(it); err != nil {
						t.Fatal(err)
					}
				}
				got["profile"] = mustCypher(t, db, "PROFILE "+zero)
				for how, res := range got {
					if len(res.Rows) != 0 {
						t.Errorf("%s: %s returned %d rows", how, q, len(res.Rows))
					}
					if !reflect.DeepEqual(res.Columns, ref.Columns) {
						t.Errorf("%s: %s columns %v, want %v", how, q, res.Columns, ref.Columns)
					}
				}
			}
		})
	}
}

// WITH ... LIMIT 0 passes no rows on; an aggregate over them still gives one.
func TestLimitZero_InWith(t *testing.T) {
	db := limitGraph(t)
	for q, want := range map[string]int{
		`MATCH (n:Person) WITH n LIMIT %s RETURN n.name`:                                         0,
		`MATCH (n:Person) WITH n LIMIT %s RETURN count(n) AS c`:                                  1,
		`MATCH (n:Person) WITH n ORDER BY n.age SKIP 1 LIMIT %s RETURN n.name`:                   0,
		`MATCH (n:Person) WITH n LIMIT %s WHERE n.age > 0 RETURN n.name`:                         0,
		`MATCH (n:Person) WITH count(*) AS c LIMIT %s RETURN c`:                                  0,
		`MATCH (n:Person) WITH DISTINCT n.city AS c LIMIT %s RETURN c`:                           0,
		`MATCH (n:Person) WITH n.city AS c, count(*) AS k LIMIT %s RETURN c, k LIMIT 5`:          0,
		`MATCH (a:Person)-[:KNOWS]->(b) WITH a, count(b) AS c LIMIT %s RETURN a.name, c LIMIT 5`: 0,
		`MATCH (n:Person) WITH n WITH n LIMIT %s RETURN n.name`:                                  0,
		`MATCH (n:Person) WITH collect(n.name) AS xs LIMIT %s UNWIND xs AS x RETURN x`:           0,
	} {
		if res := mustCypher(t, db, fmt.Sprintf(q, "0")); len(res.Rows) != want {
			t.Errorf("literal: %s returned %d rows, want %d", q, len(res.Rows), want)
		}
		for name, run := range paramRunners {
			for _, l := range []int{0, 3, 0} { // the cached statement must not keep a value
				res, err := run(db, fmt.Sprintf(q, "$l"), map[string]any{"l": l})
				if err != nil {
					t.Fatalf("%s %s: %v", name, q, err)
				}
				if l == 0 && len(res.Rows) != want {
					t.Errorf("%s: %s returned %d rows, want %d", name, q, len(res.Rows), want)
				}
				if l != 0 && len(res.Rows) == 0 {
					t.Errorf("%s: %s LIMIT 3 returned no rows", name, q)
				}
			}
		}
	}
	if c := countOf(t, db, `MATCH (n:Person) WITH n LIMIT 0 RETURN count(n) AS c`); c != 0 {
		t.Errorf("count over WITH LIMIT 0 = %d, want 0", c)
	}
}

// LIMIT 0 on one UNION branch only removes that branch's rows.
func TestLimitZero_UnionBranch(t *testing.T) {
	db := limitGraph(t)
	res := mustCypher(t, db, `MATCH (n:Person) RETURN n.name AS x LIMIT 0 UNION ALL MATCH (n:Person) RETURN n.city AS x`)
	if len(res.Rows) != 6 || !reflect.DeepEqual(res.Columns, []string{"x"}) || res.Rows[0]["x"] == nil {
		t.Fatalf("columns %v rows %v", res.Columns, res.Rows)
	}
	// LIMIT at the end belongs to the last part.
	res = mustCypher(t, db, `MATCH (n:Person) RETURN n.name AS x UNION ALL MATCH (n:Person) RETURN n.city AS x ORDER BY x SKIP 1 LIMIT 0`)
	if len(res.Rows) != 6 {
		t.Fatalf("rows %v", res.Rows)
	}
	if _, err := db.Cypher(context.Background(), `MATCH (n) RETURN n.name AS x UNION MATCH (n) RETURN n.name, n.age LIMIT 0`); err == nil {
		t.Error("UNION with different column counts accepted")
	}
}

func TestLimitZero_StillWrites(t *testing.T) {
	for _, l := range []string{"0", "$l"} {
		db := paramGraph(t)
		do := func(q string) {
			t.Helper()
			res, err := db.CypherWithParams(context.Background(), q+` LIMIT `+l, map[string]any{"l": 0})
			if err != nil {
				t.Fatal(err)
			}
			if len(res.Rows) != 0 || len(res.Columns) != 1 {
				t.Errorf("%s: columns %v rows %v", q, res.Columns, res.Rows)
			}
		}
		do(`MATCH (n:Person) SET n.age = 3 RETURN n.age`)
		if c := countOf(t, db, `MATCH (n:Person) WHERE n.age = 3 RETURN count(n) AS c`); c != 2 {
			t.Errorf("SET ... LIMIT %s changed %d nodes, want 2", l, c)
		}
		do(`MATCH (n:Person {name: "Bob"}) DETACH DELETE n RETURN 1`)
		if c := countOf(t, db, `MATCH (n:Person) RETURN count(n) AS c`); c != 1 {
			t.Errorf("DELETE ... LIMIT %s left %d nodes, want 1", l, c)
		}
	}
}

func TestLimitNegativeIsAnError(t *testing.T) {
	db := paramGraph(t)
	for _, q := range []string{
		`MATCH (n) RETURN n LIMIT -1`,
		`MATCH (n) WITH n LIMIT -1 RETURN n`,
		`MATCH (n) RETURN n SKIP -1`,
	} {
		if _, err := db.Cypher(context.Background(), q); err == nil {
			t.Errorf("%s succeeded", q)
		}
	}
	_, err := db.CypherWithParams(context.Background(), `MATCH (n) WITH n LIMIT $l RETURN n`, map[string]any{"l": -1})
	if err == nil || !strings.Contains(err.Error(), "LIMIT") {
		t.Errorf("WITH LIMIT $l = -1: err = %v", err)
	}
}
