package graphdb

import (
	"context"
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"
)

// A naive three-valued logic: 1 true, 0 false, -1 null.
type nullCond struct {
	text string
	eval func(p Props) int
}

func randomNullCond(r *rand.Rand, depth int) nullCond {
	if depth > 0 && r.IntN(3) > 0 {
		a, b := randomNullCond(r, depth-1), randomNullCond(r, depth-1)
		switch r.IntN(3) {
		case 0:
			return nullCond{"(" + a.text + " AND " + b.text + ")", func(p Props) int {
				x, y := a.eval(p), b.eval(p)
				if x == 0 || y == 0 {
					return 0
				}
				return min(x, y)
			}}
		case 1:
			return nullCond{"(" + a.text + " OR " + b.text + ")", func(p Props) int {
				x, y := a.eval(p), b.eval(p)
				if x == 1 || y == 1 {
					return 1
				}
				return min(x, y)
			}}
		}
		return nullCond{"(NOT " + a.text + ")", func(p Props) int {
			if x := a.eval(p); x >= 0 {
				return 1 - x
			}
			return -1
		}}
	}
	truth := func(b bool) int {
		if b {
			return 1
		}
		return 0
	}
	prop := []string{"x", "y"}[r.IntN(2)]
	switch r.IntN(6) {
	case 0:
		return nullCond{"m." + prop + " IS NULL", func(p Props) int { return truth(p[prop] == nil) }}
	case 1:
		return nullCond{"m." + prop + " is not null", func(p Props) int { return truth(p[prop] != nil) }}
	case 2:
		return nullCond{"m.s STARTS WITH \"a\"", func(p Props) int {
			if s, ok := p["s"].(string); ok {
				return truth(strings.HasPrefix(s, "a"))
			}
			return -1
		}}
	case 3:
		// x and y can also be a string: not comparable with a number.
		return nullCond{"m." + prop + " = null", func(Props) int { return -1 }}
	}
	op, n := []string{"=", "<>", "<", "<=", ">", ">="}[r.IntN(6)], r.IntN(4)
	cond := func(p Props) int {
		if p[prop] == nil {
			return -1
		}
		v, ok := p[prop].(int)
		if !ok { // a string
			return map[string]int{"=": 0, "<>": 1}[op] - truth(op[0] != '=' && op != "<>")
		}
		return truth(map[string]bool{"=": v == n, "<>": v != n, "<": v < n, "<=": v <= n, ">": v > n, ">=": v >= n}[op])
	}
	return nullCond{fmt.Sprintf("m.%s %s %d", prop, op, n), cond}
}

// Every way to execute a WHERE must agree with the naive logic, for missing
// values too.
func TestNullLogicMatchesNaive(t *testing.T) {
	for name, shards := range map[string]int{"standalone": 1, "sharded": 3} {
		t.Run(name, func(t *testing.T) {
			opts := DefaultOptions()
			opts.ShardCount = shards
			db := testDB(t, opts)
			ctx := context.Background()
			hub, err := db.AddNodeWithLabels([]string{"Hub"}, Props{"name": "h"})
			if err != nil {
				t.Fatal(err)
			}
			r := rand.New(rand.NewPCG(3, 4))
			all := map[int]Props{}
			for i := range 120 {
				p := Props{"i": i}
				for _, k := range []string{"x", "y"} {
					switch r.IntN(6) {
					case 0, 1: // missing
					case 2:
						p[k] = "text"
					default:
						p[k] = r.IntN(4)
					}
				}
				if r.IntN(2) == 0 {
					p["s"] = []string{"ab", "ba"}[r.IntN(2)]
				}
				all[i] = p
				id, err := db.AddNodeWithLabels([]string{"M"}, p)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := db.AddEdge(hub, id, "HAS", nil); err != nil {
					t.Fatal(err)
				}
			}
			run := func(q string) []int {
				t.Helper()
				res, err := db.Cypher(ctx, q)
				if err != nil {
					t.Fatalf("%s: %v", q, err)
				}
				out := []int{}
				for _, row := range res.Rows {
					n, _ := toFloat64(row["i"])
					out = append(out, int(n))
				}
				slices.Sort(out)
				return out
			}
			for _, index := range []string{"", "x", "y"} {
				if index != "" {
					if err := db.CreateIndex(index); err != nil {
						t.Fatal(err)
					}
				}
				for range 150 {
					c := randomNullCond(r, 3)
					want := []int{}
					for i, p := range all {
						if c.eval(p) == 1 {
							want = append(want, i)
						}
					}
					slices.Sort(want)
					w := " WHERE " + c.text
					for _, q := range []string{
						`MATCH (m:M)` + w + ` RETURN m.i AS i`,
						`MATCH (m:M)` + w + ` RETURN m.i AS i ORDER BY m.x`,
						`MATCH (m:M)` + w + ` RETURN m.i AS i ORDER BY i LIMIT 1000`,
						`MATCH (m:M)` + w + ` RETURN m.i AS i, count(*) AS c`,
						`MATCH (m:M)` + w + ` RETURN m.i AS i, search.text(m.s, "ab") AS t ORDER BY t DESC LIMIT 1000`,
						`MATCH (m:M) WITH m` + w + ` RETURN m.i AS i`,
						`MATCH (h:Hub {name: "h"})-[:HAS]->(m:M)` + w + ` RETURN m.i AS i`,
						`MATCH (h:Hub)-[r:HAS]->(m:M)` + w + ` RETURN m.i AS i`,
						`MATCH (h:Hub {name: "h"})-[:HAS]->(m:M)` + w + ` RETURN m.i AS i, search.text(m.s, "ab") AS t ORDER BY t DESC LIMIT 1000`,
						`MATCH (m:M)<-[:HAS]-(h:Hub)-[:HAS]->(z:M {i: 0})` + w + ` RETURN m.i AS i`,
					} {
						got := run(q)
						// A relationship is used once in a pattern.
						if exp := want; !reflect.DeepEqual(got, exp) {
							if strings.Contains(q, "(z:M") {
								exp = slices.DeleteFunc(slices.Clone(want), func(i int) bool { return i == 0 })
								got = slices.DeleteFunc(got, func(i int) bool { return i == 0 })
							}
							if !reflect.DeepEqual(got, exp) {
								t.Fatalf("index %q, %s:\n got %v\nwant %v", index, q, got, exp)
							}
						}
					}
					res, err := db.Cypher(ctx, `MATCH (m:M)`+w+` RETURN count(*) AS c`)
					if err != nil {
						t.Fatal(err)
					}
					if n, _ := toFloat64(res.Rows[0]["c"]); int(n) != len(want) {
						t.Fatalf("count(*)%s = %v, want %d", w, n, len(want))
					}
					it, err := db.CypherStream(ctx, `MATCH (m:M)`+w+` RETURN m.i AS i`)
					if err != nil {
						t.Fatal(err)
					}
					streamed := 0
					for it.Next() {
						streamed++
					}
					if err := it.Err(); err != nil || streamed != len(want) {
						t.Fatalf("stream%s: %d rows, %v, want %d", w, streamed, err, len(want))
					}
					it.Close()
				}
			}
		})
	}
}

func TestNullInOtherPlaces(t *testing.T) {
	db := testDB(t)
	ctx := context.Background()
	run := func(q string, params map[string]any) []map[string]any {
		t.Helper()
		res, err := db.CypherWithParams(ctx, q, params)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		return res.Rows
	}
	run(`CREATE (a:P {name: "a", age: 3}) RETURN a`, nil)
	run(`CREATE (b:P {name: "b"}) RETURN b`, nil)
	run(`MATCH (a:P {name: "a"}), (b:P {name: "b"}) CREATE (a)-[:R]->(b)`, nil)

	for q, want := range map[string]string{
		`MATCH (n:P) RETURN n.name AS n, n.age < 5 AS v ORDER BY n`:                                     "true <nil>",
		`MATCH (n:P) RETURN n.name AS n, n.age IS NULL AS v ORDER BY n`:                                 "false true",
		`MATCH (n:P) RETURN n.name AS n, CASE WHEN n.age < 5 THEN 1 ELSE 2 END AS v ORDER BY n`:         "1 2",
		`MATCH (n:P) RETURN n.name AS n, CASE n.age WHEN null THEN 1 ELSE 2 END AS v ORDER BY n`:        "2 2",
		`MATCH (n:P) RETURN n.name AS n, max(n.age) IS NULL AS v ORDER BY n`:                            "false true",
		`MATCH (n:P) RETURN n.name AS n, count(n.age) < 1 OR max(n.age) > 7 AS v ORDER BY n`:            "false true",
		`MATCH (n:P) OPTIONAL MATCH (n)-[:R]->(m:P) RETURN n.name AS n, m IS NULL AS v ORDER BY n`:      "false true",
		`MATCH (n:P) OPTIONAL MATCH (n)-[r:R]->(m:P) RETURN n.name AS n, r IS NOT NULL AS v ORDER BY n`: "true false",
		`MATCH (n:P) OPTIONAL MATCH (n)-[:R]->(m:P) RETURN n.name AS n, m.name = "b" AS v ORDER BY n`:   "true <nil>",
		`MATCH (n:P) RETURN n.name AS n, n.name > 5 AS v ORDER BY n`:                                    "<nil> <nil>",
	} {
		var got []string
		for _, row := range run(q, nil) {
			got = append(got, fmt.Sprint(row["v"]))
		}
		if s := strings.Join(got, " "); s != want {
			t.Errorf("%s: %s, want %s", q, s, want)
		}
	}

	if v := run(`MATCH (n:P) RETURN n.name AS n, count(*) > 0 AND max(n.age) > 1 AS v ORDER BY n`, nil)[1]["v"]; v != nil {
		t.Errorf("true AND null in an aggregate = %v, want null", v)
	}

	// Null in a pattern matches nothing, with and without an index, not even a
	// null that Go code stored.
	if _, err := db.AddNodeWithLabels([]string{"P"}, Props{"name": "stored", "age": nil}); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		for _, q := range []string{`MATCH (n:P {age: $v}) RETURN n`, `MATCH (n:P) WHERE n.age = $v RETURN n`, `MATCH (n:P) WHERE n.age <> $v RETURN n`} {
			if rows := run(q, map[string]any{"v": nil}); len(rows) != 0 {
				t.Errorf("%s with null: %d rows", q, len(rows))
			}
		}
		if err := db.CreateIndex("age"); err != nil {
			t.Fatal(err)
		}
	}

	run(`MATCH (n:P {name: "stored"}) DELETE n`, nil)

	for _, q := range []string{
		`MERGE (n:P {name: "c", age: $v}) RETURN n`,
		`MATCH (a:P {name: "a"}), (b:P {name: "b"}) MERGE (a)-[r:S {w: $v}]->(b) RETURN r`,
	} {
		if _, err := db.CypherWithParams(ctx, q, map[string]any{"v": nil}); err == nil || !strings.Contains(err.Error(), "null") {
			t.Errorf("%s with null: %v, want an error", q, err)
		}
	}
	if _, err := db.Cypher(ctx, `MATCH (n:P) WHERE n.age IS 3 RETURN n`); err == nil {
		t.Error("IS 3 was accepted")
	}
	if rows := run(`MATCH (is:P) WHERE is.age IS NOT NULL RETURN is.name AS is`, nil); len(rows) != 1 || rows[0]["is"] != "a" {
		t.Errorf("a variable called is: %v", rows)
	}
	run(`MATCH (n:P) WHERE n.age < 5 DETACH DELETE n`, nil)
	if rows := run(`MATCH (n:P) RETURN n.name AS n`, nil); len(rows) != 1 || rows[0]["n"] != "b" {
		t.Errorf("DELETE WHERE age < 5 left %v, want only b", rows)
	}
}

func TestNestedExpressions(t *testing.T) {
	db := testDB(t)
	ctx := context.Background()
	for q, want := range map[string]string{
		`UNWIND [1] AS x RETURN (x = 1 OR x = 2) AND x = 3 AS v`:                                        "false",
		`UNWIND [1] AS x RETURN x = 1 OR (x = 2 AND x = 3) AS v`:                                        "true",
		`UNWIND [1] AS x RETURN NOT (x = 1 AND x = 2) AS v`:                                             "true",
		`UNWIND [1] AS x RETURN ((x)) = (1) AS v`:                                                       "true",
		`UNWIND [1] AS x RETURN (x = 1) = (x = 2) AS v`:                                                 "false",
		`UNWIND [1] AS x RETURN ` + strings.Repeat("(", 400) + `x` + strings.Repeat(")", 400) + ` AS v`: "1",
	} {
		res, err := db.Cypher(ctx, q)
		if err != nil {
			t.Fatalf("%.80s: %v", q, err)
		}
		if got := fmt.Sprint(res.Rows[0]["v"]); got != want {
			t.Errorf("%.80s: %s, want %s", q, got, want)
		}
	}
	for _, open := range []string{"(", "[", "CASE WHEN "} {
		if _, err := db.Cypher(ctx, `UNWIND [1] AS x RETURN `+strings.Repeat(open, 300_000)); err == nil || !strings.Contains(err.Error(), "nested") {
			t.Errorf("300,000 times %q: %v, want an error", open, err)
		}
	}
	for _, q := range []string{`MATCH (n) WHERE (n.x = 1 RETURN n`, `MATCH (n) WHERE () RETURN n`, `MATCH (n) WHERE n.x = 1) RETURN n`} {
		if _, err := db.Cypher(ctx, q); err == nil {
			t.Errorf("%s was accepted", q)
		}
	}
}
