package graphdb

import (
	"context"
	"fmt"
	"sort"
	"testing"
)

// setupPipelineGraph creates 25 Person nodes (names Person_0..Person_24,
// ages 20..44, cities alternating Istanbul/Ankara, with Person_24 missing
// the city property) and FOLLOWS edges:
//
//	Person_0 -> Person_1..6   (degree 6)
//	Person_1 -> Person_2..6   (degree 5)
//	Person_2 -> Person_3      (degree 1)
func setupPipelineGraph(t *testing.T) (*DB, []NodeID) {
	t.Helper()
	db := testDB(t)
	ids := make([]NodeID, 25)
	for i := 0; i < 25; i++ {
		props := Props{
			"name": fmt.Sprintf("Person_%d", i),
			"age":  int64(20 + i),
		}
		if i != 24 {
			if i%2 == 0 {
				props["city"] = "Istanbul"
			} else {
				props["city"] = "Ankara"
			}
		}
		id, err := db.AddNodeWithLabels([]string{"Person"}, props)
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = id
	}
	addEdges := func(from int, tos ...int) {
		for _, to := range tos {
			if _, err := db.AddEdge(ids[from], ids[to], "FOLLOWS", nil); err != nil {
				t.Fatal(err)
			}
		}
	}
	addEdges(0, 1, 2, 3, 4, 5, 6)
	addEdges(1, 2, 3, 4, 5, 6)
	addEdges(2, 3)
	return db, ids
}

func runCypher(t *testing.T, db *DB, query string) *CypherResult {
	t.Helper()
	res, err := db.Cypher(context.Background(), query)
	if err != nil {
		t.Fatalf("query failed: %s: %v", query, err)
	}
	return res
}

func TestCypherCountNodes(t *testing.T) {
	db, _ := setupPipelineGraph(t)

	res := runCypher(t, db, `MATCH (p:Person) RETURN count(p)`)
	if len(res.Columns) != 1 || res.Columns[0] != "count(p)" {
		t.Fatalf("columns = %v, want [count(p)]", res.Columns)
	}
	if len(res.Rows) != 1 {
		t.Fatalf("rows = %d, want 1: %v", len(res.Rows), res.Rows)
	}
	if got := res.Rows[0]["count(p)"]; got != int64(25) {
		t.Fatalf("count(p) = %v (%T), want int64(25)", got, got)
	}

	res = runCypher(t, db, `MATCH (p:Person) RETURN count(*)`)
	if len(res.Rows) != 1 || res.Rows[0]["count(*)"] != int64(25) {
		t.Fatalf("count(*) = %v, want 25", res.Rows)
	}

	// Empty match: aggregate still emits one row.
	res = runCypher(t, db, `MATCH (p:Missing) RETURN count(p)`)
	if len(res.Rows) != 1 || res.Rows[0]["count(p)"] != int64(0) {
		t.Fatalf("empty count(p) = %v, want one row with 0", res.Rows)
	}

	// count(prop) ignores missing/null properties (Person_24 has no city).
	res = runCypher(t, db, `MATCH (p:Person) RETURN count(p.city)`)
	if len(res.Rows) != 1 || res.Rows[0]["count(p.city)"] != int64(24) {
		t.Fatalf("count(p.city) = %v, want 24", res.Rows)
	}

	// Aliased aggregate.
	res = runCypher(t, db, `MATCH (p:Person) RETURN count(p) AS total`)
	if len(res.Columns) != 1 || res.Columns[0] != "total" {
		t.Fatalf("alias column = %v, want [total]", res.Columns)
	}
	if got := res.Rows[0]["total"]; got != int64(25) {
		t.Fatalf("total = %v, want 25", got)
	}
}

func TestCypherGroupBy(t *testing.T) {
	db, _ := setupPipelineGraph(t)

	// Benchmark shape: group by city, order by aggregate desc, limit.
	res := runCypher(t, db,
		`MATCH (p:Person) RETURN p.city, count(*) ORDER BY count(*) DESC LIMIT 10`)
	if len(res.Columns) != 2 || res.Columns[0] != "p.city" || res.Columns[1] != "count(*)" {
		t.Fatalf("columns = %v", res.Columns)
	}
	if len(res.Rows) != 3 {
		t.Fatalf("group rows = %d, want 3 (Istanbul, Ankara, nil): %v", len(res.Rows), res.Rows)
	}
	counts := map[any]int64{}
	for _, row := range res.Rows {
		counts[row["p.city"]] = row["count(*)"].(int64)
	}
	if counts["Istanbul"] != 12 || counts["Ankara"] != 12 || counts[nil] != 1 {
		t.Fatalf("group counts = %v, want Istanbul=12 Ankara=12 nil=1", counts)
	}
	// Ordered descending: nil (1) must be last.
	if res.Rows[len(res.Rows)-1]["p.city"] != nil {
		t.Fatalf("expected nil group last, got %v", res.Rows)
	}

	// Aliases and ordering by alias.
	res = runCypher(t, db,
		`MATCH (p:Person) RETURN p.city AS city, count(*) AS cnt ORDER BY cnt DESC, city ASC LIMIT 2`)
	if len(res.Columns) != 2 || res.Columns[0] != "city" || res.Columns[1] != "cnt" {
		t.Fatalf("aliased columns = %v", res.Columns)
	}
	if len(res.Rows) != 2 {
		t.Fatalf("rows = %v", res.Rows)
	}
	// Ankara and Istanbul both have 12; tie-break city ASC puts Ankara first.
	if res.Rows[0]["city"] != "Ankara" || res.Rows[0]["cnt"] != int64(12) {
		t.Fatalf("first row = %v, want Ankara/12", res.Rows[0])
	}
	if res.Rows[1]["city"] != "Istanbul" || res.Rows[1]["cnt"] != int64(12) {
		t.Fatalf("second row = %v, want Istanbul/12", res.Rows[1])
	}

	// ORDER BY aggregate expression that is NOT in RETURN.
	res = runCypher(t, db,
		`MATCH (p:Person) RETURN p.city ORDER BY count(*) ASC LIMIT 1`)
	if len(res.Rows) != 1 || res.Rows[0]["p.city"] != nil {
		t.Fatalf("ORDER BY count(*) ASC = %v, want nil group", res.Rows)
	}
}

func TestCypherDistinct(t *testing.T) {
	db, _ := setupPipelineGraph(t)

	res := runCypher(t, db, `MATCH (p:Person) RETURN DISTINCT p.city`)
	if len(res.Columns) != 1 || res.Columns[0] != "p.city" {
		t.Fatalf("columns = %v", res.Columns)
	}
	if len(res.Rows) != 3 {
		t.Fatalf("distinct cities = %d, want 3: %v", len(res.Rows), res.Rows)
	}
	seen := map[any]bool{}
	for _, row := range res.Rows {
		seen[row["p.city"]] = true
	}
	if !seen["Istanbul"] || !seen["Ankara"] || !seen[nil] || len(seen) != 3 {
		t.Fatalf("distinct values = %v", seen)
	}

	// Multi-column distinct.
	res = runCypher(t, db, `UNWIND [1, 1, 2, 2, 3] AS x RETURN DISTINCT x`)
	if len(res.Rows) != 3 {
		t.Fatalf("distinct rows = %v, want 3", res.Rows)
	}

	// DISTINCT with LIMIT applies limit after dedup.
	res = runCypher(t, db, `MATCH (p:Person) RETURN DISTINCT p.city LIMIT 2`)
	if len(res.Rows) != 2 {
		t.Fatalf("distinct limit rows = %v, want 2", res.Rows)
	}
}

func TestCypherWithAggregation(t *testing.T) {
	db, _ := setupPipelineGraph(t)

	// Benchmark shape: WITH aggregation + alias + WHERE.
	res := runCypher(t, db,
		`MATCH (p:Person)-[:FOLLOWS]->(f) WITH p, count(f) AS deg WHERE deg >= 5 RETURN p.name LIMIT 10`)
	if len(res.Columns) != 1 || res.Columns[0] != "p.name" {
		t.Fatalf("columns = %v", res.Columns)
	}
	if len(res.Rows) != 2 {
		t.Fatalf("rows = %d, want 2: %v", len(res.Rows), res.Rows)
	}
	names := []string{}
	for _, row := range res.Rows {
		names = append(names, row["p.name"].(string))
	}
	sort.Strings(names)
	if names[0] != "Person_0" || names[1] != "Person_1" {
		t.Fatalf("names = %v, want Person_0, Person_1", names)
	}

	// WHERE after WITH filters aliases.
	res = runCypher(t, db,
		`MATCH (p:Person)-[:FOLLOWS]->(f) WITH p, count(f) AS deg WHERE deg >= 6 RETURN p.name`)
	if len(res.Rows) != 1 || res.Rows[0]["p.name"] != "Person_0" {
		t.Fatalf("deg >= 6 rows = %v", res.Rows)
	}

	// WITH DISTINCT.
	res = runCypher(t, db,
		`MATCH (p:Person) WITH DISTINCT p.city AS city RETURN city`)
	if len(res.Rows) != 3 {
		t.Fatalf("WITH DISTINCT rows = %d, want 3: %v", len(res.Rows), res.Rows)
	}

	// WITH ORDER BY + LIMIT.
	res = runCypher(t, db,
		`MATCH (p:Person) WITH p ORDER BY p.name DESC LIMIT 2 RETURN p.name`)
	if len(res.Rows) != 2 || res.Rows[0]["p.name"] != "Person_9" || res.Rows[1]["p.name"] != "Person_8" {
		t.Fatalf("WITH ORDER/LIMIT rows = %v", res.Rows)
	}

	// Alias shadows outer variable name.
	res = runCypher(t, db,
		`MATCH (p:Person) WITH p.name AS p RETURN p ORDER BY p LIMIT 3`)
	if len(res.Rows) != 3 {
		t.Fatalf("alias shadow rows = %v", res.Rows)
	}
	if got, ok := res.Rows[0]["p"].(string); !ok || got != "Person_0" {
		t.Fatalf("alias shadow value = %#v, want string Person_0", res.Rows[0]["p"])
	}
}

func TestCypherUnwind(t *testing.T) {
	db, _ := setupPipelineGraph(t)

	res := runCypher(t, db, `UNWIND [1,2,3] AS x RETURN x`)
	if len(res.Columns) != 1 || res.Columns[0] != "x" {
		t.Fatalf("columns = %v", res.Columns)
	}
	if len(res.Rows) != 3 {
		t.Fatalf("rows = %v, want 3", res.Rows)
	}
	for i, want := range []int64{1, 2, 3} {
		if got := res.Rows[i]["x"]; got != want {
			t.Fatalf("row %d = %v, want %v", i, got, want)
		}
	}

	// Ordering and limit over unwind.
	res = runCypher(t, db, `UNWIND [1,2,3] AS x RETURN x ORDER BY x DESC LIMIT 2`)
	if len(res.Rows) != 2 || res.Rows[0]["x"] != int64(3) || res.Rows[1]["x"] != int64(2) {
		t.Fatalf("unwind order/limit = %v", res.Rows)
	}

	// Aggregate over unwind.
	res = runCypher(t, db, `UNWIND [1,2,3] AS x RETURN count(x)`)
	if len(res.Rows) != 1 || res.Rows[0]["count(x)"] != int64(3) {
		t.Fatalf("unwind count = %v", res.Rows)
	}

	// DISTINCT over unwind.
	res = runCypher(t, db, `UNWIND [1,2,2,3] AS x RETURN DISTINCT x`)
	if len(res.Rows) != 3 {
		t.Fatalf("unwind distinct = %v", res.Rows)
	}

	// Empty list yields no rows for non-aggregate projection.
	res = runCypher(t, db, `UNWIND [] AS x RETURN x`)
	if len(res.Rows) != 0 {
		t.Fatalf("empty unwind rows = %v", res.Rows)
	}

	// Collected values fed into UNWIND through WITH.
	res = runCypher(t, db,
		`MATCH (p:Person {name: "Person_0"})-[:FOLLOWS]->(f) WITH collect(f.name) AS names UNWIND names AS n RETURN count(n)`)
	if len(res.Rows) != 1 {
		t.Fatalf("collect+unwind+count rows = %v", res.Rows)
	}
	if got := res.Rows[0]["count(n)"]; got != int64(6) {
		t.Fatalf("collect+unwind+count = %v, want 6", got)
	}
}

func TestCypherCollect(t *testing.T) {
	db, _ := setupPipelineGraph(t)

	res := runCypher(t, db,
		`MATCH (p:Person {name: "Person_0"})-[:FOLLOWS]->(f) RETURN collect(f.name)`)
	if len(res.Rows) != 1 {
		t.Fatalf("rows = %v, want 1", res.Rows)
	}
	val, ok := res.Rows[0]["collect(f.name)"].([]any)
	if !ok {
		t.Fatalf("collect value type = %T (%v), want []any", res.Rows[0]["collect(f.name)"], res.Rows[0]["collect(f.name)"])
	}
	if len(val) != 6 {
		t.Fatalf("collect len = %d, want 6: %v", len(val), val)
	}
	sort.Slice(val, func(i, j int) bool { return compareValues(val[i], val[j]) < 0 })
	for i := 0; i < 6; i++ {
		want := fmt.Sprintf("Person_%d", i+1)
		if val[i] != want {
			t.Fatalf("collect[%d] = %v, want %s", i, val[i], want)
		}
	}

	// Empty collect yields one row with an empty list.
	res = runCypher(t, db,
		`MATCH (p:Person {name: "Nobody"})-[:FOLLOWS]->(f) RETURN collect(f.name)`)
	if len(res.Rows) != 1 {
		t.Fatalf("empty collect rows = %v, want 1", res.Rows)
	}
	empty, ok := res.Rows[0]["collect(f.name)"].([]any)
	if !ok || len(empty) != 0 {
		t.Fatalf("empty collect = %#v (%T), want empty []any", res.Rows[0]["collect(f.name)"], res.Rows[0]["collect(f.name)"])
	}
}

func TestCypherAggregateFunctions(t *testing.T) {
	db, _ := setupPipelineGraph(t)

	res := runCypher(t, db,
		`MATCH (p:Person) RETURN sum(p.age), min(p.age), max(p.age), avg(p.age), collect(p.age)`)
	if len(res.Rows) != 1 {
		t.Fatalf("rows = %v, want 1", res.Rows)
	}
	row := res.Rows[0]
	if got := row["sum(p.age)"]; got != int64(800) {
		t.Fatalf("sum = %v (%T), want int64(800)", got, got)
	}
	if got := row["min(p.age)"]; got != int64(20) {
		t.Fatalf("min = %v (%T), want int64(20)", got, got)
	}
	if got := row["max(p.age)"]; got != int64(44) {
		t.Fatalf("max = %v (%T), want int64(44)", got, got)
	}
	if got := row["avg(p.age)"]; got != float64(32) {
		t.Fatalf("avg = %v (%T), want float64(32)", got, got)
	}
	if got, ok := row["collect(p.age)"].([]any); !ok || len(got) != 25 {
		t.Fatalf("collect ages = %#v", row["collect(p.age)"])
	}

	// sum/avg over floats.
	res = runCypher(t, db, `UNWIND [1.5, 2.5] AS x RETURN sum(x), avg(x)`)
	row = res.Rows[0]
	if got := row["sum(x)"]; got != float64(4) {
		t.Fatalf("float sum = %v (%T), want 4.0", got, got)
	}
	if got := row["avg(x)"]; got != float64(2) {
		t.Fatalf("float avg = %v (%T), want 2.0", got, got)
	}

	// Empty aggregates.
	res = runCypher(t, db, `MATCH (p:Missing) RETURN sum(p.age), avg(p.age), min(p.age), max(p.age)`)
	row = res.Rows[0]
	if row["sum(p.age)"] != int64(0) {
		t.Fatalf("empty sum = %v, want 0", row["sum(p.age)"])
	}
	if row["avg(p.age)"] != nil || row["min(p.age)"] != nil || row["max(p.age)"] != nil {
		t.Fatalf("empty avg/min/max should be nil: %v", row)
	}

	// Grouped aggregates over a traversal.
	res = runCypher(t, db,
		`MATCH (p:Person)-[:FOLLOWS]->(f) RETURN p.name, count(f) ORDER BY count(f) DESC, p.name ASC LIMIT 2`)
	if len(res.Rows) != 2 {
		t.Fatalf("traversal group rows = %v", res.Rows)
	}
	if res.Rows[0]["p.name"] != "Person_0" || res.Rows[0]["count(f)"] != int64(6) {
		t.Fatalf("top degree row = %v, want Person_0/6", res.Rows[0])
	}
	if res.Rows[1]["p.name"] != "Person_1" || res.Rows[1]["count(f)"] != int64(5) {
		t.Fatalf("second degree row = %v, want Person_1/5", res.Rows[1])
	}
}

func TestCypherPipelineAliasOrderBy(t *testing.T) {
	db, _ := setupPipelineGraph(t)

	res := runCypher(t, db,
		`MATCH (p:Person) RETURN p.name AS name ORDER BY name DESC LIMIT 1`)
	if len(res.Rows) != 1 || res.Rows[0]["name"] != "Person_9" {
		t.Fatalf("alias order by = %v, want Person_9", res.Rows)
	}
}
