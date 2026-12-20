package graphdb

import (
	"context"
	"fmt"
	"testing"
)

func TestCypherSetReturnScalarMutates(t *testing.T) {
	db := testDB(t)
	id, err := db.AddNodeWithLabels([]string{"Person"}, Props{"name": "Alice", "age": int64(25)})
	if err != nil {
		t.Fatal(err)
	}
	res := runCypher(t, db,
		`MATCH (p:Person {name: "Alice"}) SET p.city = "Istanbul", p.age = 31 RETURN p.city, p.age`)
	if len(res.Rows) != 1 || res.Rows[0]["p.city"] != "Istanbul" || res.Rows[0]["p.age"] != int64(31) {
		t.Fatalf("SET RETURN scalar rows = %v", res.Rows)
	}
	n, err := db.GetNode(id)
	if err != nil {
		t.Fatal(err)
	}
	if n.Props["city"] != "Istanbul" || n.Props["age"] != int64(31) {
		t.Fatalf("SET did not persist: %v", n.Props)
	}

	// Mutation also happens when RETURN is an aggregate.
	if _, err := db.AddNodeWithLabels([]string{"Person"}, Props{"name": "Bob", "age": int64(20)}); err != nil {
		t.Fatal(err)
	}
	res = runCypher(t, db,
		`MATCH (p:Person) SET p.active = true RETURN count(p)`)
	if len(res.Rows) != 1 || res.Rows[0]["count(p)"] != int64(2) {
		t.Fatalf("aggregate RETURN rows = %v", res.Rows)
	}
	for _, name := range []string{"Alice", "Bob"} {
		nodes, err := db.FindByProperty("name", name)
		if err != nil || len(nodes) != 1 {
			t.Fatalf("lookup %s: %v %v", name, nodes, err)
		}
		if nodes[0].Props["active"] != true {
			t.Fatalf("%s active = %v, want true", name, nodes[0].Props["active"])
		}
	}
}

func TestCypherDeleteReturnScalarDeletes(t *testing.T) {
	db := testDB(t)
	id, err := db.AddNodeWithLabels([]string{"Person"}, Props{"name": "Bob"})
	if err != nil {
		t.Fatal(err)
	}
	res := runCypher(t, db, `MATCH (p:Person {name: "Bob"}) DELETE p RETURN 1`)
	if len(res.Rows) != 1 {
		t.Fatalf("DELETE RETURN 1 rows = %d, want 1", len(res.Rows))
	}
	if _, err := db.GetNode(id); err == nil {
		t.Fatal("node still exists after DELETE ... RETURN 1")
	}
	if db.NodeCount() != 0 {
		t.Fatalf("node count = %d, want 0", db.NodeCount())
	}
}

func TestCypherInlineRelationshipPropsMatch(t *testing.T) {
	db := testDB(t)
	add := func(name string) NodeID {
		id, err := db.AddNodeWithLabels([]string{"T"}, Props{"name": name})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	a, b, c := add("A"), add("B"), add("C")
	if _, err := db.AddEdge(a, b, "R", Props{"w": int64(5)}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.AddEdge(b, c, "R", Props{"w": int64(5)}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.AddEdge(a, c, "R", Props{"w": int64(9)}); err != nil {
		t.Fatal(err)
	}

	res := runCypher(t, db,
		`MATCH (a:T {name: "A"})-[r:R {w: 5}]->(b:T) RETURN b.name, r.w`)
	if len(res.Rows) != 1 || res.Rows[0]["b.name"] != "B" || res.Rows[0]["r.w"] != int64(5) {
		t.Fatalf("single-hop rel props = %v, want B/5", res.Rows)
	}

	// Edge-type fast path (no inline filter on a).
	res = runCypher(t, db,
		`MATCH (a:T)-[r:R {w: 9}]->(b:T) RETURN a.name, b.name`)
	if len(res.Rows) != 1 || res.Rows[0]["a.name"] != "A" || res.Rows[0]["b.name"] != "C" {
		t.Fatalf("edge-type fast path rel props = %v, want A/C", res.Rows)
	}

	res = runCypher(t, db,
		`MATCH (a:T {name: "A"})-[:R*1..2 {w: 5}]->(b:T) RETURN DISTINCT b.name ORDER BY b.name`)
	if len(res.Rows) != 2 || res.Rows[0]["b.name"] != "B" || res.Rows[1]["b.name"] != "C" {
		t.Fatalf("var-length rel props = %v, want B,C", res.Rows)
	}

	res = runCypher(t, db,
		`MATCH (a:T {name: "A"}) OPTIONAL MATCH (a)-[r:R {w: 9}]->(b:T) RETURN b.name`)
	if len(res.Rows) != 1 || res.Rows[0]["b.name"] != "C" {
		t.Fatalf("optional rel props = %v, want C", res.Rows)
	}

	// shortestPath must apply relationship props too: without the filter the
	// direct edge has length 1, with {w: 5} only A->B->C (length 2) qualifies.
	res = runCypher(t, db,
		`MATCH (a:T {name: "A"}), (b:T {name: "C"}), p = shortestPath((a)-[:R*..2 {w: 5}]->(b)) RETURN length(p)`)
	if len(res.Rows) != 1 || res.Rows[0]["length(p)"] != int64(2) {
		t.Fatalf("shortestPath rel props = %v, want length 2", res.Rows)
	}
}

func TestCypherMergeUniqueConstraintAvoidsLabelScan(t *testing.T) {
	db := testDB(t)
	seedPeopleWithIndex(t, db, 200)
	if err := db.CreateUniqueConstraint("Person", "name"); err != nil {
		t.Fatal(err)
	}

	before := db.labelScans.Load()
	res := runCypher(t, db,
		`MERGE (p:Person {name: "NewMergePerson"}) ON CREATE SET p.age = 42 RETURN p.name`)
	if len(res.Rows) != 1 || res.Rows[0]["p.name"] != "NewMergePerson" {
		t.Fatalf("MERGE create rows = %v", res.Rows)
	}
	if scans := db.labelScans.Load() - before; scans != 0 {
		t.Fatalf("MERGE create performed %d label scan(s); unique lookup should be enough", scans)
	}

	before = db.labelScans.Load()
	res = runCypher(t, db,
		`MERGE (p:Person {name: "Person_1"}) ON MATCH SET p.age = 99 RETURN p.name`)
	if len(res.Rows) != 1 || res.Rows[0]["p.name"] != "Person_1" {
		t.Fatalf("MERGE match rows = %v", res.Rows)
	}
	if scans := db.labelScans.Load() - before; scans != 0 {
		t.Fatalf("MERGE existing lookup performed %d label scan(s)", scans)
	}
}

func TestCypherSkipLimitSemantics(t *testing.T) {
	db := testDB(t)
	ids := make([]NodeID, 6)
	for i := range ids {
		id, err := db.AddNodeWithLabels([]string{"Seq"}, Props{"name": fmt.Sprintf("N%d", i)})
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = id
	}
	if _, err := db.AddEdge(ids[0], ids[1], "R", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := db.AddEdge(ids[0], ids[2], "R", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := db.AddEdge(ids[0], ids[3], "R", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := db.AddEdge(ids[0], ids[4], "R", nil); err != nil {
		t.Fatal(err)
	}

	res := runCypher(t, db, `MATCH (n:Seq) RETURN n.name SKIP 2 LIMIT 3`)
	got := make([]string, len(res.Rows))
	for i, row := range res.Rows {
		got[i] = row["n.name"].(string)
	}
	if fmt.Sprint(got) != fmt.Sprint([]string{"N2", "N3", "N4"}) {
		t.Fatalf("simple SKIP/LIMIT got %v, want [N2 N3 N4]", got)
	}

	res = runCypher(t, db,
		`MATCH (a:Seq {name: "N0"})-[:R]->(b:Seq) RETURN b.name SKIP 1 LIMIT 2`)
	got = got[:0]
	for _, row := range res.Rows {
		got = append(got, row["b.name"].(string))
	}
	if len(got) != 2 {
		t.Fatalf("pattern SKIP/LIMIT rows = %v, want 2", got)
	}
}

func TestOrderedIndexOrderByIncludesMissingProperty(t *testing.T) {
	db := testDB(t)
	add := func(name string, props Props) {
		if _, err := db.AddNodeWithLabels([]string{"Person"}, props); err != nil {
			t.Fatal(err)
		}
	}
	add("High", Props{"name": "High", "age": int64(30)})
	add("Missing", Props{"name": "Missing"})
	add("Low", Props{"name": "Low", "age": int64(10)})
	if err := db.CreateIndex("age"); err != nil {
		t.Fatal(err)
	}

	res := runCypher(t, db, `MATCH (p:Person) RETURN p.name, p.age ORDER BY p.age ASC`)
	if len(res.Rows) != 3 {
		t.Fatalf("ORDER BY ASC rows = %d, want 3: %v", len(res.Rows), res.Rows)
	}
	if res.Rows[0]["p.name"] != "Missing" || res.Rows[1]["p.name"] != "Low" || res.Rows[2]["p.name"] != "High" {
		t.Fatalf("ORDER BY ASC order = %v", res.Rows)
	}
	res = runCypher(t, db, `MATCH (p:Person) RETURN p.name, p.age ORDER BY p.age DESC`)
	if len(res.Rows) != 3 || res.Rows[0]["p.name"] != "High" || res.Rows[2]["p.name"] != "Missing" {
		t.Fatalf("ORDER BY DESC order = %v", res.Rows)
	}

	// Range predicates still exclude nodes missing the property.
	res = runCypher(t, db, `MATCH (p:Person) WHERE p.age >= 10 RETURN p.name`)
	if len(res.Rows) != 2 {
		t.Fatalf("range query rows = %v, want Low/High", res.Rows)
	}
}

func TestCypherShortestPathBoundsAndMinHops(t *testing.T) {
	db := testDB(t)
	add := func(name string) NodeID {
		id, err := db.AddNodeWithLabels([]string{"SP"}, Props{"name": name})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	a, b, c, x, y := add("A"), add("B"), add("C"), add("X"), add("Y")
	edge := func(from, to NodeID) {
		if _, err := db.AddEdge(from, to, "R", nil); err != nil {
			t.Fatal(err)
		}
	}
	edge(a, b)
	edge(b, c)
	edge(a, c) // direct 1-hop shortcut
	edge(a, x)
	edge(x, y)
	edge(y, c) // 3-hop alternative

	// minHops=2 must not be poisoned by visiting C first at depth 1.
	res := runCypher(t, db,
		`MATCH (a:SP {name: "A"}), (c:SP {name: "C"}), p = shortestPath((a)-[:R*2..2]->(c)) RETURN length(p)`)
	if len(res.Rows) != 1 || res.Rows[0]["length(p)"] != int64(2) {
		t.Fatalf("shortestPath minHops=2 = %v, want length 2", res.Rows)
	}

	// maxHops=0 cannot match distinct endpoints.
	res = runCypher(t, db,
		`MATCH (a:SP {name: "A"}), (b:SP {name: "B"}), p = shortestPath((a)-[:R*0..0]->(b)) RETURN length(p)`)
	if len(res.Rows) != 0 {
		t.Fatalf("shortestPath *0..0 distinct = %v, want none", res.Rows)
	}

	// Unbounded syntax still works and is safety-capped.
	res = runCypher(t, db,
		`MATCH (a:SP {name: "A"}), (c:SP {name: "C"}), p = shortestPath((a)-[:R*]->(c)) RETURN length(p)`)
	if len(res.Rows) != 1 || res.Rows[0]["length(p)"] != int64(1) {
		t.Fatalf("shortestPath unbounded = %v, want length 1", res.Rows)
	}
}

func TestCypherStreamNewFeatures(t *testing.T) {
	db, _ := setupPipelineGraph(t)
	if err := db.CreateIndex("name"); err != nil {
		t.Fatal(err)
	}
	collect := func(query string) []map[string]any {
		t.Helper()
		it, err := db.CypherStream(context.Background(), query)
		if err != nil {
			t.Fatalf("CypherStream(%s): %v", query, err)
		}
		defer it.Close()
		var rows []map[string]any
		for it.Next() {
			rows = append(rows, it.Row())
		}
		if err := it.Err(); err != nil {
			t.Fatalf("stream err(%s): %v", query, err)
		}
		return rows
	}

	if rows := collect(`MATCH (p:Person {name: "Person_0"}) RETURN p.name`); len(rows) != 1 || rows[0]["p.name"] != "Person_0" {
		t.Fatalf("indexed stream rows = %v", rows)
	}
	if rows := collect(`MATCH (p:Person) RETURN count(p)`); len(rows) != 1 || rows[0]["count(p)"] != int64(25) {
		t.Fatalf("aggregate stream rows = %v", rows)
	}
	if rows := collect(`MATCH (p:Person) RETURN DISTINCT p.city`); len(rows) != 3 {
		t.Fatalf("distinct stream rows = %d, want 3", len(rows))
	}
	if rows := collect(`UNWIND [1,2,3] AS x RETURN x`); len(rows) != 3 {
		t.Fatalf("unwind stream rows = %d, want 3", len(rows))
	}
	if rows := collect(`MATCH (a:Person {name: "Person_0"})-[:FOLLOWS]->(b) RETURN b.name LIMIT 3`); len(rows) != 3 {
		t.Fatalf("single-hop stream rows = %d, want 3", len(rows))
	}
}

func TestCypherSoftKeywordIdentifiers(t *testing.T) {
	db := testDB(t)
	if _, err := db.AddNodeWithLabels([]string{"T"}, Props{
		"ends":     "yes",
		"starts":   "ok",
		"with":     "w",
		"contains": "c",
		"distinct": "d",
		"unwind":   "u",
	}); err != nil {
		t.Fatal(err)
	}
	res := runCypher(t, db,
		`MATCH (with:T {ends: "yes"}) WHERE with.starts CONTAINS "o" RETURN with.ends, with.with, with.contains, with.distinct, with.unwind`)
	if len(res.Rows) != 1 {
		t.Fatalf("soft keyword identifiers rows = %v", res.Rows)
	}
	if res.Rows[0]["with.ends"] != "yes" || res.Rows[0]["with.with"] != "w" {
		t.Fatalf("soft keyword row = %v", res.Rows[0])
	}
}

func TestCypherExplainWriteDoesNotMutate(t *testing.T) {
	db := testDB(t)
	before := db.NodeCount()
	res, err := db.Cypher(context.Background(),
		`EXPLAIN MATCH (a:T {n: 1}) CREATE (a)-[:R]->(b:T {n: 2}) RETURN a`)
	if err != nil {
		t.Fatalf("EXPLAIN write failed: %v", err)
	}
	if res.Plan == nil {
		t.Fatal("EXPLAIN write returned no plan")
	}
	if db.NodeCount() != before {
		t.Fatalf("EXPLAIN write mutated database: node count %d -> %d", before, db.NodeCount())
	}
}

func TestCypherParamsInNewPatternShapes(t *testing.T) {
	db := testDB(t)
	a, err := db.AddNodeWithLabels([]string{"T"}, Props{"name": "A"})
	if err != nil {
		t.Fatal(err)
	}
	b, err := db.AddNodeWithLabels([]string{"T"}, Props{"name": "B"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.AddEdge(a, b, "R", Props{"w": int64(5)}); err != nil {
		t.Fatal(err)
	}
	params := map[string]any{"a": "A", "b": "B", "w": int64(5)}

	res, err := db.CypherWithParams(context.Background(),
		`MATCH (a:T {name: $a}), (b:T {name: $b}) RETURN a.name, b.name`, params)
	if err != nil {
		t.Fatalf("params in comma parts: %v", err)
	}
	if len(res.Rows) != 1 || res.Rows[0]["a.name"] != "A" || res.Rows[0]["b.name"] != "B" {
		t.Fatalf("comma part params rows = %v", res.Rows)
	}

	res, err = db.CypherWithParams(context.Background(),
		`MATCH (a:T {name: $a}) MATCH (b:T {name: $b}) RETURN a.name, b.name`, params)
	if err != nil {
		t.Fatalf("params in extra MATCH: %v", err)
	}
	if len(res.Rows) != 1 || res.Rows[0]["a.name"] != "A" || res.Rows[0]["b.name"] != "B" {
		t.Fatalf("extra MATCH params rows = %v", res.Rows)
	}

	res, err = db.CypherWithParams(context.Background(),
		`MATCH (a:T {name: $a})-[r:R {w: $w}]->(b:T) RETURN b.name, r.w`, params)
	if err != nil {
		t.Fatalf("params in rel props: %v", err)
	}
	if len(res.Rows) != 1 || res.Rows[0]["b.name"] != "B" || res.Rows[0]["r.w"] != int64(5) {
		t.Fatalf("rel prop params rows = %v", res.Rows)
	}
}
