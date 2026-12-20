package graphdb

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"
)

func TestCypherStringPredicates(t *testing.T) {
	db, _ := setupPipelineGraph(t)

	// CONTAINS on the benchmark shape.
	res := runCypher(t, db,
		`MATCH (p:Person) WHERE p.name CONTAINS "Person_1" RETURN p.name LIMIT 5`)
	if len(res.Columns) != 1 || res.Columns[0] != "p.name" {
		t.Fatalf("columns = %v", res.Columns)
	}
	if len(res.Rows) != 5 {
		t.Fatalf("contains rows = %d, want 5: %v", len(res.Rows), res.Rows)
	}
	for _, row := range res.Rows {
		name, _ := row["p.name"].(string)
		if !strings.Contains(name, "Person_1") {
			t.Fatalf("contains returned non-matching name %q", name)
		}
	}

	// STARTS WITH.
	res = runCypher(t, db,
		`MATCH (p:Person) WHERE p.name STARTS WITH "Person_1" RETURN p.name`)
	if len(res.Rows) != 11 { // Person_1 and Person_10..19
		t.Fatalf("starts with rows = %d, want 11", len(res.Rows))
	}
	for _, row := range res.Rows {
		name, _ := row["p.name"].(string)
		if !strings.HasPrefix(name, "Person_1") {
			t.Fatalf("starts with returned %q", name)
		}
	}

	// ENDS WITH.
	res = runCypher(t, db,
		`MATCH (p:Person) WHERE p.name ENDS WITH "4" RETURN p.name`)
	names := make([]string, 0, len(res.Rows))
	for _, row := range res.Rows {
		names = append(names, row["p.name"].(string))
	}
	sort.Strings(names)
	want := []string{"Person_14", "Person_24", "Person_4"}
	if fmt.Sprint(names) != fmt.Sprint(want) {
		t.Fatalf("ends with names = %v, want %v", names, want)
	}

	// Case-sensitive matching.
	res = runCypher(t, db,
		`MATCH (p:Person) WHERE p.name STARTS WITH "person_" RETURN p.name`)
	if len(res.Rows) != 0 {
		t.Fatalf("case-insensitive startswith returned %v", res.Rows)
	}
	res = runCypher(t, db,
		`MATCH (p:Person) WHERE p.name CONTAINS "person" RETURN p.name`)
	if len(res.Rows) != 0 {
		t.Fatalf("case-insensitive contains returned %v", res.Rows)
	}

	// Combined with AND; missing property does not match.
	res = runCypher(t, db,
		`MATCH (p:Person) WHERE p.name STARTS WITH "Person_2" AND p.name ENDS WITH "4" RETURN p.name`)
	if len(res.Rows) != 1 || res.Rows[0]["p.name"] != "Person_24" {
		t.Fatalf("combined string predicates = %v, want Person_24", res.Rows)
	}
	res = runCypher(t, db,
		`MATCH (p:Person) WHERE p.city CONTAINS "stan" AND p.age > 20 RETURN count(p)`)
	if len(res.Rows) != 1 || res.Rows[0]["count(p)"] != int64(11) {
		// Istanbul persons with age > 20: even i = 2,4,...,22 => ages 22..42 = 11
		t.Fatalf("contains with missing props count = %v, want 11", res.Rows)
	}
}

func setupChainGraph(t *testing.T) *DB {
	t.Helper()
	db := testDB(t)
	add := func(name string) NodeID {
		id, err := db.AddNodeWithLabels([]string{"Chain"}, Props{"name": name})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	edge := func(from, to NodeID) {
		if _, err := db.AddEdge(from, to, "FOLLOWS", nil); err != nil {
			t.Fatal(err)
		}
	}
	// A -> B -> C -> D (3 hops) and A -> E -> D (2 hops, shortest).
	a, b, c, d, e := add("A"), add("B"), add("C"), add("D"), add("E")
	edge(a, b)
	edge(b, c)
	edge(c, d)
	edge(a, e)
	edge(e, d)

	// A2 -> B2 -> C2 -> D2 (3 hops, no shortcut).
	a2, b2, c2, d2 := add("A2"), add("B2"), add("C2"), add("D2")
	edge(a2, b2)
	edge(b2, c2)
	edge(c2, d2)
	return db
}

func TestCypherShortestPath(t *testing.T) {
	db := setupChainGraph(t)

	// Shortest of two alternatives.
	res, err := db.Cypher(context.Background(),
		`MATCH (a:Chain {name: "A"}), (b:Chain {name: "D"}), p = shortestPath((a)-[:FOLLOWS*..5]->(b)) RETURN length(p)`)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Columns) != 1 || res.Columns[0] != "length(p)" {
		t.Fatalf("columns = %v", res.Columns)
	}
	if len(res.Rows) != 1 || res.Rows[0]["length(p)"] != int64(2) {
		t.Fatalf("shortest path length = %v, want 2", res.Rows)
	}

	// Respect max hops: shortest is 3, max 2 => no path.
	res, err = db.Cypher(context.Background(),
		`MATCH (a:Chain {name: "A2"}), (b:Chain {name: "D2"}), p = shortestPath((a)-[:FOLLOWS*..2]->(b)) RETURN length(p)`)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 0 {
		t.Fatalf("max hops 2 should yield no path, got %v", res.Rows)
	}

	// Max hops 3 finds it.
	res, err = db.Cypher(context.Background(),
		`MATCH (a:Chain {name: "A2"}), (b:Chain {name: "D2"}), p = shortestPath((a)-[:FOLLOWS*..3]->(b)) RETURN length(p)`)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 1 || res.Rows[0]["length(p)"] != int64(3) {
		t.Fatalf("3-hop path = %v, want length 3", res.Rows)
	}

	// Incoming direction traverses edges backwards.
	res, err = db.Cypher(context.Background(),
		`MATCH (d:Chain {name: "D2"}), (a:Chain {name: "A2"}), p = shortestPath((d)<-[:FOLLOWS*..3]-(a)) RETURN length(p)`)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 1 || res.Rows[0]["length(p)"] != int64(3) {
		t.Fatalf("incoming shortest path = %v, want length 3", res.Rows)
	}

	// Wrong label yields no path.
	res, err = db.Cypher(context.Background(),
		`MATCH (a:Chain {name: "A"}), (b:Chain {name: "D"}), p = shortestPath((a)-[:OTHER*..5]->(b)) RETURN length(p)`)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 0 {
		t.Fatalf("wrong label should yield no path, got %v", res.Rows)
	}

	// RETURN path binding itself yields a path value with nodes/edges.
	res, err = db.Cypher(context.Background(),
		`MATCH (a:Chain {name: "A"}), (b:Chain {name: "E"}), p = shortestPath((a)-[:FOLLOWS*..5]->(b)) RETURN p`)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 1 {
		t.Fatalf("return path rows = %v", res.Rows)
	}
	path, ok := res.Rows[0]["p"].(*PathValue)
	if !ok {
		t.Fatalf("returned path type = %T", res.Rows[0]["p"])
	}
	if len(path.Nodes) != 2 || len(path.Edges) != 1 {
		t.Fatalf("path nodes/edges = %d/%d, want 2/1", len(path.Nodes), len(path.Edges))
	}
}

func TestCypherShortestPathIndexedAnchors(t *testing.T) {
	db, ids := setupPipelineGraph(t)
	if err := db.CreateUniqueConstraint("Person", "name"); err != nil {
		t.Fatal(err)
	}
	// Add a longer chain so shortest path spans multiple hops.
	// Person_24 -> Person_23 -> ... not needed; just assert anchor lookup uses index.
	_ = ids

	before := db.labelScans.Load()
	res, err := db.Cypher(context.Background(),
		`MATCH (a:Person {name: "Person_0"}), (b:Person {name: "Person_5"}), p = shortestPath((a)-[:FOLLOWS*..5]->(b)) RETURN length(p)`)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 1 || res.Rows[0]["length(p)"] != int64(1) {
		t.Fatalf("indexed shortest path = %v, want length 1", res.Rows)
	}
	if scans := db.labelScans.Load() - before; scans != 0 {
		t.Fatalf("shortestPath endpoint anchoring performed %d label scans; want 0", scans)
	}
}
