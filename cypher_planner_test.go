package graphdb

import (
	"context"
	"fmt"
	"testing"
)

// seedPeopleWithIndex creates n Person nodes plus one Movie that shares the
// name "Person_0" — a query for that name with the :Person label must never
// return the Movie, and must not fall back to a full label scan.
func seedPeopleWithIndex(t *testing.T, db *DB, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		if _, err := db.AddNodeWithLabels([]string{"Person"}, Props{"name": fmt.Sprintf("Person_%d", i), "age": int64(20 + i%40)}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.AddNodeWithLabels([]string{"Movie"}, Props{"name": "Person_0", "title": "Impostor"}); err != nil {
		t.Fatal(err)
	}
	if err := db.CreateIndex("name"); err != nil {
		t.Fatal(err)
	}
}

func TestCypher_LabeledInlineIndexLookupAvoidsLabelScan(t *testing.T) {
	db := testDB(t)
	seedPeopleWithIndex(t, db, 500)

	before := db.labelScans.Load()
	result, err := db.Cypher(context.Background(), `MATCH (p:Person {name: "Person_0"}) RETURN p.name`)
	if err != nil {
		t.Fatal(err)
	}
	if got := len(result.Rows); got != 1 {
		t.Fatalf("expected 1 row, got %d: %v", got, result.Rows)
	}
	if got := result.Rows[0]["p.name"]; got != "Person_0" {
		t.Fatalf("unexpected row: %v", result.Rows[0])
	}
	if scans := db.labelScans.Load() - before; scans != 0 {
		t.Fatalf("labeled inline lookup performed %d label scan(s); expected index lookup", scans)
	}
}

func TestCypher_LabeledWhereIndexLookupAvoidsLabelScan(t *testing.T) {
	db := testDB(t)
	seedPeopleWithIndex(t, db, 500)

	before := db.labelScans.Load()
	result, err := db.Cypher(context.Background(), `MATCH (p:Person) WHERE p.name = "Person_1" RETURN p.name`)
	if err != nil {
		t.Fatal(err)
	}
	if got := len(result.Rows); got != 1 {
		t.Fatalf("expected 1 row, got %d: %v", got, result.Rows)
	}
	if scans := db.labelScans.Load() - before; scans != 0 {
		t.Fatalf("labeled WHERE lookup performed %d label scan(s); expected index lookup", scans)
	}
}

func TestCypher_LabeledUniqueConstraintLookupAvoidsLabelScan(t *testing.T) {
	db := testDB(t)
	seedPeopleWithIndex(t, db, 200)
	if err := db.CreateUniqueConstraint("Person", "name"); err != nil {
		t.Fatal(err)
	}

	before := db.labelScans.Load()
	result, err := db.Cypher(context.Background(), `MATCH (p:Person {name: "Person_7"}) RETURN p.name`)
	if err != nil {
		t.Fatal(err)
	}
	if got := len(result.Rows); got != 1 {
		t.Fatalf("expected 1 row, got %d: %v", got, result.Rows)
	}
	if scans := db.labelScans.Load() - before; scans != 0 {
		t.Fatalf("unique lookup performed %d label scan(s); expected unique index lookup", scans)
	}
}

func TestFindCandidates_IndexBeforeLabel(t *testing.T) {
	db := testDB(t)
	seedPeopleWithIndex(t, db, 300)

	before := db.labelScans.Load()
	nodes, err := db.findCandidatesMode(NodePattern{Labels: []string{"Person"}, Props: map[string]any{"name": "Person_42"}}, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(nodes) != 1 || nodes[0].Props["name"] != "Person_42" {
		t.Fatalf("unexpected candidates: %+v", nodes)
	}
	if scans := db.labelScans.Load() - before; scans != 0 {
		t.Fatalf("findCandidates performed %d label scan(s); expected index lookup", scans)
	}
}

func TestCypher_LabeledTraversalAnchoredByIndex(t *testing.T) {
	db := testDB(t)
	seedPeopleWithIndex(t, db, 200)

	// Add a FOLLOWS edge from Person_3 to Person_4.
	from, err := db.FindByProperty("name", "Person_3")
	if err != nil || len(from) != 1 {
		t.Fatalf("lookup failed: %v %v", from, err)
	}
	to, err := db.FindByProperty("name", "Person_4")
	if err != nil || len(to) != 1 {
		t.Fatalf("lookup failed: %v %v", to, err)
	}
	if _, err := db.AddEdge(from[0].ID, to[0].ID, "FOLLOWS", nil); err != nil {
		t.Fatal(err)
	}

	before := db.labelScans.Load()
	result, err := db.Cypher(context.Background(), `MATCH (p:Person {name: "Person_3"})-[:FOLLOWS]->(f) RETURN f.name`)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Rows) != 1 {
		t.Fatalf("expected 1 row, got %d: %v", len(result.Rows), result.Rows)
	}
	if scans := db.labelScans.Load() - before; scans != 0 {
		t.Fatalf("anchored traversal performed %d label scan(s); expected index lookup", scans)
	}
}
