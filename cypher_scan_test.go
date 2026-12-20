package graphdb

import (
	"context"
	"fmt"
	"testing"
)

func seedPeopleForScan(t *testing.T, db *DB, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		if _, err := db.AddNodeWithLabels([]string{"Person"}, Props{"name": fmt.Sprintf("Person_%d", i), "age": int64(i % 100)}); err != nil {
			t.Fatal(err)
		}
	}
}

func TestCypher_LabelScanStreamsUntilLimit(t *testing.T) {
	db := testDB(t)
	seedPeopleForScan(t, db, 2000)

	before := db.labelNodesVisited.Load()
	result, err := db.Cypher(context.Background(), `MATCH (p:Person) RETURN p.name LIMIT 5`)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Rows) != 5 {
		t.Fatalf("expected 5 rows, got %d", len(result.Rows))
	}
	if visited := db.labelNodesVisited.Load() - before; visited > 50 {
		t.Fatalf("label scan visited %d nodes for LIMIT 5; expected streaming early exit", visited)
	}
}

func TestCypher_FilterScanStreamsUntilLimit(t *testing.T) {
	db := testDB(t)
	seedPeopleForScan(t, db, 2000)

	before := db.labelNodesVisited.Load()
	result, err := db.Cypher(context.Background(), `MATCH (p:Person) WHERE p.age > 50 RETURN p.name LIMIT 5`)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Rows) != 5 {
		t.Fatalf("expected 5 rows, got %d", len(result.Rows))
	}
	if visited := db.labelNodesVisited.Load() - before; visited > 500 {
		t.Fatalf("filter scan visited %d nodes for LIMIT 5; expected streaming early exit", visited)
	}
}

func TestCypher_LabelScanOrderedStillComplete(t *testing.T) {
	db := testDB(t)
	seedPeopleForScan(t, db, 200)

	// ORDER BY disables LIMIT push-down for scans: all matches count.
	result, err := db.Cypher(context.Background(), `MATCH (p:Person) RETURN p.age ORDER BY p.age DESC LIMIT 3`)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Rows) != 3 {
		t.Fatalf("expected 3 rows, got %d", len(result.Rows))
	}
	if got := result.Rows[0]["p.age"]; compareValues(got, int64(99)) != 0 {
		t.Fatalf("expected max age 99 first, got %v", got)
	}
}
