package graphdb

import (
	"context"
	"fmt"
	"testing"
)

// Force the external-sort spill/merge path by shrinking the index build memory
// budget, then verify lookups and reopen compatibility.
func TestCreateIndexesSpilledSortedRuns(t *testing.T) {
	oldBudget := indexBuildMemoryBudget
	indexBuildMemoryBudget = 512 // a few keys per run
	defer func() { indexBuildMemoryBudget = oldBudget }()

	db := testDB(t)
	const n = 300
	for i := 0; i < n; i++ {
		if _, err := db.AddNodeWithLabels([]string{"Person"}, Props{
			"name": fmt.Sprintf("Person_%d", i),
			"id":   int64(1000 - i), // descending insertion order
			"age":  int64(20 + i%10),
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.CreateIndexes("name", "id", "age"); err != nil {
		t.Fatal(err)
	}
	got, err := db.FindByProperty("name", "Person_42")
	if err != nil || len(got) != 1 || got[0].Props["id"] != int64(958) {
		t.Fatalf("FindByProperty(name) = %v, err=%v", got, err)
	}
	got, err = db.FindByProperty("id", int64(1000-77))
	if err != nil || len(got) != 1 || got[0].Props["name"] != "Person_77" {
		t.Fatalf("FindByProperty(id) = %v, err=%v", got, err)
	}
	// Range scan in id order: ids are 1000..701, probe a small window.
	got, err = db.FindByRange("id", int64(790), int64(795), true, true)
	if err != nil || len(got) != 6 {
		t.Fatalf("FindByRange id = %d nodes, err=%v; want 6", len(got), err)
	}
	res, err := db.Cypher(context.Background(), `MATCH (p:Person {name: "Person_150"}) RETURN p.id`)
	if err != nil || len(res.Rows) != 1 || res.Rows[0]["p.id"] != int64(850) {
		t.Fatalf("indexed Cypher lookup = %v err=%v", res.Rows, err)
	}

	dir := db.dir
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(dir, DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if !reopened.HasIndex("name") || !reopened.HasRangeIndex("id") || !reopened.HasRangeIndex("age") {
		t.Fatalf("reopened schema missing indexes: name=%v id=%v age=%v",
			reopened.HasIndex("name"), reopened.HasRangeIndex("id"), reopened.HasRangeIndex("age"))
	}
	got, err = reopened.FindByProperty("id", int64(1000-123))
	if err != nil || len(got) != 1 || got[0].Props["name"] != "Person_123" {
		t.Fatalf("reopened lookup = %v, err=%v", got, err)
	}
}
