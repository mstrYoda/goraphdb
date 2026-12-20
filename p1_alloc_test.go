package graphdb

import (
	"context"
	"runtime"
	"testing"
)

func TestReturnItemNameNoAlloc(t *testing.T) {
	if raceEnabled {
		t.Skip("allocation threshold not meaningful under -race")
	}
	parsed, err := parseCypher(`MATCH (p:Person) RETURN p.name`)
	if err != nil {
		t.Fatal(err)
	}
	item := parsed.read.Return.Items[0]
	if returnItemName(item) != "p.name" {
		t.Fatalf("name = %q", returnItemName(item))
	}
	allocs := testing.AllocsPerRun(1000, func() {
		if returnItemName(item) == "" {
			panic("empty name")
		}
	})
	if allocs != 0 {
		t.Fatalf("returnItemName allocates %v per call, want 0", allocs)
	}
}

func TestUniqueConstraintLookupNoAlloc(t *testing.T) {
	if raceEnabled {
		t.Skip("allocation threshold not meaningful under -race")
	}
	db := testDB(t)
	if err := db.CreateUniqueConstraint("Person", "name"); err != nil {
		t.Fatal(err)
	}
	allocs := testing.AllocsPerRun(1000, func() {
		if !db.HasUniqueConstraint("Person", "name") {
			panic("constraint missing")
		}
	})
	if allocs != 0 {
		t.Fatalf("HasUniqueConstraint allocates %v per call, want 0", allocs)
	}
}

func TestLookupCacheInvalidatesOnAllWrites(t *testing.T) {
	db := testDB(t)
	a, err := db.AddNodeWithLabels([]string{"Person"}, Props{"id": int64(7), "name": "Alice"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.AddNodeWithLabels([]string{"Person"}, Props{"id": int64(8), "name": "Bob"})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.CreateUniqueConstraint("Person", "name"); err != nil {
		t.Fatal(err)
	}
	if err := db.CreateIndex("id"); err != nil {
		t.Fatal(err)
	}
	// Warm both lookup caches.
	if n, err := db.FindByUniqueConstraint("Person", "name", "Alice"); err != nil || n == nil || n.ID != a {
		t.Fatalf("warm unique = %v, err=%v", n, err)
	}
	if n, err := db.FindByProperty("id", int64(7)); err != nil || len(n) != 1 {
		t.Fatalf("warm property = %v, err=%v", n, err)
	}
	// Unique value moves to another node.
	if err := db.UpdateNode(a, Props{"name": "Renamed"}); err != nil {
		t.Fatal(err)
	}
	if n, _ := db.FindByUniqueConstraint("Person", "name", "Alice"); n != nil {
		t.Fatalf("stale unique lookup returned %v", n)
	}
	if n, _ := db.FindByUniqueConstraint("Person", "name", "Renamed"); n == nil || n.ID != a {
		t.Fatalf("updated unique lookup = %v", n)
	}
	// Secondary index membership grows.
	_, err = db.AddNodeWithLabels([]string{"Person"}, Props{"id": int64(7), "name": "Cara"})
	if err != nil {
		t.Fatal(err)
	}
	if n, _ := db.FindByProperty("id", int64(7)); len(n) != 2 {
		t.Fatalf("property lookup after add = %d nodes, want 2", len(n))
	}
	// Transaction writes must invalidate as well.
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.DeleteNode(a); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if n, _ := db.FindByUniqueConstraint("Person", "name", "Renamed"); n != nil {
		t.Fatalf("stale unique lookup after Tx delete returned %v", n)
	}
	// Direct edge/node batch writes bump the same epoch.
	if _, err := db.AddNodeBatchWithLabels([]string{"Person"}, []Props{{"id": int64(7), "name": "Dana"}}); err != nil {
		t.Fatal(err)
	}
	if n, _ := db.FindByProperty("id", int64(7)); len(n) != 2 {
		t.Fatalf("property lookup after batch add = %d nodes, want 2", len(n))
	}
}

func TestPointQueryAllocationBudget(t *testing.T) {
	if raceEnabled {
		t.Skip("allocation threshold not meaningful under -race")
	}
	db := testDB(t)
	if _, err := db.AddNodeWithLabels([]string{"Person"}, Props{"id": int64(7), "name": "Alice", "age": int64(30), "city": "City"}); err != nil {
		t.Fatal(err)
	}
	if err := db.CreateUniqueConstraint("Person", "name"); err != nil {
		t.Fatal(err)
	}
	if err := db.CreateIndex("id"); err != nil {
		t.Fatal(err)
	}
	queries := []string{
		`MATCH (p:Person {name: "Alice"}) RETURN p.name`,
		`MATCH (p:Person {id: 7}) RETURN p.name`,
		`MATCH (p:Person) WHERE p.name = "Alice" RETURN p.name`,
	}
	for _, q := range queries {
		if _, err := db.Cypher(context.Background(), q); err != nil {
			t.Fatal(err)
		}
	}
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	const iterations = 1000
	for i := 0; i < iterations; i++ {
		q := queries[i%len(queries)]
		res, err := db.Cypher(context.Background(), q)
		if err != nil || len(res.Rows) != 1 || res.Rows[0]["p.name"] != "Alice" {
			t.Fatalf("query %q: %v err=%v", q, res, err)
		}
	}
	runtime.ReadMemStats(&after)
	perQuery := int64(after.TotalAlloc-before.TotalAlloc) / iterations
	t.Logf("point query allocation = %d bytes/query", perQuery)
	if perQuery > 900 {
		t.Fatalf("point query allocates %d bytes/query, want <= 900", perQuery)
	}
}
