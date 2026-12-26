package graphdb

import (
	"context"
	"fmt"
	"runtime"
	"testing"
)

func TestReturnItemNameNoAlloc(t *testing.T) {
	if raceEnabled {
		t.Skip("allocation threshold not meaningful under -race")
	}
	parsed, err := parseRead(`MATCH (p:Person) RETURN p.name`)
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

func TestTraversalQueryAllocationBudget(t *testing.T) {
	if raceEnabled {
		t.Skip("allocation threshold not meaningful under -race")
	}
	db := testDB(t)

	const personCount = 156
	ids := make([]NodeID, personCount)
	for i := 0; i < personCount; i++ {
		id, err := db.AddNodeWithLabels([]string{"Person"}, Props{
			"name": fmt.Sprintf("Person_%d", i),
			"age":  int64(20 + i%40),
		})
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = id
	}
	movieID, err := db.AddNodeWithLabels([]string{"Movie"}, Props{"title": "Movie_0"})
	if err != nil {
		t.Fatal(err)
	}
	addEdge := func(from, to NodeID, label string) {
		t.Helper()
		if _, err := db.AddEdge(from, to, label, nil); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i <= 5; i++ {
		addEdge(ids[0], ids[i], "FOLLOWS")
	}
	for i := 1; i <= 5; i++ {
		for j := 0; j < 5; j++ {
			addEdge(ids[i], ids[6+i*5-5+j], "FOLLOWS")
		}
	}
	for i := 6; i <= 30; i++ {
		for j := 0; j < 5; j++ {
			addEdge(ids[i], ids[31+(i-6)*5+j], "FOLLOWS")
		}
	}
	addEdge(ids[0], movieID, "ACTED_IN")
	if err := db.CreateUniqueConstraint("Person", "name"); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name       string
		query      string
		wantRows   int
		maxBytes   uint64
		maxObjects uint64
	}{
		{"one_hop", `MATCH (p:Person {name: "Person_0"})-[:FOLLOWS]->(f) RETURN f.name LIMIT 20`, 5, 11000, 150},
		{"two_hop", `MATCH (p:Person {name: "Person_0"})-[:FOLLOWS*2..2]->(x) RETURN x.name LIMIT 50`, 25, 37000, 480},
		{"three_hop", `MATCH (a:Person {name: "Person_0"})-[:FOLLOWS*3..3]->(x) RETURN x.name LIMIT 50`, 50, 70000, 860},
		{"var_len_1_2", `MATCH (p:Person {name: "Person_0"})-[:FOLLOWS*1..2]->(x) RETURN x.name LIMIT 50`, 30, 44000, 550},
		{"neighborhood", `MATCH (p:Person {name: "Person_0"})-[r]->(n) RETURN type(r), n.name LIMIT 50`, 6, 12000, 175},
		{"optional_match", `MATCH (p:Person {name: "Person_0"}) OPTIONAL MATCH (p)-[:ACTED_IN]->(m:Movie) RETURN m.title`, 1, 7500, 120},
		{"label_scan", `MATCH (p:Person) RETURN p.name LIMIT 20`, 20, 9500, 110},
		{"filter_scan", `MATCH (p:Person) WHERE p.age > 50 RETURN p.name LIMIT 20`, 20, 11000, 130},
	}

	// A third of the bytes of one_hop are copies of buckets that are small enough
	// to be stored inline; a larger database has none.
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for i := 0; i < 10; i++ {
				res, err := db.Cypher(context.Background(), tc.query)
				if err != nil || len(res.Rows) != tc.wantRows {
					t.Fatalf("warmup: %d rows, err=%v, want %d", len(res.Rows), err, tc.wantRows)
				}
			}
			runtime.GC()
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			const iterations = 200
			for i := 0; i < iterations; i++ {
				res, err := db.Cypher(context.Background(), tc.query)
				if err != nil || len(res.Rows) != tc.wantRows {
					t.Fatalf("run: %d rows, err=%v, want %d", len(res.Rows), err, tc.wantRows)
				}
			}
			runtime.ReadMemStats(&after)
			bytesPer := (after.TotalAlloc - before.TotalAlloc) / iterations
			objectsPer := (after.Mallocs - before.Mallocs) / iterations
			t.Logf("%s allocation = %d bytes / %d objects per query", tc.name, bytesPer, objectsPer)
			if bytesPer > tc.maxBytes || objectsPer > tc.maxObjects {
				t.Fatalf("%s allocates %d bytes / %d objects per query, want <= %d bytes / %d objects",
					tc.name, bytesPer, objectsPer, tc.maxBytes, tc.maxObjects)
			}
		})
	}
}
