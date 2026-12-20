package graphdb

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
)

func seedAgedPeople(t *testing.T, db *DB, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		if _, err := db.AddNodeWithLabels([]string{"Person"}, Props{
			"name": fmt.Sprintf("Person_%d", i),
			"age":  int64(i % 100),
		}); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRangeIndex_FindByRange(t *testing.T) {
	db := testDB(t)
	seedAgedPeople(t, db, 1000)

	if err := db.CreateIndex("age"); err != nil {
		t.Fatal(err)
	}
	if !db.HasRangeIndex("age") {
		t.Fatal("expected age to have a range index after CreateIndex")
	}

	nodes, err := db.FindByRange("age", int64(30), int64(35), true, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(nodes) != 60 {
		t.Fatalf("expected 60 nodes with age in [30,35], got %d", len(nodes))
	}
	for _, n := range nodes {
		age := n.Props["age"].(int64)
		if age < 30 || age > 35 {
			t.Fatalf("node %d age %d outside [30,35]", n.ID, age)
		}
	}

	// Exclusive lower bound.
	nodes, err = db.FindByRange("age", int64(30), int64(32), false, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(nodes) != 20 { // ages 31, 32
		t.Fatalf("expected 20 nodes with age in (30,32], got %d", len(nodes))
	}

	// One-sided (>= 98, no upper bound).
	nodes, err = db.FindByRange("age", int64(98), nil, true, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(nodes) != 20 { // ages 98, 99
		t.Fatalf("expected 20 nodes with age >= 98, got %d", len(nodes))
	}
}

func TestRangeIndex_PlannerUsesRangeScan(t *testing.T) {
	db := testDB(t)
	seedAgedPeople(t, db, 1000)
	if err := db.CreateIndex("age"); err != nil {
		t.Fatal(err)
	}

	before := db.labelScans.Load()
	result, err := db.Cypher(context.Background(), `MATCH (p:Person) WHERE p.age >= 30 AND p.age <= 35 RETURN p.name LIMIT 20`)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Rows) != 20 {
		t.Fatalf("expected 20 rows, got %d", len(result.Rows))
	}
	if scans := db.labelScans.Load() - before; scans != 0 {
		t.Fatalf("range query performed %d label scan(s); expected range index", scans)
	}
}

func TestOrderedIndex_OrderByLimitStreamsInOrder(t *testing.T) {
	db := testDB(t)
	seedAgedPeople(t, db, 2000)
	if err := db.CreateIndex("age"); err != nil {
		t.Fatal(err)
	}

	before := db.labelScans.Load()
	result, err := db.Cypher(context.Background(), `MATCH (p:Person) RETURN p.name, p.age ORDER BY p.age DESC LIMIT 10`)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Rows) != 10 {
		t.Fatalf("expected 10 rows, got %d", len(result.Rows))
	}
	prev := int64(1000)
	for _, row := range result.Rows {
		age, ok := row["p.age"].(int64)
		if !ok {
			t.Fatalf("unexpected age value %T %v", row["p.age"], row["p.age"])
		}
		if age > prev {
			t.Fatalf("rows not sorted descending: %v after %v", age, prev)
		}
		prev = age
	}
	if result.Rows[0]["p.age"].(int64) != 99 {
		t.Fatalf("expected first age 99, got %v", result.Rows[0]["p.age"])
	}
	if scans := db.labelScans.Load() - before; scans != 0 {
		t.Fatalf("ORDER BY LIMIT performed %d label scan(s); expected ordered index scan", scans)
	}

	// ASC
	result, err = db.Cypher(context.Background(), `MATCH (p:Person) RETURN p.age ORDER BY p.age ASC LIMIT 5`)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Rows) != 5 || result.Rows[0]["p.age"].(int64) != 0 {
		t.Fatalf("expected 5 rows starting at age 0, got %v", result.Rows)
	}
}

func TestRangeIndex_MaintainedOnUpdateAndDelete(t *testing.T) {
	db := testDB(t)
	seedAgedPeople(t, db, 10)
	if err := db.CreateIndex("age"); err != nil {
		t.Fatal(err)
	}

	id, err := db.AddNodeWithLabels([]string{"Person"}, Props{"name": "New", "age": int64(200)})
	if err != nil {
		t.Fatal(err)
	}
	nodes, err := db.FindByRange("age", int64(200), int64(200), true, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(nodes) != 1 || nodes[0].ID != id {
		t.Fatalf("expected new node in range scan, got %+v", nodes)
	}

	if err := db.UpdateNode(id, Props{"age": int64(150)}); err != nil {
		t.Fatal(err)
	}
	nodes, _ = db.FindByRange("age", int64(200), int64(200), true, true)
	if len(nodes) != 0 {
		t.Fatalf("old range value should be removed, got %d", len(nodes))
	}
	nodes, _ = db.FindByRange("age", int64(150), int64(150), true, true)
	if len(nodes) != 1 || nodes[0].ID != id {
		t.Fatalf("updated value not indexed, got %+v", nodes)
	}

	if err := db.DeleteNode(id); err != nil {
		t.Fatal(err)
	}
	nodes, _ = db.FindByRange("age", int64(150), int64(150), true, true)
	if len(nodes) != 0 {
		t.Fatalf("deleted node still in range index: %+v", nodes)
	}
}

func TestRangeIndex_PersistsAcrossRestart(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "range_restart")
	db, err := Open(dir, DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	seedAgedPeople(t, db, 200)
	if err := db.CreateIndex("age"); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db2, err := Open(dir, DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	if !db2.HasRangeIndex("age") {
		t.Fatal("range index not discovered after restart")
	}
	result, err := db2.Cypher(context.Background(), `MATCH (p:Person) WHERE p.age >= 40 AND p.age <= 41 RETURN p.name LIMIT 5`)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Rows) == 0 {
		t.Fatal("expected rows from persisted range index")
	}
	// New inserts after restart must still be indexed.
	id, err := db2.AddNodeWithLabels([]string{"Person"}, Props{"name": "AfterRestart", "age": int64(500)})
	if err != nil {
		t.Fatal(err)
	}
	nodes, err := db2.FindByRange("age", int64(500), int64(500), true, true)
	if err != nil || len(nodes) != 1 || nodes[0].ID != id {
		t.Fatalf("node after restart not range-indexed: %+v %v", nodes, err)
	}
}

func TestRangeIndex_StringOrderAndRange(t *testing.T) {
	db := testDB(t)
	for _, name := range []string{"delta", "alpha", "charlie", "bravo", "echo"} {
		if _, err := db.AddNodeWithLabels([]string{"Word"}, Props{"w": name}); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.CreateIndex("w"); err != nil {
		t.Fatal(err)
	}

	result, err := db.Cypher(context.Background(), `MATCH (x:Word) RETURN x.w ORDER BY x.w ASC`)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"alpha", "bravo", "charlie", "delta", "echo"}
	if len(result.Rows) != len(want) {
		t.Fatalf("expected %d rows, got %d", len(want), len(result.Rows))
	}
	for i, w := range want {
		if got := result.Rows[i]["x.w"]; got != w {
			t.Fatalf("row %d: expected %q, got %v", i, w, got)
		}
	}

	nodes, err := db.FindByRange("w", "bravo", "delta", true, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(nodes) != 2 {
		t.Fatalf("expected 2 nodes in [bravo,delta), got %d", len(nodes))
	}
}
