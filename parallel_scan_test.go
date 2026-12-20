package graphdb

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"testing"
)

func setupScanPerfDB(t *testing.T, n int) *DB {
	t.Helper()
	db := testDB(t)
	batch := make([]Props, 0, 500)
	for i := 0; i < n; i++ {
		batch = append(batch, Props{
			"id":   int64(i),
			"name": fmt.Sprintf("Person_%d", i),
			"age":  int64(18 + i%48),
			"city": fmt.Sprintf("City_%d", i%10),
		})
		if len(batch) == 500 || i == n-1 {
			if _, err := db.AddNodeBatchWithLabels([]string{"Person"}, batch); err != nil {
				t.Fatal(err)
			}
			batch = batch[:0]
		}
	}
	return db
}

func queryAllocBytes(t *testing.T, db *DB, query string) (uint64, *CypherResult) {
	t.Helper()
	if _, err := db.Cypher(context.Background(), query); err != nil {
		t.Fatalf("warm %q: %v", query, err)
	}
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	res, err := db.Cypher(context.Background(), query)
	runtime.ReadMemStats(&after)
	if err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	return after.TotalAlloc - before.TotalAlloc, res
}

func TestParallelStreamingScansAndTopK(t *testing.T) {
	if raceEnabled {
		t.Skip("allocation threshold not meaningful under -race")
	}
	db := setupScanPerfDB(t, 5000)

	alloc, res := queryAllocBytes(t, db, `MATCH (p:Person) RETURN p.city, count(*) ORDER BY count(*) DESC LIMIT 10`)
	if len(res.Rows) != 10 {
		t.Fatalf("group_by rows = %d, want 10", len(res.Rows))
	}
	for _, row := range res.Rows {
		if row["count(*)"].(int64) != 500 {
			t.Fatalf("group_by row = %v, want count 500", row)
		}
	}
	if alloc > 512<<10 {
		t.Fatalf("group_by allocated %d bytes over 5000 nodes", alloc)
	}

	alloc, res = queryAllocBytes(t, db, `MATCH (p:Person) RETURN DISTINCT p.city ORDER BY p.city`)
	if len(res.Rows) != 10 {
		t.Fatalf("distinct rows = %d, want 10", len(res.Rows))
	}
	if alloc > 512<<10 {
		t.Fatalf("distinct allocated %d bytes over 5000 nodes", alloc)
	}

	alloc, res = queryAllocBytes(t, db, `MATCH (p:Person) RETURN p.name, p.age ORDER BY p.age DESC LIMIT 5`)
	if len(res.Rows) != 5 {
		t.Fatalf("topK rows = %d, want 5", len(res.Rows))
	}
	for _, row := range res.Rows {
		if row["p.age"] != int64(65) {
			t.Fatalf("topK row = %v, want age 65", row)
		}
	}
	if alloc > 128<<10 {
		t.Fatalf("topK allocated %d bytes over 5000 nodes", alloc)
	}
}

func TestParallelScalarTopKProjectionHydration(t *testing.T) {
	if raceEnabled {
		t.Skip("allocation threshold test skipped under -race")
	}
	db := setupScanPerfDB(t, 5000)

	// String ORDER BY with a different projected property exercises the
	// scan-sort-only path and rehydration of the selected nodes.
	res, err := db.Cypher(context.Background(),
		`MATCH (p:Person) RETURN p.name AS name, p.age AS age ORDER BY p.name ASC LIMIT 5`)
	if err != nil {
		t.Fatal(err)
	}
	wantNames := []string{"Person_0", "Person_1", "Person_10", "Person_100", "Person_1000"}
	for i, want := range wantNames {
		if res.Rows[i]["name"] != want {
			t.Fatalf("string-order rows = %v, want name[%d]=%s", res.Rows, i, want)
		}
	}
	if res.Rows[2]["age"] != int64(28) || res.Rows[4]["age"] != int64(58) {
		t.Fatalf("string-order hydration wrong ages: %v", res.Rows)
	}

	// SKIP + LIMIT still yields deterministic tie-broken ordering.
	res, err = db.Cypher(context.Background(),
		`MATCH (p:Person) RETURN p.name, p.age ORDER BY p.age DESC SKIP 2 LIMIT 3`)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 3 {
		t.Fatalf("skip/limit rows = %d", len(res.Rows))
	}
	for _, row := range res.Rows {
		if row["p.age"] != int64(65) {
			t.Fatalf("skip/limit row = %v", row)
		}
	}
	// Consecutive equal-key rows must be in ascending node-ID (insertion) order.
	n0 := res.Rows[0]["p.name"].(string)
	n1 := res.Rows[1]["p.name"].(string)
	n2 := res.Rows[2]["p.name"].(string)
	if !(n0 < n1 && n1 < n2) {
		t.Fatalf("tie order not deterministic: %v", []string{n0, n1, n2})
	}

	// Missing ORDER BY property sorts nil-first and still hydrates projections.
	res, err = db.Cypher(context.Background(),
		`MATCH (p:Person) RETURN p.name ORDER BY p.missing ASC LIMIT 3`)
	if err != nil || len(res.Rows) != 3 || res.Rows[0]["p.name"] == nil {
		t.Fatalf("missing-prop topK = %v err=%v", res, err)
	}
}

func TestParallelScanCorrectnessWithFilters(t *testing.T) {
	if raceEnabled {
		t.Skip("parallel scan threshold test skipped under -race")
	}
	db := setupScanPerfDB(t, 4500)
	// Add an unindexed filter query and verify counts are not duplicated/lost.
	res, err := db.Cypher(context.Background(),
		`MATCH (p:Person) WHERE p.age > 50 RETURN p.city, count(*) ORDER BY count(*) DESC LIMIT 10`)
	if err != nil {
		t.Fatal(err)
	}
	var total int64
	for _, row := range res.Rows {
		total += row["count(*)"].(int64)
	}
	// ages 51..65 (15 values) out of 48 -> 4500/48 = 93 each, remainder 36 -> 15*93 + extra
	if total < 1300 || total > 1500 {
		t.Fatalf("filtered group total = %d, rows=%v", total, res.Rows)
	}
	// Distinct strings with many values should return each once.
	res, err = db.Cypher(context.Background(), `MATCH (p:Person) RETURN DISTINCT p.age ORDER BY p.age`)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 48 {
		t.Fatalf("distinct age rows = %d, want 48", len(res.Rows))
	}
	// Limit pushdown must not break early-exit scans.
	res, err = db.Cypher(context.Background(), `MATCH (p:Person) RETURN p.name LIMIT 20`)
	if err != nil || len(res.Rows) != 20 {
		t.Fatalf("label scan limit rows=%d err=%v", len(res.Rows), err)
	}
	seen := map[string]bool{}
	for _, row := range res.Rows {
		name := row["p.name"].(string)
		if !strings.HasPrefix(name, "Person_") || seen[name] {
			t.Fatalf("unexpected/duplicate row %v", row)
		}
		seen[name] = true
	}
}
