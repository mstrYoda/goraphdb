package graphdb

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
)

func TestShardBoltTuningOptionsAndReopen(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "tuning")
	db, err := Open(dir, DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	bdb := db.primaryShard().bdb()
	if !bdb.NoFreelistSync {
		t.Fatal("expected NoFreelistSync enabled on shard")
	}
	if bdb.FreelistType != bolt.FreelistMapType {
		t.Fatalf("FreelistType = %q, want %q", bdb.FreelistType, bolt.FreelistMapType)
	}

	const n = 200
	ids := make([]NodeID, n)
	for i := 0; i < n; i++ {
		id, err := db.AddNodeWithLabels([]string{"Tune"}, Props{
			"name": fmt.Sprintf("N%d", i),
			"i":    int64(i),
		})
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = id
	}
	if err := db.CreateIndex("i"); err != nil {
		t.Fatal(err)
	}
	// Delete half the nodes to create free pages/freelist activity.
	for i := 0; i < n; i += 2 {
		if err := db.DeleteNode(ids[i]); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(dir, DefaultOptions())
	if err != nil {
		t.Fatalf("reopen after NoFreelistSync commits: %v", err)
	}
	defer reopened.Close()
	if got := reopened.NodeCount(); got != n/2 {
		t.Fatalf("reopened node count = %d, want %d", got, n/2)
	}
	if rb := reopened.primaryShard().bdb(); !rb.NoFreelistSync || rb.FreelistType != bolt.FreelistMapType {
		t.Fatalf("reopened bolt options lost: NoFreelistSync=%v FreelistType=%q", rb.NoFreelistSync, rb.FreelistType)
	}
	if _, err := reopened.GetNode(ids[1]); err != nil {
		t.Fatalf("surviving node missing after reopen: %v", err)
	}
	if _, err := reopened.GetNode(ids[0]); err == nil {
		t.Fatal("deleted node reappeared after reopen")
	}
	if report, err := reopened.VerifyIntegrity(); err != nil || !report.OK() {
		t.Fatalf("integrity after reopen: report=%+v err=%v", report, err)
	}
	if nodes, err := reopened.FindByLabel("Tune"); err != nil || len(nodes) != n/2 {
		t.Fatalf("label lookup after reopen = %d nodes, err %v; want %d", len(nodes), err, n/2)
	}
}

func TestCypherCachesWriteQueries(t *testing.T) {
	db := testDB(t)
	const query = `CREATE (n:CacheTest {v: 1}) RETURN n.v`

	before := db.QueryCacheStats()
	res, err := db.Cypher(context.Background(), query)
	if err != nil {
		t.Fatalf("first CREATE: %v", err)
	}
	if len(res.Rows) != 1 || res.Rows[0]["n.v"] != int64(1) {
		t.Fatalf("first CREATE rows = %v", res.Rows)
	}
	afterFirst := db.QueryCacheStats()
	if afterFirst.Entries <= before.Entries {
		t.Fatalf("write query was not cached: entries %d -> %d", before.Entries, afterFirst.Entries)
	}

	res, err = db.Cypher(context.Background(), query)
	if err != nil {
		t.Fatalf("second CREATE: %v", err)
	}
	if len(res.Rows) != 1 || res.Rows[0]["n.v"] != int64(1) {
		t.Fatalf("second CREATE rows = %v", res.Rows)
	}
	afterSecond := db.QueryCacheStats()
	if afterSecond.Hits <= afterFirst.Hits {
		t.Fatalf("second identical write query was not a cache hit: hits %d -> %d", afterFirst.Hits, afterSecond.Hits)
	}

	if nodes, err := db.FindByLabel("CacheTest"); err != nil || len(nodes) != 2 {
		t.Fatalf("CacheTest nodes = %d, err %v; want 2", len(nodes), err)
	}

	// Concurrent cached write executions must remain safe.
	const workers = 8
	var wg sync.WaitGroup
	errs := make([]error, workers)
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func(i int) {
			defer wg.Done()
			_, errs[i] = db.Cypher(context.Background(), `CREATE (n:CacheConcurrent {v: 2}) RETURN n.v`)
		}(i)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("concurrent cached CREATE %d: %v", i, err)
		}
	}
	if nodes, err := db.FindByLabel("CacheConcurrent"); err != nil || len(nodes) != workers {
		t.Fatalf("CacheConcurrent nodes = %d, err %v; want %d", len(nodes), err, workers)
	}
}
