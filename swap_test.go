package graphdb

import (
	"bytes"
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// A rolled-back transaction must not change the node/edge counts, in memory
// or as persisted on Close.
func TestTx_RollbackLeavesCounts(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, Options{ShardCount: 2, NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	a, _ := db.AddNode(Props{"n": 1})
	b, _ := db.AddNode(Props{"n": 2})

	tx, _ := db.Begin()
	x, _ := tx.AddNode(Props{"tmp": true})
	tx.AddEdge(a, x, "T", nil)
	tx.DeleteNode(b)
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if db.NodeCount() != 2 || db.EdgeCount() != 0 {
		t.Fatalf("after rollback: %d nodes %d edges", db.NodeCount(), db.EdgeCount())
	}

	tx, _ = db.Begin()
	y, _ := tx.AddNode(nil)
	tx.AddEdge(a, y, "T", nil)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if db.NodeCount() != 3 || db.EdgeCount() != 1 {
		t.Fatalf("after commit: %d nodes %d edges", db.NodeCount(), db.EdgeCount())
	}
	db.Close()

	db, err = Open(dir, Options{ShardCount: 2, NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if db.NodeCount() != 3 || db.EdgeCount() != 1 {
		t.Fatalf("after reopen: %d nodes %d edges", db.NodeCount(), db.EdgeCount())
	}
}

// readDuringSwaps reads continuously while swap() replaces the file, and
// fails on any read error. Run with -race.
func readDuringSwaps(t *testing.T, db *DB, ids []NodeID, swaps int, swap func() error) {
	t.Helper()
	var stop atomic.Bool
	var reads atomic.Int64
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := g; !stop.Load(); i++ {
				if _, err := db.GetNode(ids[i%len(ids)]); err != nil {
					errs <- err
					return
				}
				if _, err := db.FindByLabel("L"); err != nil {
					errs <- err
					return
				}
				it, err := db.CypherStream(context.Background(), "MATCH (n) RETURN n")
				if err != nil {
					errs <- err
					return
				}
				for it.Next() {
				}
				it.Close()
				if err := it.Err(); err != nil {
					errs <- err
					return
				}
				reads.Add(1)
			}
		}(g)
	}
	for i := 0; i < swaps; i++ {
		if err := swap(); err != nil {
			stop.Store(true)
			wg.Wait()
			t.Fatal(err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	stop.Store(true)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("read during swap: %v", err)
	}
	if reads.Load() == 0 {
		t.Fatal("no reads ran")
	}
}

func TestSwap_ReadsDuringCompaction(t *testing.T) {
	db, err := Open(t.TempDir(), Options{ShardCount: 2, NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var ids []NodeID
	for i := 0; i < 300; i++ {
		id, _ := db.AddNodeWithLabels([]string{"L"}, Props{"i": i})
		ids = append(ids, id)
	}
	readDuringSwaps(t, db, ids, 20, func() error {
		_, err := db.Compact()
		return err
	})
	if db.NodeCount() != 300 {
		t.Fatalf("count %d", db.NodeCount())
	}
}

func TestSwap_ReadsDuringSnapshotRestore(t *testing.T) {
	db, _, _ := raftPair(t)
	var ids []NodeID
	for i := 0; i < 300; i++ {
		id, err := db.AddNodeWithLabels([]string{"L"}, Props{"i": i})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	sn, err := db.RaftSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	sn.WriteTo(&buf)
	sn.Release()
	readDuringSwaps(t, db, ids, 20, func() error {
		return db.RestoreRaftSnapshot(bytes.NewReader(buf.Bytes()))
	})
}
