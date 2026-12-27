package graphdb

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
)

func measureRawSyncCommit(t *testing.T, db *DB) time.Duration {
	t.Helper()
	s := db.primaryShard()
	var best time.Duration
	for i := 0; i < 5; i++ {
		start := time.Now()
		err := s.bdb().Update(func(tx *bolt.Tx) error {
			b, err := tx.CreateBucketIfNotExists([]byte("gc_probe"))
			if err != nil {
				return err
			}
			return b.Put([]byte("k"), []byte(fmt.Sprintf("v%d", i)))
		})
		if err != nil {
			t.Fatal(err)
		}
		d := time.Since(start)
		if best == 0 || d < best {
			best = d
		}
	}
	return best
}

// A single durable write must not pay bbolt Batch's fixed 10ms MaxBatchDelay.
func TestGroupCommit_SingleWriteLatency(t *testing.T) {
	opts := DefaultOptions()
	opts.ShardCount = 1
	opts.NoSync = false
	db := testDB(t, opts)

	// The disk may be busy with something else for a while, so measure again
	// before calling it slow. A fixed delay would show every time.
	var raw, best time.Duration
	for range 3 {
		raw, best = measureRawSyncCommit(t, db), 0
		for i := 0; i < 5; i++ {
			start := time.Now()
			if _, err := db.AddNode(Props{"i": i}); err != nil {
				t.Fatal(err)
			}
			if d := time.Since(start); best == 0 || d < best {
				best = d
			}
		}
		t.Logf("raw fsync commit min=%v; durable AddNode min=%v", raw, best)
		if best <= raw+5*time.Millisecond {
			return
		}
	}
	t.Fatalf("durable single write took %v, raw bbolt commit %v; want group commit without a fixed 10ms batch delay", best, raw)
}

func TestGroupCommit_BatchesConcurrentWriters(t *testing.T) {
	opts := DefaultOptions()
	opts.ShardCount = 1
	opts.NoSync = false
	db := testDB(t, opts)
	s := db.primaryShard()
	s.commitBatchCount.Store(0)

	const writers = 8
	start := make(chan struct{})
	errs := make([]error, writers)
	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			_, errs[i] = db.AddNode(Props{"i": i})
		}(i)
	}
	close(start)
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("writer %d failed: %v", i, err)
		}
	}
	batches := s.commitBatchCount.Load()
	t.Logf("group commit batches for %d concurrent writes = %d", writers, batches)
	if batches == 0 || batches >= writers {
		t.Fatalf("concurrent writes used %d commit batches for %d writers; want them grouped", batches, writers)
	}
	if db.NodeCount() != writers {
		t.Fatalf("node count = %d, want %d", db.NodeCount(), writers)
	}
}

func TestGroupCommit_UniqueConflictIsolation(t *testing.T) {
	opts := DefaultOptions()
	opts.ShardCount = 1
	opts.NoSync = false
	db := testDB(t, opts)

	if err := db.CreateUniqueConstraint("Person", "email"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.AddNodeWithLabels([]string{"Person"}, Props{"email": "dup@example.com"}); err != nil {
		t.Fatal(err)
	}

	const valid = 8
	errs := make([]error, valid+1)
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(valid + 1)
	go func() {
		defer wg.Done()
		<-start
		_, errs[valid] = db.AddNodeWithLabels([]string{"Person"}, Props{"email": "dup@example.com"})
	}()
	for i := 0; i < valid; i++ {
		go func(i int) {
			defer wg.Done()
			<-start
			_, errs[i] = db.AddNodeWithLabels([]string{"Person"}, Props{
				"email": fmt.Sprintf("ok%d@example.com", i),
			})
		}(i)
	}
	close(start)
	wg.Wait()

	for i := 0; i < valid; i++ {
		if errs[i] != nil {
			t.Fatalf("valid writer %d failed: %v", i, errs[i])
		}
	}
	if !errors.Is(errs[valid], ErrUniqueConstraintViolation) {
		t.Fatalf("duplicate writer error = %v, want ErrUniqueConstraintViolation", errs[valid])
	}
	if got := db.NodeCount(); got != uint64(valid+1) {
		t.Fatalf("node count = %d, want %d", got, valid+1)
	}
	for i := 0; i < valid; i++ {
		n, err := db.FindByUniqueConstraint("Person", "email", fmt.Sprintf("ok%d@example.com", i))
		if err != nil || n == nil {
			t.Fatalf("valid unique index entry %d missing: %v, %v", i, n, err)
		}
	}
}

func TestGroupCommit_ConcurrentDurableWritesPersist(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "gcdb")
	opts := DefaultOptions()
	opts.ShardCount = 1
	opts.NoSync = false

	db, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}

	const workers = 8
	const perWorker = 5
	start := time.Now()
	var wg sync.WaitGroup
	errCh := make(chan error, workers*perWorker)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				if _, err := db.AddNode(Props{"w": w, "i": i}); err != nil {
					errCh <- err
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	elapsed := time.Since(start)
	for err := range errCh {
		t.Fatal(err)
	}
	total := workers * perWorker
	t.Logf("concurrent durable writes: %d ops in %v => %.0f ops/s",
		total, elapsed, float64(total)/elapsed.Seconds())
	if got := db.NodeCount(); got != uint64(total) {
		t.Fatalf("node count = %d, want %d", got, total)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if got := reopened.NodeCount(); got != uint64(total) {
		t.Fatalf("reopened node count = %d, want %d", got, total)
	}
}

// runWriters lets several writers write one after another. Every commit takes at
// least 2 ms, whatever the disk does, and pause runs between two writes of a
// writer. It returns the writers per commit, without the first half in which
// the shard still learns how they behave.
func runWriters(t *testing.T, s *shard, writers, writes int, pause func()) float64 {
	t.Helper()
	var last *bolt.Tx // only used inside commits, which never overlap
	write := func(tx *bolt.Tx) error {
		if tx != last {
			last = tx
			time.Sleep(2 * time.Millisecond)
		}
		return nil
	}
	var commits uint64
	for half := range 2 {
		s.commitBatchCount.Store(0)
		var wg sync.WaitGroup
		for range writers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range writes / 2 {
					if err := s.writeUpdate(context.Background(), write); err != nil {
						t.Error(err)
						return
					}
					pause()
				}
			}()
		}
		wg.Wait()
		if half == 1 {
			commits = s.commitBatchCount.Load()
		}
	}
	return float64(writers*(writes/2)) / float64(commits)
}

func syncedShard(t *testing.T) *shard {
	opts := DefaultOptions()
	opts.ShardCount = 1
	opts.NoSync = false
	return testDB(t, opts).primaryShard()
}

// Clients that write one after another must share their commits. They used to
// split into two halves that took turns, because a client's next write arrives
// a network round trip after its last commit.
func TestGroupCommit_SteadyWritersShareCommits(t *testing.T) {
	roundTrip := func() {
		for start := time.Now(); time.Since(start) < 100*time.Microsecond; {
			runtime.Gosched()
		}
	}
	const writers = 8
	// The machine may be busy: try again before calling it broken.
	var got float64
	for range 3 {
		s := syncedShard(t)
		if got = runWriters(t, s, writers, 160, roundTrip); got >= writers*0.75 {
			return
		}
	}
	t.Fatalf("%.1f of %d writers per commit, want nearly all", got, writers)
}

// Clients that do something else between their writes must not be waited for.
func TestGroupCommit_DoesNotWaitForPausingWriters(t *testing.T) {
	s := syncedShard(t)
	runWriters(t, s, 4, 80, func() { time.Sleep(time.Duration(5+rand.IntN(10)) * time.Millisecond) })
	s.commitMu.Lock()
	defer s.commitMu.Unlock()
	if s.writersReturn() {
		t.Fatalf("commits wait for writers that pause: %.1f of %.1f came back in time", s.recentReturned, s.recentReleased)
	}
}
