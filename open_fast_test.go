package graphdb

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
)

func copyFiles(t *testing.T, from string) string {
	t.Helper()
	to := t.TempDir()
	if err := os.CopyFS(filepath.Join(to, "d"), os.DirFS(from)); err != nil {
		t.Fatal(err)
	}
	return filepath.Join(to, "d")
}

// realCounts counts the stored nodes and edges.
func realCounts(t *testing.T, db *DB) (nodes, edges uint64) {
	t.Helper()
	for _, s := range db.shards {
		if err := s.view(func(tx *bolt.Tx) error {
			nodes += uint64(tx.Bucket(bucketNodes).Stats().KeyN)
			edges += uint64(tx.Bucket(bucketEdges).Stats().KeyN)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	return
}

func checkCounts(t *testing.T, what string, db *DB) {
	t.Helper()
	if n, e := realCounts(t, db); db.NodeCount() != n || db.EdgeCount() != e {
		t.Fatalf("%s: counts %d/%d, stored %d/%d", what, db.NodeCount(), db.EdgeCount(), n, e)
	}
}

func isClean(t *testing.T, dir string, i int) bool {
	t.Helper()
	b, err := bolt.Open(filepath.Join(dir, fmt.Sprintf("shard_%04d.db", i)), 0600, &bolt.Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	s := &shard{}
	s.handle.Store(b)
	return s.closedCleanly()
}

func TestCleanCloseMark(t *testing.T) {
	for _, shards := range []int{1, 3} {
		for _, strict := range []bool{false, true} {
			t.Run(fmt.Sprintf("shards=%d strict=%v", shards, strict), func(t *testing.T) {
				t.Parallel()
				dir := t.TempDir()
				opts := Options{ShardCount: shards, NoSync: !strict}
				if strict {
					opts.Durability = DurabilityStrict
				}
				open := func(d string) *DB {
					t.Helper()
					db, err := Open(d, opts)
					if err != nil {
						t.Fatal(err)
					}
					return db
				}
				db := open(dir)
				var ids []NodeID
				for i := range 60 {
					id, err := db.AddNode(Props{"i": i})
					if err != nil {
						t.Fatal(err)
					}
					if i > 0 {
						if _, err := db.AddEdge(ids[i-1], id, "NEXT", nil); err != nil {
							t.Fatal(err)
						}
					}
					ids = append(ids, id)
				}
				last := ids[len(ids)-1]
				if err := db.DeleteNode(last); err != nil {
					t.Fatal(err)
				}
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}
				for i := range shards {
					if !isClean(t, dir, i) {
						t.Fatalf("shard %d is not marked after a clean close", i)
					}
				}

				db = open(dir)
				checkCounts(t, "after a clean close", db)
				if id, err := db.AddNode(Props{}); err != nil || id <= last {
					t.Fatalf("ID %d (%v), %d was given out before", id, err, last)
				}
				// A crash: the files as they are now, without Close.
				for _, id := range ids[:10] {
					if err := db.DeleteNode(id); err != nil {
						t.Fatal(err)
					}
				}
				crashed := copyFiles(t, dir)
				after := open(crashed)
				checkCounts(t, "after a crash", after)
				if n, _ := realCounts(t, db); after.NodeCount() != n {
					t.Fatalf("%d nodes after a crash, %d before", after.NodeCount(), n)
				}
				after.Close()
				if _, err := db.Compact(); err != nil {
					t.Fatal(err)
				}
				checkCounts(t, "after compaction", db)
				crashed = copyFiles(t, dir)
				after = open(crashed)
				checkCounts(t, "after compaction and a crash", after)
				after.Close()
				db.Close()

				// An older version writes without knowing the mark.
				b, err := bolt.Open(filepath.Join(dir, "shard_0000.db"), 0600, nil)
				if err != nil {
					t.Fatal(err)
				}
				for range 6 {
					if err := b.Update(func(tx *bolt.Tx) error {
						c := tx.Bucket(bucketNodes).Cursor()
						c.First()
						return c.Delete()
					}); err != nil {
						t.Fatal(err)
					}
					again := copyFiles(t, dir)
					if isClean(t, again, 0) {
						t.Fatal("the mark is valid after another program wrote")
					}
					after := open(again)
					checkCounts(t, "after another program wrote", after)
					after.Close()
				}
				b.Close()
				db = open(dir)
				checkCounts(t, "after another program wrote", db)
				db.Close()
			})
		}
	}
}

// Writers that run while the database is closed must not leave wrong counts.
func TestCloseDuringWritesKeepsCountsExact(t *testing.T) {
	for _, wal := range []bool{false, true} {
		for round := range 15 {
			dir := t.TempDir()
			db, err := Open(dir, Options{ShardCount: 1 + round%2, NoSync: true, EnableWAL: wal, WALNoSync: true})
			if err != nil {
				t.Fatal(err)
			}
			started := make(chan struct{}, 8)
			var wg sync.WaitGroup
			for w := range 8 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := 0; ; i++ {
						var err error
						switch w % 4 {
						case 0:
							_, err = db.AddNode(Props{"i": i})
						case 1:
							_, err = db.AddNodeBatch([]Props{{"i": i}, {"i": i}})
						case 2:
							_, err = db.Cypher(t.Context(), "CREATE (a:A {i: 1})-[:X]->(b:B {i: 2}) RETURN a")
						case 3:
							var tx *Tx
							if tx, err = db.Begin(); err == nil {
								if _, err = tx.AddNode(Props{"i": i}); err == nil {
									err = tx.Commit()
								} else {
									tx.Rollback()
								}
							}
						}
						if i == 3 {
							started <- struct{}{}
						}
						if err != nil {
							if i < 3 {
								t.Error(err)
								started <- struct{}{}
							}
							return
						}
					}
				}()
			}
			for range 8 {
				<-started
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			wg.Wait()
			if !isClean(t, dir, 0) {
				t.Fatal("not marked")
			}
			db, err = Open(dir, Options{ShardCount: 1 + round%2, NoSync: true})
			if err != nil {
				t.Fatal(err)
			}
			checkCounts(t, fmt.Sprintf("wal=%v round %d", wal, round), db)
			db.Close()
		}
	}
}

func TestEdgeFilterFillsInBackground(t *testing.T) {
	const n = bloomBackgroundEdges + 10_000
	dir := t.TempDir()
	db, err := Open(dir, Options{ShardCount: 1, NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	ids, err := db.AddNodeBatch(make([]Props, 1000))
	if err != nil {
		t.Fatal(err)
	}
	edges := make([]Edge, n)
	for i := range edges {
		edges[i] = Edge{From: ids[i%1000], To: ids[(i/1000+i)%1000], Label: "X"}
	}
	if _, err := db.AddEdgeBatch(edges); err != nil {
		t.Fatal(err)
	}
	db.Close()

	db, err = Open(dir, Options{ShardCount: 1, NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	// At once, whether or not the filter is complete.
	for i := 0; i < n; i += 997 {
		if ok, err := db.HasEdge(edges[i].From, edges[i].To); err != nil || !ok {
			t.Fatalf("edge %d not found (%v)", i, err)
		}
	}
	if _, err := db.AddEdge(ids[0], ids[999], "X", nil); err != nil {
		t.Fatal(err)
	}
	db.background.Wait()
	if db.edgeBloom.filling.Load() != 0 {
		t.Fatal("the filter is still marked incomplete")
	}
	for i := range edges {
		if !db.edgeBloom.Test(edges[i].From, edges[i].To) {
			t.Fatalf("edge %d is missing in the filter", i)
		}
	}
	if db.edgeBloom.Test(ids[5], 1<<40) && db.edgeBloom.Test(ids[6], 1<<41) && db.edgeBloom.Test(ids[7], 1<<42) {
		t.Error("the filter excludes nothing")
	}
	db.Close()

	// Close ends a running fill.
	for range 5 {
		db, err := Open(dir, Options{ShardCount: 1, NoSync: true})
		if err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestNodeCacheStaysInBudget(t *testing.T) {
	const budget = 32 << 20
	heap := func() int64 {
		runtime.GC()
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return int64(m.HeapAlloc)
	}
	many := func(n int) Props {
		p := Props{}
		for i := range n {
			p[fmt.Sprintf("property_%d", i)] = int64(1000 + i)
		}
		return p
	}
	for name, c := range map[string]struct {
		labels []string
		props  func(i int) Props
	}{
		"person": {[]string{"Person"}, func(i int) Props {
			return Props{"id": int64(i), "name": fmt.Sprintf("Person_%d", i), "age": int64(1000 + i), "city": "City_12"}
		}},
		"empty": {nil, func(int) Props { return Props{} }},
		"text":  {[]string{"Doc"}, func(i int) Props { return Props{"text": strings.Repeat("x", 100+i%900)} }},
		"12":    {[]string{"A", "B"}, func(int) Props { return many(12) }},
		"40":    {nil, func(int) Props { return many(40) }},
		"list":  {nil, func(i int) Props { return Props{"l": []any{int64(i), "some text", 1.5}, "m": map[string]any{"a": "b"}} }},
	} {
		before := heap()
		nc := newNodeCache(budget)
		for i := range 400_000 {
			// As from the disk: every string is its own allocation.
			data, err := encodeProps(c.props(i))
			if err != nil {
				t.Fatal(err)
			}
			props, err := decodeProps(data)
			if err != nil {
				t.Fatal(err)
			}
			n := &Node{ID: NodeID(i), Props: props}
			for _, l := range c.labels {
				n.Labels = append(n.Labels, strings.Clone(l))
			}
			nc.Put(n)
			if i%5000 == 0 && nc.used() > budget*95/100 && i > 100_000 {
				break
			}
		}
		used, counted := heap()-before, nc.used()
		t.Logf("%-7s heap %5.1f MB, counted %5.1f MB (%.2f)", name, float64(used)/1e6, float64(counted)/1e6, float64(used)/float64(counted))
		if r := float64(used) / float64(counted); r > 1.15 || r < 0.75 {
			t.Errorf("%s: heap %d, counted %d", name, used, counted)
		}
		runtime.KeepAlive(nc)
	}
}

func (nc *nodeCache) used() (n int64) {
	for i := range nc.shards {
		nc.shards[i].mu.Lock()
		n += nc.shards[i].totalBytes
		nc.shards[i].mu.Unlock()
	}
	return n
}

func TestOpenInUse(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, Options{ShardCount: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir, Options{ShardCount: 1, LockTimeout: 200 * time.Millisecond}); !errors.Is(err, ErrDatabaseInUse) {
		t.Errorf("second Open: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(dir, Options{ShardCount: 1, LockTimeout: 200 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	db.Close()
}
