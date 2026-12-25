package graphdb

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
)

func backupGraph(t *testing.T, shards int) *DB {
	t.Helper()
	db, err := Open(t.TempDir(), Options{ShardCount: shards})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(db.CreateIndex("name"))
	must(db.CreateCompositeIndex("name", "n"))
	must(db.CreateUniqueConstraint("Person", "email"))
	var ids []NodeID
	for i := range 200 {
		id, err := db.AddNodeWithLabels([]string{"Person"}, Props{"name": fmt.Sprint("p", i%20), "n": i, "email": fmt.Sprint(i, "@x")})
		must(err)
		ids = append(ids, id)
	}
	for i, id := range ids {
		_, err := db.AddEdge(id, ids[(i*7+1)%len(ids)], "KNOWS", Props{"w": i})
		must(err)
	}
	for i := range 20 {
		_, err := db.CypherWithParams(context.Background(), "MATCH (p:Person {email: $e}) SET p.emb = vector($v)", map[string]any{"e": fmt.Sprint(i, "@x"), "v": []any{float64(i), 1.0, 0.5}})
		must(err)
	}
	return db
}

func backupBytes(t *testing.T, db *DB) ([]byte, BackupInfo) {
	t.Helper()
	var b bytes.Buffer
	info, err := db.Backup(context.Background(), &b)
	if err != nil {
		t.Fatal(err)
	}
	return b.Bytes(), info
}

func restored(t *testing.T, b []byte) *DB {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "new")
	info, err := Restore(bytes.NewReader(b), dir, RestoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if left, _ := filepath.Glob(filepath.Join(dir, ".*")); len(left) > 0 {
		t.Errorf("left behind: %v", left)
	}
	db, err := Open(dir, Options{ShardCount: info.Shards})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

// contents lists every key of every bucket but the counters.
func contents(t *testing.T, db *DB) map[string]string {
	t.Helper()
	m := map[string]string{}
	for i, s := range db.shards {
		err := s.view(func(tx *bolt.Tx) error {
			return tx.ForEach(func(name []byte, b *bolt.Bucket) error {
				if bytes.Equal(name, bucketMeta) {
					return nil
				}
				m[fmt.Sprintf("%d/%s", i, name)] = ""
				return b.ForEach(func(k, v []byte) error {
					m[fmt.Sprintf("%d/%s/%x", i, name, k)] = string(v)
					return nil
				})
			})
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	return m
}

func TestBackupRestore(t *testing.T) {
	t.Parallel()
	for _, shards := range []int{1, 4} {
		t.Run(fmt.Sprint(shards), func(t *testing.T) {
			db := backupGraph(t, shards)
			b, info := backupBytes(t, db)
			if info.Nodes != 200 || info.Edges != 200 || info.Shards != shards || info.Bytes == 0 || info.RaftIndex != 0 {
				t.Fatalf("%+v", info)
			}
			if got, err := VerifyBackup(bytes.NewReader(b)); err != nil || got != info {
				t.Fatalf("%+v %v", got, err)
			}
			want := contents(t, db)
			// Later writes are not in it.
			if _, err := db.AddNode(Props{"late": true}); err != nil {
				t.Fatal(err)
			}
			re := restored(t, b)
			got := contents(t, re)
			if len(got) != len(want) {
				t.Fatalf("%d keys, want %d", len(got), len(want))
			}
			for k, v := range want {
				if g, ok := got[k]; !ok || g != v {
					t.Fatalf("%s differs", k)
				}
			}
			if !re.HasIndex("name") || len(re.ListCompositeIndexes()) != 1 || re.NodeCount() != 200 || re.EdgeCount() != 200 {
				t.Error("schema or counts lost")
			}
			res, err := re.Cypher(context.Background(), `MATCH (p:Person {email: "3@x"})-[:KNOWS]->(q) RETURN q.email, vector(p.emb) AS v`)
			if err != nil || len(res.Rows) != 1 || res.Rows[0]["q.email"] != "22@x" || res.Rows[0]["v"] == nil {
				t.Errorf("%v %v", res, err)
			}
			if _, err := re.AddNodeWithLabels([]string{"Person"}, Props{"email": "3@x"}); shards == 1 && err == nil {
				t.Error("the unique constraint is gone")
			}
		})
	}
}

func TestRestoreDoesNotReuseIDs(t *testing.T) {
	t.Parallel()
	db := backupGraph(t, 1)
	last, err := db.AddNode(Props{"x": 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.DeleteNode(last); err != nil {
		t.Fatal(err)
	}
	b, _ := backupBytes(t, db)
	if id, err := restored(t, b).AddNode(Props{}); err != nil || id <= last {
		t.Errorf("got ID %d (%v), %d was given out before", id, err, last)
	}
}

func TestDamagedBackupIsRefused(t *testing.T) {
	t.Parallel()
	db := backupGraph(t, 2)
	good, _ := backupBytes(t, db)
	unpack := func(b []byte) []byte {
		zr, err := gzip.NewReader(bytes.NewReader(b))
		if err != nil {
			return nil
		}
		raw, err := io.ReadAll(zr)
		if err != nil {
			return nil
		}
		return raw
	}
	raw := unpack(good)
	if raw == nil {
		t.Fatal("cannot unpack a good backup")
	}
	try := func(what string, b []byte) {
		t.Helper()
		if _, err := VerifyBackup(bytes.NewReader(b)); !errors.Is(err, ErrBadBackup) {
			t.Fatalf("%s: verify: %v", what, err)
		}
		dir := filepath.Join(t.TempDir(), "d")
		if _, err := Restore(bytes.NewReader(b), dir, RestoreOptions{}); !errors.Is(err, ErrBadBackup) {
			t.Fatalf("%s: restore: %v", what, err)
		}
		if _, err := os.Stat(dir); !os.IsNotExist(err) {
			t.Fatalf("%s: a failed restore left %s", what, dir)
		}
	}
	for i := range 12 {
		n := len(good) * i / 12
		try(fmt.Sprintf("cut at %d", n), good[:n])
		b := bytes.Clone(good)
		b[max(n, 10)] ^= 0x10 // bytes 4 to 9 of a gzip header say nothing about the data
		// In a run of zeros, a changed reference can point to other zeros. Then
		// the contents are the same, and only then may the backup be accepted.
		if !bytes.Equal(unpack(b), raw) {
			try(fmt.Sprintf("bit flipped at %d", max(n, 10)), b)
		}
	}
	try("one byte short", good[:len(good)-1])
	try("a text file", []byte(strings.Repeat("hello ", 100)))

	// Damage that gzip cannot see: changed before it was compressed.
	pack := func(raw []byte) []byte {
		var b bytes.Buffer
		zw := gzip.NewWriter(&b)
		zw.Write(raw)
		zw.Close()
		return b.Bytes()
	}
	raw[len(raw)/2] ^= 1
	try("damaged data", pack(raw))
	raw[len(raw)/2] ^= 1
	try("more data after the end", pack(append(bytes.Clone(raw), 0)))
	raw[7]++
	try("newer format", pack(raw))
}

func TestRestoreNeverReplacesData(t *testing.T) {
	t.Parallel()
	db := backupGraph(t, 1)
	b, _ := backupBytes(t, db)
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "shard_0000.db"), []byte("mine"), 0600)
	if _, err := Restore(bytes.NewReader(b), dir, RestoreOptions{}); err == nil || !strings.Contains(err.Error(), "not empty") {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(filepath.Join(dir, "shard_0000.db")); string(got) != "mine" {
		t.Fatal("existing file changed")
	}

	// An empty volume is fine, and an interrupted restore is not a database.
	vol := t.TempDir()
	os.Mkdir(filepath.Join(vol, "lost+found"), 0700)
	if _, err := Restore(bytes.NewReader(b), vol, RestoreOptions{}); err != nil {
		t.Fatal(err)
	}
	os.Mkdir(filepath.Join(vol, restorePrefix+"1"), 0700)
	if _, err := Open(vol, Options{}); err == nil || !strings.Contains(err.Error(), "interrupted restore") {
		t.Fatal(err)
	}
}

// Every write is in a backup completely or not at all, also when it changes
// several shards.
func TestBackupDuringWrites(t *testing.T) {
	t.Parallel()
	for _, shards := range []int{1, 4} {
		t.Run(fmt.Sprint(shards), func(t *testing.T) {
			db := backupGraph(t, shards)
			stop := make(chan struct{})
			var wg sync.WaitGroup
			for w := range 6 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := 0; ; i++ {
						select {
						case <-stop:
							return
						default:
						}
						if w%2 == 0 {
							if _, err := db.AddEdge(NodeID(1+i%200), NodeID(1+(i*13+w)%200), "W", nil); err != nil {
								t.Error(err)
								return
							}
							continue
						}
						tx, err := db.Begin()
						if err != nil {
							t.Error(err)
							return
						}
						// With several shards, two transactions that lock them in a
						// different order would wait for each other.
						a, _ := tx.AddNode(Props{"pair": fmt.Sprint(w, "-", i)})
						if shards == 1 {
							tx.AddNode(Props{"pair": fmt.Sprint(w, "-", i)})
						}
						_ = a
						if err := tx.Commit(); err != nil {
							t.Error(err)
							return
						}
					}
				}()
			}
			for range 5 {
				time.Sleep(30 * time.Millisecond)
				b, _ := backupBytes(t, db)
				re := restored(t, b) // checks the counts too
				all := contents(t, re)
				out, in, pairs := 0, 0, map[any]int{}
				for k := range all {
					switch {
					case strings.Contains(k, "/"+string(bucketAdjOut)+"/"):
						out++
					case strings.Contains(k, "/"+string(bucketAdjIn)+"/"):
						in++
					}
				}
				if uint64(out) != re.EdgeCount() || out != in {
					t.Fatalf("%d edges, %d outgoing, %d incoming", re.EdgeCount(), out, in)
				}
				if shards == 1 {
					re.ForEachNode(func(n *Node) error {
						if p := n.Props["pair"]; p != nil {
							pairs[p]++
						}
						return nil
					})
					for p, n := range pairs {
						if n != 2 {
							t.Fatalf("half of transaction %v", p)
						}
					}
				}
			}
			close(stop)
			wg.Wait()
		})
	}
}

// addNoise adds data that does not compress, so a backup is written in
// several parts.
func addNoise(t *testing.T, db *DB) {
	t.Helper()
	r := rand.New(rand.NewSource(1))
	for range 40 {
		b := make([]byte, 50_000)
		r.Read(b)
		if _, err := db.AddNode(Props{"noise": hex.EncodeToString(b)}); err != nil {
			t.Fatal(err)
		}
	}
}

// slowWriter hands control to the test after the first write.
type slowWriter struct {
	bytes.Buffer
	started chan struct{}
	resume  chan struct{}
	once    sync.Once
}

func (s *slowWriter) Write(p []byte) (int, error) {
	s.once.Do(func() { close(s.started); <-s.resume })
	return s.Buffer.Write(p)
}

// A client that reads slowly holds up neither writes nor a compaction, and a
// compaction that replaces the file does not harm the backup.
func TestBackupToSlowClient(t *testing.T) {
	t.Parallel()
	db := backupGraph(t, 1)
	addNoise(t, db)
	want := contents(t, db)
	w := &slowWriter{started: make(chan struct{}), resume: make(chan struct{})}
	done := make(chan error, 1)
	go func() { _, err := db.Backup(context.Background(), w); done <- err }()
	<-w.started
	big := strings.Repeat("x", 100_000)
	start := time.Now()
	for i := range 300 { // 30 MB: the file grows and is mapped again
		if _, err := db.AddNode(Props{"b": big, "i": i}); err != nil {
			t.Fatal(err)
		}
	}
	if d := time.Since(start); d > 20*time.Second {
		t.Errorf("writes took %v", d)
	}
	compacted := make(chan error, 1)
	go func() { _, err := db.Compact(); compacted <- err }()
	old := db.shards[0].bdb()
	for deadline := time.Now().Add(20 * time.Second); db.shards[0].bdb() == old; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the backup holds up the compaction")
		}
	}
	if _, err := db.AddNode(Props{"after": 1}); err != nil {
		t.Fatal(err)
	}
	close(w.resume)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := <-compacted; err != nil {
		t.Fatal(err)
	}
	got := contents(t, restored(t, w.Bytes()))
	if len(got) != len(want) {
		t.Fatalf("%d keys, want %d", len(got), len(want))
	}
}

func TestBackupEnds(t *testing.T) {
	t.Parallel()
	db := backupGraph(t, 1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	path := filepath.Join(t.TempDir(), "b")
	if _, err := db.BackupToFile(ctx, path); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if m, _ := filepath.Glob(path + "*"); len(m) != 0 {
		t.Fatalf("left %v", m)
	}

	info, err := db.BackupToFile(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	if st, _ := os.Stat(path); st.Mode().Perm() != 0600 {
		t.Errorf("mode %v", st.Mode())
	}
	f, _ := os.Open(path)
	defer f.Close()
	if got, err := VerifyBackup(f); err != nil || got != info {
		t.Fatal(got, err)
	}
	if _, err := db.BackupToFile(context.Background(), path); err == nil {
		t.Fatal("replaced an existing backup")
	}

	// Closing the database ends a running backup.
	addNoise(t, db)
	w := &slowWriter{started: make(chan struct{}), resume: make(chan struct{})}
	done := make(chan error, 1)
	go func() { _, err := db.Backup(context.Background(), w); done <- err }()
	<-w.started
	closed := make(chan error, 1)
	go func() { closed <- db.Close() }()
	for !db.isClosed() {
		time.Sleep(time.Millisecond)
	}
	close(w.resume)
	if err := <-done; err == nil {
		t.Fatal("no error, but the backup is incomplete")
	}
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	if _, err := db.Backup(context.Background(), io.Discard); err == nil {
		t.Fatal("backup of a closed database")
	}
}
