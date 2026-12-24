package bbolt

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	berrors "github.com/mstrYoda/goraphdb/internal/bbolt/errors"
)

// ---------------------------------------------------------------------------
// Power loss simulation. The hook records every file operation. A crash state
// at some moment keeps, per file, all writes made before the last completed
// sync and an arbitrary subset of the later ones, possibly torn at 512 bytes.
// ---------------------------------------------------------------------------

type ioEvent struct {
	op   string // see ioHook; "ack" marks a commit that returned to its caller
	path string
	off  int64
	b    []byte
	n    int // ack: transaction number
}

type recorder struct {
	mu     sync.Mutex
	events []ioEvent
}

func (r *recorder) add(e ioEvent) {
	r.mu.Lock()
	r.events = append(r.events, e)
	r.mu.Unlock()
}

// record installs the hook for the test. The database itself must be opened
// after it.
func record(t *testing.T) *recorder {
	r := &recorder{}
	setHook(t, func(op, path string, off int64, b []byte) error {
		r.add(ioEvent{op: op, path: path, off: off, b: bytes.Clone(b)})
		return skipSyncs(op, path, off, b)
	})
	return r
}

// skipSyncs is a hook that makes tests fast; the simulation does not need
// real syncs.
func skipSyncs(op, _ string, _ int64, _ []byte) error {
	if op == "sync" || op == "syncdir" {
		return errSkipSync
	}
	return nil
}

func setHook(t *testing.T, h func(op, path string, off int64, b []byte) error) {
	ioHook = h
	t.Cleanup(func() { ioHook = nil })
}

// crash builds the disk after a power loss that follows events, on top of the
// synced files in base. lose is the chance that an unsynced write is lost.
func crash(base map[string][]byte, events []ioEvent, rng *rand.Rand, lose float64) map[string][]byte {
	// The last sync that completed for each file covers what precedes its
	// start.
	durable := map[string]int{}
	started := map[string][]int{}
	for i, e := range events {
		switch e.op {
		case "sync":
			started[e.path] = append(started[e.path], i)
		case "synced":
			// Syncs of one file never overlap in a way that matters: take
			// the oldest one still open.
			durable[e.path] = started[e.path][0]
			started[e.path] = started[e.path][1:]
		}
	}
	lastDirSync := -1
	for i, e := range events {
		if e.op == "syncdir" && i+1 < len(events) { // completed: something followed
			lastDirSync = i
		}
	}

	disk := map[string][]byte{}
	for p, b := range base {
		disk[p] = bytes.Clone(b)
	}
	for i, e := range events {
		last, ok := durable[e.path]
		safe := ok && i < last
		switch e.op {
		case "write":
			b := e.b
			if !safe && rng.Float64() < lose {
				if rng.IntN(3) > 0 || len(b) <= 512 {
					continue
				}
				// Torn: keep some sectors only.
				f := disk[e.path]
				for o := 0; o < len(b); o += 512 {
					if rng.IntN(2) == 0 {
						f = put(f, b[o:min(o+512, len(b))], e.off+int64(o))
					}
				}
				disk[e.path] = f
				continue
			}
			disk[e.path] = put(disk[e.path], b, e.off)
		case "truncate":
			if safe || rng.Float64() >= lose {
				f := disk[e.path]
				if int64(len(f)) < e.off {
					f = append(f, make([]byte, e.off-int64(len(f)))...)
				}
				disk[e.path] = f[:e.off]
			}
		case "remove":
			if i < lastDirSync || rng.Float64() >= lose {
				delete(disk, e.path)
			}
		}
	}
	return disk
}

func put(f, b []byte, off int64) []byte {
	if need := off + int64(len(b)); int64(len(f)) < need {
		f = append(f, make([]byte, need-int64(len(f)))...)
	}
	copy(f[off:], b)
	return f
}

func readDisk(t *testing.T, dir string) map[string][]byte {
	t.Helper()
	disk := map[string][]byte{}
	names, _ := filepath.Glob(filepath.Join(dir, "*"))
	for _, p := range names {
		b, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		disk[p] = b
	}
	return disk
}

func writeDisk(t *testing.T, dir string, disk map[string][]byte) {
	t.Helper()
	names, _ := filepath.Glob(filepath.Join(dir, "*"))
	for _, p := range names {
		os.Remove(p)
	}
	for p, b := range disk {
		if err := os.WriteFile(filepath.Join(dir, filepath.Base(p)), b, 0600); err != nil {
			t.Fatal(err)
		}
	}
}

// ---------------------------------------------------------------------------
// Workload with a model: transaction n leaves the state models[n].
// ---------------------------------------------------------------------------

var bucketName = []byte("b")

type workload struct {
	rng    *rand.Rand
	models []map[string]string
}

func newWorkload(seed uint64) *workload {
	return &workload{rng: rand.New(rand.NewPCG(seed, 1)), models: []map[string]string{{}}}
}

func (w *workload) update(db *DB, puts, valueSize int) error {
	n := len(w.models)
	m := maps.Clone(w.models[n-1])
	err := db.Update(func(tx *Tx) error {
		b, err := tx.CreateBucketIfNotExists(bucketName)
		if err != nil {
			return err
		}
		for i := 0; i < puts; i++ {
			k := fmt.Sprintf("k%04d", w.rng.IntN(600))
			if w.rng.IntN(4) == 0 {
				delete(m, k)
				if err := b.Delete([]byte(k)); err != nil {
					return err
				}
				continue
			}
			v := strings.Repeat(string(rune('a'+w.rng.IntN(26))), 1+w.rng.IntN(valueSize))
			m[k] = v
			if err := b.Put([]byte(k), []byte(v)); err != nil {
				return err
			}
		}
		m["last"] = fmt.Sprint(n)
		return b.Put([]byte("last"), []byte(m["last"]))
	})
	if err == nil {
		w.models = append(w.models, m)
	}
	return err
}

// verify checks the file structure and that the content is exactly one of the
// models from lo to hi. It returns which one.
func (w *workload) verify(db *DB, lo, hi int) (n int, err error) {
	err = db.View(func(tx *Tx) error {
		var first error
		for e := range tx.Check() {
			if first == nil {
				first = e
			}
		}
		if first != nil {
			return first
		}
		got := map[string]string{}
		if b := tx.Bucket(bucketName); b != nil {
			if err := b.ForEach(func(k, v []byte) error { got[string(k)] = string(v); return nil }); err != nil {
				return err
			}
			if _, err := fmt.Sscan(got["last"], &n); err != nil {
				return err
			}
		}
		if n < lo || n > hi {
			return fmt.Errorf("recovered transaction %d, want %d to %d", n, lo, hi)
		}
		if !maps.Equal(got, w.models[n]) {
			return fmt.Errorf("content differs from transaction %d", n)
		}
		return nil
	})
	return n, err
}

func openLogged(t *testing.T, path string, logSize int) *DB {
	t.Helper()
	db, err := Open(path, 0600, &Options{PageLog: true, PageLogSize: logSize, NoFreelistSync: true, FreelistType: FreelistMapType, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	return db
}

func skipUnsupported(t *testing.T) {
	if !pageLogSupported {
		t.Skip("page log not supported on this platform")
	}
}

// TestPageLogPowerLoss cuts the power at every file operation of a workload
// with small and large transactions, checkpoints, file growth, close and
// reopen, and also during the recovery itself.
func TestPageLogPowerLoss(t *testing.T) {
	skipUnsupported(t)
	for seed := uint64(1); seed <= 4; seed++ {
		t.Run(fmt.Sprint("seed", seed), func(t *testing.T) { testPowerLoss(t, seed) })
	}
}

func testPowerLoss(t *testing.T, seed uint64) {
	const logSize = 400 << 10
	dir, crashDir := t.TempDir(), t.TempDir()
	path := filepath.Join(dir, "a.db")

	w := newWorkload(seed)
	db, err := Open(path, 0600, nil) // starts as an ordinary bbolt file
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if err := w.update(db, 40, 300); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	base := readDisk(t, dir)

	rec := record(t)
	start := len(w.models) - 1
	rec.add(ioEvent{op: "ack", n: start})
	for session := 0; session < 2; session++ {
		db = openLogged(t, path, logSize)
		for i := 0; i < 45; i++ {
			puts, size := 1+w.rng.IntN(12), 400
			if w.rng.IntN(15) == 0 {
				puts, size = 200, 1500 // over a quarter of the log: synced directly
			}
			if err := w.update(db, puts, size); err != nil {
				t.Fatal(err)
			}
			rec.add(ioEvent{op: "ack", n: len(w.models) - 1})
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		if names, _ := filepath.Glob(filepath.Join(dir, "*-log*")); len(names) != 0 {
			t.Fatalf("log files left after close: %v", names)
		}
	}
	events := rec.events
	ioHook = skipSyncs

	rng := rand.New(rand.NewPCG(seed, 2))
	acked, recovered := 0, 0
	crashPath := filepath.Join(crashDir, "a.db")
	for i := 1; i <= len(events); i++ {
		if e := events[i-1]; e.op == "ack" {
			acked = e.n
		}
		lose := []float64{0, 0.5, 1}[rng.IntN(3)]
		disk := crash(base, events[:i], rng, lose)

		// Every tenth time the power fails again during recovery.
		if rng.IntN(10) == 0 {
			writeDisk(t, crashDir, disk)
			again := record(t)
			d, err := Open(crashPath, 0600, &Options{NoFreelistSync: true})
			if err != nil {
				t.Fatalf("event %d (%s): %v", i, events[i-1].op, err)
			}
			d.Close()
			ioHook = skipSyncs
			if n := len(again.events); n > 0 {
				before := map[string][]byte{}
				for p, b := range disk {
					before[filepath.Join(crashDir, filepath.Base(p))] = b
				}
				disk = crash(before, again.events[:rng.IntN(n)+1], rng, lose)
			}
		}

		writeDisk(t, crashDir, disk)
		d, err := Open(crashPath, 0600, &Options{PageLog: i%2 == 0, PageLogSize: logSize, ReadOnly: i%7 == 0, NoFreelistSync: true})
		if err != nil {
			t.Fatalf("event %d (%s): %v", i, events[i-1].op, err)
		}
		n, err := w.verify(d, acked, acked+1)
		if err != nil {
			t.Fatalf("event %d (%s), lose %v: %v", i, events[i-1].op, lose, err)
		}
		if n > acked {
			recovered++
		}
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("%d power losses; %d kept a commit that was not yet acknowledged", len(events), recovered)
}

// ---------------------------------------------------------------------------
// Failing operations.
// ---------------------------------------------------------------------------

// TestPageLogDiskFull: a transaction that does not fit fails alone; the next
// one works.
func TestPageLogDiskFull(t *testing.T) {
	skipUnsupported(t)
	path := filepath.Join(t.TempDir(), "a.db")
	w := newWorkload(1)
	db := openLogged(t, path, 0)
	for _, suffix := range []string{"a.db", "-log0"} {
		for i := 0; i < 3; i++ {
			if err := w.update(db, 20, 300); err != nil {
				t.Fatal(err)
			}
		}
		setHook(t, func(op, p string, off int64, b []byte) error {
			if op == "write" && strings.HasSuffix(p, suffix) {
				return syscall.ENOSPC
			}
			return nil
		})
		if err := w.update(db, 20, 300); !errors.Is(err, syscall.ENOSPC) {
			t.Fatalf("%s: got %v", suffix, err)
		}
		ioHook = nil
		if err := w.update(db, 20, 300); err != nil {
			t.Fatalf("%s: commit after disk full: %v", suffix, err)
		}
	}
	last := len(w.models) - 1
	if _, err := w.verify(db, last, last); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = openLogged(t, path, 0)
	defer db.Close()
	if _, err := w.verify(db, last, last); err != nil {
		t.Fatal(err)
	}
}

// TestPageLogSyncFailure: after a failed sync no commit succeeds until the
// database is reopened, and nothing acknowledged is lost.
func TestPageLogSyncFailure(t *testing.T) {
	skipUnsupported(t)
	for _, suffix := range []string{"a.db", "-log0", "-log1"} {
		t.Run(suffix, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "a.db")
			w := newWorkload(1)
			db := openLogged(t, path, 200<<10)
			if err := w.update(db, 20, 300); err != nil {
				t.Fatal(err)
			}
			var healed atomic.Bool // the background sync may still read ioHook
			setHook(t, func(op, p string, off int64, b []byte) error {
				if op == "sync" && !healed.Load() && strings.HasSuffix(p, suffix) {
					return syscall.EIO
				}
				return nil
			})
			var err error
			for i := 0; i < 1000 && err == nil; i++ {
				err = w.update(db, 5, 300)
			}
			if !errors.Is(err, berrors.ErrPageLogFailed) || !errors.Is(err, syscall.EIO) {
				t.Fatalf("got %v", err)
			}
			healed.Store(true)
			acked := len(w.models) - 1
			if err := db.Update(func(tx *Tx) error { return nil }); !errors.Is(err, berrors.ErrPageLogFailed) {
				t.Fatalf("commit after failure: %v", err)
			}
			if _, err := w.verify(db, acked, acked); err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); !errors.Is(err, berrors.ErrPageLogFailed) {
				t.Fatalf("close: %v", err)
			}
			// The failed transaction may be on disk; accept both outcomes.
			w.models = append(w.models, nil)
			db = openLogged(t, path, 0)
			defer db.Close()
			err = db.View(func(tx *Tx) error {
				var n int
				fmt.Sscan(string(tx.Bucket(bucketName).Get([]byte("last"))), &n)
				if n != acked && n != acked+1 {
					return fmt.Errorf("recovered %d, want %d or %d", n, acked, acked+1)
				}
				for e := range tx.Check() {
					return e
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

// crashed returns a directory with a database that was not closed.
func crashed(t *testing.T, logSize, txs int) (string, *workload) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "a.db")
	w := newWorkload(3)
	db := openLogged(t, path, logSize)
	for i := 0; i < txs; i++ {
		if err := w.update(db, 10, 300); err != nil {
			t.Fatal(err)
		}
	}
	db.pageLog.wg.Wait()
	disk := readDisk(t, dir)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	writeDisk(t, dir, disk)
	return path, w
}

// TestPageLogRefusesDamage: missing or damaged logs are errors, never a
// silent loss of transactions.
func TestPageLogRefusesDamage(t *testing.T) {
	skipUnsupported(t)
	open := func(path string) error {
		db, err := Open(path, 0600, nil)
		if err == nil {
			db.Close()
		}
		return err
	}
	t.Run("missing", func(t *testing.T) {
		path, _ := crashed(t, 0, 20)
		os.Remove(path + "-log0")
		if err := open(path); !errors.Is(err, berrors.ErrPageLogMissing) {
			t.Fatalf("got %v", err)
		}
	})
	t.Run("other database", func(t *testing.T) {
		path, _ := crashed(t, 0, 20)
		other, _ := crashed(t, 0, 20)
		for i := 0; i < 2; i++ {
			b, _ := os.ReadFile(segmentPath(other, i))
			os.WriteFile(segmentPath(path, i), b, 0600)
		}
		if err := open(path); !errors.Is(err, berrors.ErrPageLogMissing) {
			t.Fatalf("got %v", err)
		}
	})
	t.Run("damaged record", func(t *testing.T) {
		path, _ := crashed(t, 0, 20)
		f, err := os.OpenFile(path+"-log0", os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		f.WriteAt([]byte("damage"), segDataStart+500)
		f.Close()
		if err := open(path); !errors.Is(err, berrors.ErrPageLogCorrupt) {
			t.Fatalf("got %v", err)
		}
	})
	t.Run("leftover log of a clean file", func(t *testing.T) {
		path, w := crashed(t, 0, 20)
		logs := map[string][]byte{}
		for i := 0; i < 2; i++ {
			logs[segmentPath(path, i)], _ = os.ReadFile(segmentPath(path, i))
		}
		if err := open(path); err != nil {
			t.Fatal(err)
		}
		for p, b := range logs {
			os.WriteFile(p, b, 0600)
		}
		db := openLogged(t, path, 0)
		defer db.Close()
		if _, err := w.verify(db, 20, 20); err != nil {
			t.Fatal(err)
		}
	})
}

// TestPageLogCopies: copies made with WriteTo are ordinary files.
func TestPageLogCopies(t *testing.T) {
	skipUnsupported(t)
	dir := t.TempDir()
	db := openLogged(t, filepath.Join(dir, "a.db"), 0)
	defer db.Close()
	w := newWorkload(1)
	for i := 0; i < 10; i++ {
		if err := w.update(db, 20, 300); err != nil {
			t.Fatal(err)
		}
	}
	dst := filepath.Join(dir, "copy.db")
	if err := db.View(func(tx *Tx) error { return tx.CopyFile(dst, 0600) }); err != nil {
		t.Fatal(err)
	}
	c, err := Open(dst, 0600, &Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if c.meta().Version() != 2 || c.meta().Flags() != 0 {
		t.Fatalf("copy is marked: version %x flags %x", c.meta().Version(), c.meta().Flags())
	}
	if _, err := w.verify(c, 10, 10); err != nil {
		t.Fatal(err)
	}
}

// TestPageLogConcurrentReaders: readers always see a complete transaction
// while commits, checkpoints and remaps run. Useful with -race.
func TestPageLogConcurrentReaders(t *testing.T) {
	skipUnsupported(t)
	db := openLogged(t, filepath.Join(t.TempDir(), "a.db"), 256<<10)
	defer db.Close()
	put := func(n uint64) error {
		return db.Update(func(tx *Tx) error {
			b, err := tx.CreateBucketIfNotExists(bucketName)
			if err != nil {
				return err
			}
			v := binary.BigEndian.AppendUint64(nil, n)
			for i := 0; i < 50; i++ {
				if err := b.Put(fmt.Appendf(nil, "k%d", (i*37+int(n))%5000), bytes.Repeat(v, 20)); err != nil {
					return err
				}
				if err := b.Put(fmt.Appendf(nil, "all%d", i), v); err != nil {
					return err
				}
			}
			return nil
		})
	}
	if err := put(0); err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var prev uint64
			for {
				select {
				case <-stop:
					return
				default:
				}
				err := db.View(func(tx *Tx) error {
					b := tx.Bucket(bucketName)
					first := binary.BigEndian.Uint64(b.Get([]byte("all0")))
					if first < prev {
						return fmt.Errorf("went back from %d to %d", prev, first)
					}
					prev = first
					for i := 1; i < 50; i++ {
						if v := binary.BigEndian.Uint64(b.Get(fmt.Appendf(nil, "all%d", i))); v != first {
							return fmt.Errorf("mixed transactions %d and %d", first, v)
						}
					}
					return nil
				})
				if err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	for n := uint64(1); n <= 300; n++ {
		if err := put(n); err != nil {
			t.Fatal(err)
		}
	}
	close(stop)
	wg.Wait()
	if db.pageLog.syncedTxid() < 20 {
		t.Fatal("no checkpoint ran")
	}
}
