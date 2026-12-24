package graphdb

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
	"github.com/vmihailenco/msgpack/v5"
)

// Regression tests for replication / HA bugs found in the 2026-12 audit.

func regOpen(t *testing.T, role string, wal bool, shards int) *DB {
	t.Helper()
	db, err := Open(t.TempDir(), Options{ShardCount: shards, EnableWAL: wal, WALNoSync: true, NoSync: true, Role: role})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

// regShip replays every leader WAL entry the follower hasn't applied yet.
func regShip(t *testing.T, leader *DB, a *Applier) {
	t.Helper()
	r, err := leader.wal.NewReader(a.AppliedLSN() + 1)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	for {
		e, err := r.Next()
		if err == io.EOF {
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := a.Apply(e); err != nil {
			t.Fatalf("apply LSN %d: %v", e.LSN, err)
		}
	}
}

func TestRegression_FollowerCacheInvalidatedByApplier(t *testing.T) {
	leader := regOpen(t, "leader", true, 1)
	follower := regOpen(t, "follower", false, 1)
	a := NewApplier(follower)

	id, _ := leader.AddNode(Props{"v": "old"})
	regShip(t, leader, a)
	if _, err := follower.GetNode(id); err != nil { // warms the cache
		t.Fatal(err)
	}

	leader.UpdateNode(id, Props{"v": "new"})
	regShip(t, leader, a)
	n, err := follower.GetNode(id)
	if err != nil || n.Props["v"] != "new" {
		t.Fatalf("stale read after UpdateNode: %v %v", n, err)
	}

	leader.SetNodeProps(id, Props{"w": "replaced"})
	regShip(t, leader, a)
	n, _ = follower.GetNode(id)
	if n.Props["w"] != "replaced" || n.Props["v"] != nil {
		t.Fatalf("stale read after SetNodeProps: %v", n.Props)
	}

	leader.DeleteNode(id)
	regShip(t, leader, a)
	if n, err := follower.GetNode(id); err == nil && n != nil {
		t.Fatalf("deleted node still readable on follower: %+v", n)
	}
}

func TestRegression_FollowerHasEdgeAfterReplication(t *testing.T) {
	for _, shards := range []int{1, 4} {
		t.Run(fmt.Sprintf("shards=%d", shards), func(t *testing.T) {
			leader := regOpen(t, "leader", true, shards)
			follower := regOpen(t, "follower", false, shards)
			a := NewApplier(follower)
			x, _ := leader.AddNode(Props{})
			y, _ := leader.AddNode(Props{}) // different shard when shards>1
			leader.AddEdge(x, y, "R", nil)
			leader.AddEdgeBatch([]Edge{{From: y, To: x, Label: "B"}})
			regShip(t, leader, a)
			for _, pair := range [][2]NodeID{{x, y}, {y, x}} {
				ok, err := follower.HasEdge(pair[0], pair[1])
				if err != nil || !ok {
					t.Fatalf("HasEdge(%d,%d)=%v,%v on follower, want true", pair[0], pair[1], ok, err)
				}
			}
		})
	}
}

func TestRegression_PromotedFollowerDoesNotReuseIDs(t *testing.T) {
	for _, shards := range []int{1, 4} {
		t.Run(fmt.Sprintf("shards=%d", shards), func(t *testing.T) {
			leader := regOpen(t, "leader", true, shards)
			follower := regOpen(t, "follower", true, shards)
			a := NewApplier(follower)

			var nodes []NodeID
			for i := 0; i < 5; i++ {
				id, _ := leader.AddNode(Props{"i": i})
				nodes = append(nodes, id)
			}
			batch, _ := leader.AddNodeBatch([]Props{{"b": 1}, {"b": 2}})
			nodes = append(nodes, batch...)
			lbl, _ := leader.AddNodeWithLabels([]string{"L"}, Props{"l": 1})
			nodes = append(nodes, lbl)
			e1, _ := leader.AddEdge(nodes[0], nodes[1], "R", nil)
			regShip(t, leader, a)

			follower.SetRole("leader") // failover
			newNode, err := follower.AddNode(Props{"name": "fresh"})
			if err != nil {
				t.Fatal(err)
			}
			for _, id := range nodes {
				if id == newNode {
					t.Fatalf("promoted follower reused node ID %d", id)
				}
			}
			newEdge, err := follower.AddEdge(nodes[2], nodes[3], "R", nil)
			if err != nil {
				t.Fatal(err)
			}
			if newEdge <= e1 {
				t.Fatalf("promoted follower reused edge ID: new=%d existing=%d", newEdge, e1)
			}
		})
	}
}

// Multi-shard: IDs are allocated from shard 0 but stored in other shards.
// After an unclean shutdown (stale persisted counters) the allocator must be
// recovered from the max ID across ALL shards.
func TestRegression_MultiShardCrashRecoveryDoesNotReuseIDs(t *testing.T) {
	dir := t.TempDir()
	opts := Options{ShardCount: 4}
	db, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	var maxID NodeID
	for i := 0; i < 7; i++ { // max ID 7 lives on shard 3, not shard 0
		id, _ := db.AddNode(Props{"i": i})
		maxID = id
	}
	db.Close()

	// Simulate a crash: persisted counters on shard 0 are stale.
	b, err := bolt.Open(filepath.Join(dir, "shard_0000.db"), 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	b.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(bucketMeta).Put(metaNextNodeID, encodeUint64(0))
	})
	b.Close()

	db, err = Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	id, err := db.AddNode(Props{"new": true})
	if err != nil {
		t.Fatal(err)
	}
	if id <= maxID {
		n, _ := db.GetNode(id)
		t.Fatalf("ID reuse after crash recovery: allocated %d (max existing %d), node now %v", id, maxID, n.Props)
	}
}

func TestRegression_CompactionDoesNotRewindIDAllocator(t *testing.T) {
	db := regOpen(t, "", false, 1)
	var ids []NodeID
	for i := 0; i < 10; i++ {
		id, _ := db.AddNode(Props{"i": i})
		ids = append(ids, id)
	}
	// Delete the highest IDs so the max stored key is below the allocator.
	db.DeleteNode(ids[9])
	db.DeleteNode(ids[8])
	if _, err := db.Compact(); err != nil {
		t.Fatal(err)
	}
	id, _ := db.AddNode(Props{})
	if id <= ids[9] {
		t.Fatalf("compaction rewound allocator: got %d, previously issued up to %d", id, ids[9])
	}
}

func TestRegression_TxReplicatedToFollower(t *testing.T) {
	leader := regOpen(t, "leader", true, 2)
	follower := regOpen(t, "follower", false, 2)
	a := NewApplier(follower)

	base, _ := leader.AddNode(Props{"name": "base"})

	tx, err := leader.Begin()
	if err != nil {
		t.Fatal(err)
	}
	n1, _ := tx.AddNode(Props{"name": "n1"})
	n2, _ := tx.AddNodeWithLabels([]string{"Person"}, Props{"name": "n2"})
	if _, err := tx.AddEdge(n1, n2, "KNOWS", Props{"w": 1}); err != nil {
		t.Fatal(err)
	}
	if err := tx.UpdateNode(base, Props{"touched": true}); err != nil {
		t.Fatal(err)
	}
	if err := tx.AddLabel(n1, "Admin"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	// Rolled back tx must not be replicated.
	tx2, _ := leader.Begin()
	ghost, _ := tx2.AddNode(Props{"name": "ghost"})
	tx2.Rollback()

	regShip(t, leader, a)

	for _, id := range []NodeID{base, n1, n2} {
		ln, _ := leader.GetNode(id)
		fn, err := follower.GetNode(id)
		if err != nil {
			t.Fatalf("node %d missing on follower: %v", id, err)
		}
		if fmt.Sprint(ln.Props) != fmt.Sprint(fn.Props) {
			t.Fatalf("node %d props differ: leader=%v follower=%v", id, ln.Props, fn.Props)
		}
	}
	if ok, _ := follower.HasEdge(n1, n2); !ok {
		t.Fatal("tx edge not replicated")
	}
	if labels, _ := follower.GetLabels(n1); len(labels) != 1 || labels[0] != "Admin" {
		t.Fatalf("tx label not replicated: %v", labels)
	}
	if _, err := follower.GetNode(ghost); err == nil {
		t.Fatal("rolled-back tx was replicated")
	}
}

func TestRegression_TxInvalidatesLeaderCache(t *testing.T) {
	db := regOpen(t, "leader", true, 1)
	id, _ := db.AddNode(Props{"v": 1})
	db.GetNode(id) // warm cache
	tx, _ := db.Begin()
	tx.UpdateNode(id, Props{"v": 2})
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	n, _ := db.GetNode(id)
	if n.Props["v"] != int8(2) && fmt.Sprint(n.Props["v"]) != "2" {
		t.Fatalf("stale cached node after tx commit: %v", n.Props)
	}
}

func TestRegression_TxRejectedOnFollower(t *testing.T) {
	follower := regOpen(t, "follower", false, 1)
	if _, err := follower.Begin(); err != ErrReadOnlyReplica {
		t.Fatalf("Begin on follower: got %v, want ErrReadOnlyReplica", err)
	}

	// Demoted between Begin and Commit.
	db := regOpen(t, "leader", true, 1)
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	id, _ := tx.AddNode(Props{"x": 1})
	db.SetRole("follower")
	if err := tx.Commit(); err != ErrReadOnlyReplica {
		t.Fatalf("Commit after demotion: got %v, want ErrReadOnlyReplica", err)
	}
	if _, err := db.GetNode(id); err == nil {
		t.Fatal("write from demoted tx reached disk")
	}
}

func TestRegression_WALTornTailDoesNotHideNewEntries(t *testing.T) {
	dir := t.TempDir()
	db, _ := Open(dir, Options{ShardCount: 1, EnableWAL: true, WALNoSync: true})
	db.AddNode(Props{"a": 1})
	db.Close()

	seg := filepath.Join(dir, "wal", "wal-0000000000.log")
	f, _ := os.OpenFile(seg, os.O_WRONLY|os.O_APPEND, 0644)
	f.Write([]byte{0, 0, 0, 50, 1, 2, 3}) // partial frame from a crash
	f.Close()

	db, err := Open(dir, Options{ShardCount: 1, EnableWAL: true, WALNoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.AddNode(Props{"b": 2})
	db.AddNode(Props{"c": 3})

	r, _ := db.wal.NewReader(1)
	defer r.Close()
	var lsns []uint64
	for {
		e, err := r.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		lsns = append(lsns, e.LSN)
	}
	if fmt.Sprint(lsns) != "[1 2 3]" {
		t.Fatalf("LSNs after torn-tail recovery = %v, want [1 2 3]", lsns)
	}
}

// A crash right after rotation leaves an empty newest segment. Recovery must
// not restart LSNs at 1.
func TestRegression_WALEmptyLastSegmentKeepsLSN(t *testing.T) {
	dir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	w, err := OpenWAL(dir, true, logger)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		w.Append(OpAddNode, []byte{0x80})
	}
	w.Close()
	os.WriteFile(filepath.Join(dir, "wal", fmt.Sprintf(walFilePattern, 1)), nil, 0644)

	w, err = OpenWAL(dir, true, logger)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	lsn, _ := w.Append(OpAddNode, []byte{0x80})
	if lsn != 4 {
		t.Fatalf("LSN after reopen with empty last segment = %d, want 4", lsn)
	}
}

func regFrame(t *testing.T, lsn uint64) []byte {
	t.Helper()
	data, err := msgpack.Marshal(&WALEntry{LSN: lsn, Op: OpAddNode, Payload: []byte{0x80}})
	if err != nil {
		t.Fatal(err)
	}
	frame := make([]byte, 4+len(data)+4)
	binary.BigEndian.PutUint32(frame, uint32(len(data)))
	copy(frame[4:], data)
	binary.BigEndian.PutUint32(frame[4+len(data):], crc32.Checksum(data, crc32Table))
	return frame
}

// The reader must not lose its frame alignment when it observes a frame the
// writer has only partially written.
func TestRegression_WALReaderResumesPartialFrame(t *testing.T) {
	dir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	w, err := OpenWAL(dir, true, logger)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()

	seg, _ := os.OpenFile(w.segmentPath(0), os.O_WRONLY|os.O_APPEND, 0644)
	defer seg.Close()
	seg.Write(regFrame(t, 1))

	r, _ := w.NewReader(1)
	defer r.Close()
	if e, err := r.Next(); err != nil || e.LSN != 1 {
		t.Fatalf("first entry: %v %v", e, err)
	}

	for _, cut := range []int{2, 9} { // split inside the header, then inside the body
		f := regFrame(t, uint64(2+cut))
		seg.Write(f[:cut])
		if _, err := r.Next(); err != io.EOF {
			t.Fatalf("cut=%d: partial frame should yield EOF, got %v", cut, err)
		}
		seg.Write(f[cut:])
		e, err := r.Next()
		if err != nil || e.LSN != uint64(2+cut) {
			t.Fatalf("cut=%d: after completing frame got %v, %v", cut, e, err)
		}
	}
}

func TestRegression_WALCloseTwice(t *testing.T) {
	w, err := OpenWAL(t.TempDir(), false, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	w.Close()
	w.Close() // must not panic
}

// Crash replay: entries after the last persisted watermark are re-applied.
// An op whose target was deleted by a later (already applied) op must not
// wedge replication.
func TestRegression_ReplayAfterCrashIsIdempotent(t *testing.T) {
	leader := regOpen(t, "leader", true, 1)
	follower := regOpen(t, "follower", false, 1)
	a := NewApplier(follower)
	id, _ := leader.AddNode(Props{})
	leader.UpdateNode(id, Props{"x": 1})
	leader.AddLabel(id, "L")
	e, _ := leader.AddEdge(id, id, "SELF", nil)
	leader.UpdateEdge(e, Props{"w": 1})
	leader.DeleteNode(id)
	regShip(t, leader, a)

	a.appliedLSN.Store(1) // crash before watermark persisted
	regShip(t, leader, a)
	if follower.NodeCount() != 0 || follower.EdgeCount() != 0 {
		t.Fatalf("counts after replay: nodes=%d edges=%d", follower.NodeCount(), follower.EdgeCount())
	}
}

// Outside the crash-replay window a missing target is real divergence and
// must still be reported.
func TestRegression_MissingTargetOutsideReplayWindowIsError(t *testing.T) {
	leader := regOpen(t, "leader", true, 1)
	follower := regOpen(t, "follower", false, 1)
	a := NewApplier(follower)
	id, _ := leader.AddNode(Props{})
	leader.UpdateNode(id, Props{"x": 1})

	r, _ := leader.wal.NewReader(2) // skip the AddNode: follower never saw it
	defer r.Close()
	entry, err := r.Next()
	if err != nil {
		t.Fatal(err)
	}
	a.replayCeiling.Store(0)
	if err := a.Apply(entry); err == nil {
		t.Fatal("UpdateNode on a node the follower never had must fail outside the replay window")
	}
}

// WAL order must equal commit order, otherwise concurrent writes to the same
// node converge to different values on leader and follower.
//
// Deterministic: writer A is paused after its commit and before its WAL
// append; writer B updates the same node meanwhile. Without commit ordering
// B commits AND logs first, so the WAL says (B, A) while bbolt says (A, B).
func TestRegression_ConcurrentWritesReplicateInCommitOrder(t *testing.T) {
	leader := regOpen(t, "leader", true, 1)
	follower := regOpen(t, "follower", false, 1)
	a := NewApplier(follower)
	id, _ := leader.AddNode(Props{"v": "init"})

	bDone := make(chan struct{})
	var paused atomic.Bool
	testHookBeforeWALAppend = func(op OpType) {
		if op == OpUpdateNode && paused.CompareAndSwap(false, true) {
			// Writer A: give writer B a chance to commit and log first.
			select {
			case <-bDone:
			case <-time.After(300 * time.Millisecond):
			}
		}
	}
	defer func() { testHookBeforeWALAppend = nil }()

	aDone := make(chan struct{})
	go func() {
		defer close(aDone)
		leader.UpdateNode(id, Props{"v": "A"})
	}()
	for !paused.Load() {
		time.Sleep(time.Millisecond)
	}
	go func() {
		defer close(bDone)
		leader.UpdateNode(id, Props{"v": "B"})
	}()
	<-aDone
	<-bDone

	regShip(t, leader, a)
	ln, _ := leader.GetNode(id)
	fn, _ := follower.GetNode(id)
	if ln.Props["v"] != fn.Props["v"] {
		t.Fatalf("diverged: leader v=%v, follower v=%v (WAL order != commit order)", ln.Props["v"], fn.Props["v"])
	}
}

// Randomized companion: many writers, many op types, same nodes.
func TestRegression_ConcurrentWritesConverge(t *testing.T) {
	leader := regOpen(t, "leader", true, 2)
	follower := regOpen(t, "follower", false, 2)
	a := NewApplier(follower)

	const nodes, writers, perWriter = 4, 16, 100
	var ids []NodeID
	for i := 0; i < nodes; i++ {
		id, _ := leader.AddNode(Props{"v": -1})
		ids = append(ids, id)
	}
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				id := ids[(w+i)%nodes]
				switch i % 3 {
				case 0:
					leader.UpdateNode(id, Props{"v": w*1000 + i})
				case 1:
					leader.SetNodeProps(id, Props{"v": w*1000 + i, "set": true})
				default:
					leader.AddLabel(id, fmt.Sprintf("L%d", w%4))
				}
			}
		}(w)
	}
	wg.Wait()
	regShip(t, leader, a)
	for _, id := range ids {
		ln, _ := leader.GetNode(id)
		fn, _ := follower.GetNode(id)
		if fmt.Sprint(ln.Props, ln.Labels) != fmt.Sprint(fn.Props, fn.Labels) {
			t.Fatalf("node %d diverged: leader=%v %v follower=%v %v", id, ln.Props, ln.Labels, fn.Props, fn.Labels)
		}
	}
}

// A follower that switches leaders must keep a separate watermark per leader
// WAL, and resume (not restart at 1) when it returns to a previous leader.
func TestRegression_AppliedWatermarkPerSource(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, Options{ShardCount: 1, Role: "follower"})
	if err != nil {
		t.Fatal(err)
	}
	a := NewApplier(db)
	a.SwitchSource("A")
	a.SetAppliedLSN(700)
	a.SwitchSource("B")
	if got := a.AppliedLSN(); got != 0 {
		t.Fatalf("new source B starts at %d, want 0", got)
	}
	a.SetAppliedLSN(42)
	a.SwitchSource("A")
	if got := a.AppliedLSN(); got != 700 {
		t.Fatalf("back on A: applied=%d, want 700", got)
	}
	a.PersistAppliedLSN()
	db.Close()

	db, _ = Open(dir, Options{ShardCount: 1, Role: "follower"})
	defer db.Close()
	a = NewApplier(db)
	a.SwitchSource("B")
	if got := a.AppliedLSN(); got != 42 {
		t.Fatalf("after restart B: applied=%d, want 42", got)
	}
	a.SwitchSource("A")
	if got := a.AppliedLSN(); got != 700 {
		t.Fatalf("after restart A: applied=%d, want 700", got)
	}
}

// Writes acknowledged while compaction runs must not be lost by the swap.
func TestRegression_CompactionDoesNotLoseConcurrentWrites(t *testing.T) {
	for _, wal := range []bool{false, true} {
		t.Run(fmt.Sprintf("wal=%v", wal), func(t *testing.T) {
			db := regOpen(t, "leader", wal, 2)
			stop := make(chan struct{})
			acked := make(chan NodeID, 100000)
			errs := make(chan error, 16)
			done := make(chan struct{})
			for w := 0; w < 8; w++ {
				go func() {
					defer func() { done <- struct{}{} }()
					for {
						select {
						case <-stop:
							return
						default:
						}
						id, err := db.AddNode(Props{"x": 1})
						if err != nil {
							errs <- err
							return
						}
						acked <- id
					}
				}()
			}
			for i := 0; i < 10; i++ {
				if _, err := db.Compact(); err != nil {
					t.Fatal(err)
				}
			}
			close(stop)
			for w := 0; w < 8; w++ {
				<-done
			}
			close(acked)
			select {
			case err := <-errs:
				t.Fatalf("write failed during compaction: %v", err)
			default:
			}
			lost := 0
			total := 0
			for id := range acked {
				total++
				if ok, _ := db.NodeExists(id); !ok {
					lost++
				}
			}
			if lost > 0 {
				t.Fatalf("%d of %d acknowledged writes lost by compaction", lost, total)
			}
		})
	}
}

func TestRegression_CompactionKeepsBoltOptions(t *testing.T) {
	db := regOpen(t, "", false, 1)
	if !db.shards[0].bdb().NoSync {
		t.Skip("default options are not NoSync")
	}
	db.AddNode(Props{})
	if _, err := db.Compact(); err != nil {
		t.Fatal(err)
	}
	if !db.shards[0].bdb().NoSync {
		t.Fatal("compaction reopened the shard without NoSync (every commit now fsyncs)")
	}
}

func TestRegression_OpenDoesNotMutateBoltDefaults(t *testing.T) {
	before := *bolt.DefaultOptions
	db := regOpen(t, "", false, 1)
	_ = db
	if bolt.DefaultOptions.NoSync != before.NoSync || bolt.DefaultOptions.ReadOnly != before.ReadOnly {
		t.Fatal("Open mutated the shared bolt.DefaultOptions")
	}
	*bolt.DefaultOptions = before
}

// A failed append must hand its LSN back; a consumed-but-unwritten LSN is a
// permanent gap that followers (correctly) refuse to skip.
func TestRegression_WALAppendFailureDoesNotLeaveLSNGap(t *testing.T) {
	dir := t.TempDir()
	w, err := OpenWAL(dir, true, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	w.Append(OpAddNode, []byte{0x80}) // LSN 1

	w.mu.Lock()
	w.currentSeg.Close() // force the next write to fail
	w.mu.Unlock()
	if _, err := w.Append(OpAddNode, []byte{0x80}); err == nil {
		t.Fatal("expected append failure")
	}

	w.mu.Lock()
	f, _ := os.OpenFile(w.segmentPath(w.currentSegN), os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0644)
	w.currentSeg = f
	w.mu.Unlock()
	lsn, err := w.Append(OpAddNode, []byte{0x80})
	if err != nil {
		t.Fatal(err)
	}
	if lsn != 2 {
		t.Fatalf("LSN after failed append = %d, want 2 (no gap)", lsn)
	}
}
