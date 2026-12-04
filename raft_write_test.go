package graphdb

import (
	"context"
	"errors"
	"sync"
	"testing"
)

// localLog is an in-process stand-in for Raft: every proposal is appended to
// a log and applied, in order, to the leader and to each replica.
type localLog struct {
	mu       sync.Mutex
	leader   *DB
	replicas []*DB
	entries  []RaftEntry
}

func (l *localLog) Propose(_ context.Context, cmd []byte, _ WriteDurability) (RaftResult, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	e := RaftEntry{Index: uint64(len(l.entries) + 1), Data: cmd}
	l.entries = append(l.entries, e)
	res := l.leader.ApplyRaftBatch([]RaftEntry{e})[0]
	for _, r := range l.replicas {
		r.ApplyRaftBatch([]RaftEntry{e})
	}
	return res, res.Err
}

func raftPair(t *testing.T) (*DB, *DB, *localLog) {
	t.Helper()
	leader, replica := fsmOpen(t, ""), fsmOpen(t, "")
	t.Cleanup(func() { leader.Close(); replica.Close() })
	l := &localLog{leader: leader, replicas: []*DB{replica}}
	if err := leader.SetRaftProposer(l); err != nil {
		t.Fatal(err)
	}
	return leader, replica, l
}

func TestRaftWrite_PublicAPIReplicatesIdentically(t *testing.T) {
	db, replica, _ := raftPair(t)

	if err := db.CreateUniqueConstraint("User", "email"); err != nil {
		t.Fatal(err)
	}
	if err := db.CreateIndex("city"); err != nil {
		t.Fatal(err)
	}
	alice, err := db.AddNodeWithLabels([]string{"User"}, Props{"email": "a@x", "city": "ist"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.AddNodeWithLabels([]string{"User"}, Props{"email": "a@x"}); !errors.Is(err, ErrUniqueConstraintViolation) {
		t.Fatalf("duplicate email: got %v", err)
	}
	bob, _ := db.AddNode(Props{"name": "bob", "city": "ank"})
	if _, err := db.AddEdge(alice, bob, "KNOWS", Props{"since": 2020}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.AddEdge(alice, 999999, "KNOWS", nil); !errors.Is(err, ErrNotFound) {
		t.Fatalf("edge to missing node: got %v", err)
	}
	if err := db.UpdateNode(bob, Props{"city": "izm"}); err != nil {
		t.Fatal(err)
	}
	if err := db.AddLabel(bob, "Admin"); err != nil {
		t.Fatal(err)
	}
	batch, err := db.AddNodeBatch([]Props{{"i": 1}, {"i": 2}, {"i": 3}})
	if err != nil || len(batch) != 3 {
		t.Fatalf("batch: %v %v", batch, err)
	}
	if _, err := db.AddEdgeBatch([]Edge{{From: batch[0], To: batch[1], Label: "N"}, {From: batch[1], To: batch[2], Label: "N"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Cypher(context.Background(), `CREATE (n:Person {name: "carol", city: "ist"})`); err != nil {
		t.Fatal(err)
	}
	if err := db.DeleteNode(batch[1]); err != nil { // cascades both N edges
		t.Fatal(err)
	}

	// Leader reads its own writes.
	if n, _ := db.FindByProperty("city", "izm"); len(n) != 1 {
		t.Fatalf("index lookup after update: %d nodes", len(n))
	}
	if db.EdgeCount() != 1 || db.NodeCount() != 5 {
		t.Fatalf("counts: %d nodes %d edges, want 5 / 1", db.NodeCount(), db.EdgeCount())
	}
	if _, err := db.Begin(); !errors.Is(err, ErrTxUnsupportedInRaftMode) {
		t.Fatalf("Begin in raft mode: %v", err)
	}

	// The replica applied the same log: identical bytes.
	_, a, _ := db.StateChecksum()
	_, b, _ := replica.StateChecksum()
	if a != b {
		t.Fatal("leader and replica diverged")
	}
	if replica.NodeCount() != 5 || replica.EdgeCount() != 1 {
		t.Fatalf("replica counts: %d / %d", replica.NodeCount(), replica.EdgeCount())
	}
}

// IDs come from reserved blocks: unique across concurrent writers, and one
// reservation serves many writes.
func TestRaftWrite_ConcurrentIDsUnique(t *testing.T) {
	db, replica, l := raftPair(t)
	var wg sync.WaitGroup
	ids := make(chan NodeID, 2000)
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 250; i++ {
				id, err := db.AddNode(Props{"i": i})
				if err != nil {
					t.Error(err)
					return
				}
				ids <- id
			}
		}()
	}
	wg.Wait()
	close(ids)
	seen := map[NodeID]bool{}
	for id := range ids {
		if seen[id] {
			t.Fatalf("duplicate node ID %d", id)
		}
		seen[id] = true
	}
	if len(seen) != 2000 || db.NodeCount() != 2000 || replica.NodeCount() != 2000 {
		t.Fatalf("got %d ids, leader %d, replica %d", len(seen), db.NodeCount(), replica.NodeCount())
	}
	reservations := 0
	for _, e := range l.entries {
		cmd, _ := decodeRaftCommand(e.Data)
		if cmd.Ops[0].Type == OpReserveIDs {
			reservations++
		}
	}
	if reservations > 2 {
		t.Fatalf("%d reservations for 2000 IDs, want ≤ 2", reservations)
	}
}

// Writer forwards the context durability to the proposer.
func TestRaftWrite_WriterPassesDurability(t *testing.T) {
	db := fsmOpen(t, "")
	defer db.Close()
	rec := &recordingProposer{inner: &localLog{leader: db}}
	db.SetRaftProposer(rec)
	ctx := WithWriteDurability(context.Background(), DurabilityAsync)
	if _, err := db.Writer(ctx).AddNode(Props{"a": 1}); err != nil {
		t.Fatal(err)
	}
	// First proposal is the ID reservation (always majority), then the write.
	if len(rec.got) != 2 || rec.got[0] != DurabilityMajority || rec.got[1] != DurabilityAsync {
		t.Fatalf("durabilities = %v", rec.got)
	}
}

type recordingProposer struct {
	inner RaftProposer
	got   []WriteDurability
}

func (r *recordingProposer) Propose(ctx context.Context, cmd []byte, d WriteDurability) (RaftResult, error) {
	r.got = append(r.got, d)
	return r.inner.Propose(ctx, cmd, d)
}

func TestRaftWrite_RequiresSingleShardNoWAL(t *testing.T) {
	multi, err := Open(t.TempDir(), Options{ShardCount: 2, NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer multi.Close()
	if err := multi.SetRaftProposer(&localLog{leader: multi}); err == nil {
		t.Fatal("multi-shard database accepted raft mode")
	}
	walDB := regOpen(t, "leader", true, 1)
	if err := walDB.SetRaftProposer(&localLog{leader: walDB}); err == nil {
		t.Fatal("WAL database accepted raft mode")
	}
}
