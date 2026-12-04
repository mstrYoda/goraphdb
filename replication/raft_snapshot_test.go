package replication

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	graphdb "github.com/mstrYoda/goraphdb"
)

// Small thresholds so that tests produce snapshots and compact the log.
var testSnaps = SnapshotConfig{Threshold: 40, Interval: 50 * time.Millisecond, TrailingLogs: 8}

func (c *raftTestCluster) writeNodes(n int, tag string) {
	c.t.Helper()
	db := c.dbs[c.leader()]
	var prev graphdb.NodeID
	for i := 0; i < n; i++ {
		id, err := db.AddNodeWithLabels([]string{"Item"}, graphdb.Props{"tag": tag, "i": i, "key": fmt.Sprintf("%s-%d", tag, i)})
		if err != nil {
			c.t.Fatal(err)
		}
		if prev != 0 {
			if _, err := db.AddEdge(prev, id, "NEXT", nil); err != nil {
				c.t.Fatal(err)
			}
		}
		prev = id
	}
}

// waitCompacted waits until node i has a snapshot and its log no longer
// starts at index 1, i.e. a node that joins now cannot be served from the
// log alone.
func (c *raftTestCluster) waitCompacted(i int) {
	c.t.Helper()
	waitFor(c.t, func() bool {
		first, _ := c.cms[i].election.logStore.FirstIndex()
		return c.cms[i].election.LatestSnapshotIndex() > 0 && first > 1
	})
}

func TestRaftSnapshot_EmptyNodeJoinsViaSnapshot(t *testing.T) {
	c := newRaftClusterWith(t, 3, false, false, testSnaps)
	li := c.leader()
	if err := c.dbs[li].CreateIndex("tag"); err != nil {
		t.Fatal(err)
	}
	if err := c.dbs[li].CreateUniqueConstraint("Item", "key"); err != nil {
		t.Fatal(err)
	}
	c.writeNodes(300, "a")
	c.waitCompacted(li)

	ni := c.addNode("")
	if err := c.cms[li].Join(context.Background(), "node4", c.addrs[ni], ""); err != nil {
		t.Fatal(err)
	}
	c.converge()
	d := c.dbs[ni]
	if d.NodeCount() != 300 || d.EdgeCount() != 299 {
		t.Fatalf("joined node: %d nodes / %d edges, want 300 / 299", d.NodeCount(), d.EdgeCount())
	}
	if n, _ := d.FindByProperty("tag", "a"); len(n) != 300 {
		t.Fatalf("joined node index: %d entries", len(n))
	}
	if !d.HasUniqueConstraint("Item", "key") {
		t.Fatal("joined node lost the unique constraint")
	}
	// It keeps up with new writes, and votes: the cluster survives losing
	// two of the original nodes' worth of quorum math (4 voters, majority 3).
	c.writeNodes(50, "b")
	c.converge()
	if d.NodeCount() != 350 {
		t.Fatalf("joined node after more writes: %d nodes", d.NodeCount())
	}
	members, _ := c.cms[li].Members()
	if len(members) != 4 {
		t.Fatalf("members: %+v", members)
	}
}

func TestRaftSnapshot_WipedFollowerRecovers(t *testing.T) {
	c := newRaftClusterWith(t, 3, false, false, testSnaps)
	li := c.leader()
	c.writeNodes(200, "a")
	c.waitCompacted(li)
	fi := (li + 1) % 3
	c.stop(fi)
	if err := os.RemoveAll(c.dirs[fi]); err != nil {
		t.Fatal(err)
	}
	c.writeNodes(50, "b")
	c.start(fi) // empty: database and Raft state gone
	c.converge()
	if c.dbs[fi].NodeCount() != 250 {
		t.Fatalf("wiped follower: %d nodes, want 250", c.dbs[fi].NodeCount())
	}
}

// A node whose database file is older than its own latest snapshot (as
// after a crash with -storage-sync nosync) restores the snapshot at start
// and replays the log after it.
func TestRaftSnapshot_StaleLocalFileIsRestored(t *testing.T) {
	c := newRaftClusterWith(t, 3, false, false, testSnaps)
	li := c.leader()
	fi := (li + 1) % 3
	c.writeNodes(20, "a")
	c.converge()

	c.stop(fi)
	shard := filepath.Join(c.dirs[fi], "shard_0000.db")
	old, err := os.ReadFile(shard)
	if err != nil {
		t.Fatal(err)
	}
	c.start(fi)
	c.writeNodes(200, "b")
	c.converge()
	staleApplied := uint64(0)
	{
		tmp := t.TempDir()
		os.WriteFile(filepath.Join(tmp, "shard_0000.db"), old, 0600)
		db, _ := graphdb.Open(tmp, graphdb.Options{ShardCount: 1, NoSync: true})
		staleApplied = db.RaftAppliedIndex()
		db.Close()
	}
	waitFor(t, func() bool {
		return c.cms[fi].election.LatestSnapshotIndex() > staleApplied
	})
	c.stop(fi)
	if err := os.WriteFile(shard, old, 0600); err != nil { // lose recent commits
		t.Fatal(err)
	}
	c.writeNodes(10, "c")
	c.start(fi)
	c.converge()
	if c.dbs[fi].NodeCount() != 230 {
		t.Fatalf("restored follower: %d nodes, want 230", c.dbs[fi].NodeCount())
	}
}

// Followers wait for entries the leader compacted: WaitApplied with an index
// covered by a snapshot returns immediately.
func TestRaftSnapshot_ReadIndexCoveredBySnapshot(t *testing.T) {
	c := newRaftClusterWith(t, 3, false, false, testSnaps)
	li := c.leader()
	c.writeNodes(150, "a")
	c.waitCompacted(li)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := c.cms[li].WaitApplied(ctx, 1); err != nil {
		t.Fatal(err)
	}
	if err := c.cms[li].ReadBarrier(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestRaftCluster_RefusesUnmigratedData(t *testing.T) {
	dir := t.TempDir()
	db, err := graphdb.Open(dir, graphdb.Options{ShardCount: 1, NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.AddNode(graphdb.Props{"x": 1})
	_, err = StartCluster(db, ClusterConfig{
		NodeID: "n1", RaftBindAddr: freeAddr(t), RaftDataDir: filepath.Join(dir, "raft"),
		Bootstrap: true, Replication: ReplicationRaft,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err == nil {
		t.Fatal("raft cluster started on data the log does not contain")
	}
}

// Full migration: a 4-shard WAL-mode database becomes a 3-node Raft cluster.
func TestRaftMigrate_ShardedWALDatabaseToCluster(t *testing.T) {
	srcDir := t.TempDir()
	src, err := graphdb.Open(srcDir, graphdb.Options{ShardCount: 4, EnableWAL: true, NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := src.CreateIndex("city"); err != nil {
		t.Fatal(err)
	}
	if err := src.CreateCompositeIndex("city", "age"); err != nil {
		t.Fatal(err)
	}
	if err := src.CreateUniqueConstraint("User", "email"); err != nil {
		t.Fatal(err)
	}
	var ids []graphdb.NodeID
	for i := 0; i < 500; i++ {
		id, err := src.AddNodeWithLabels([]string{"User"}, graphdb.Props{"email": fmt.Sprintf("u%d@x", i), "city": []string{"ist", "ank"}[i%2], "age": i % 50})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	for i := 1; i < len(ids); i++ {
		if _, err := src.AddEdge(ids[i-1], ids[i], "NEXT", graphdb.Props{"w": i}); err != nil {
			t.Fatal(err)
		}
	}
	src.Close()

	c := newRaftClusterWith(t, 0, false, false, testSnaps)
	dst := filepath.Join(c.base, "node1")
	st, err := graphdb.MigrateToRaft(srcDir, graphdb.Options{}, dst)
	if err != nil {
		t.Fatal(err)
	}
	if st.Shards != 4 || st.Nodes != 500 || st.Edges != 499 || st.Indexes != 1 || st.CompositeIndexes != 1 || st.Constraints != 1 {
		t.Fatalf("stats %+v", st)
	}
	addr := freeAddr(t)
	mdb, err := graphdb.Open(dst, graphdb.Options{ShardCount: 1, NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	err = FinishMigration(mdb, ClusterConfig{NodeID: "node1", RaftBindAddr: addr, RaftDataDir: filepath.Join(dst, "raft"),
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	mdb.Close()
	if err != nil {
		t.Fatal(err)
	}

	// node1 restarts on the migrated data (same Raft address); two empty
	// nodes join and receive it as a snapshot.
	i1 := c.addNode(dst)
	c.cms[i1].Close() // restart with the address FinishMigration bootstrapped
	c.dbs[i1].Close()
	c.addrs[i1] = addr
	c.start(i1)
	li := c.leader()
	for k := 0; k < 2; k++ {
		j := c.addNode("")
		if err := c.cms[li].Join(context.Background(), fmt.Sprintf("node%d", j+1), c.addrs[j], ""); err != nil {
			t.Fatal(err)
		}
	}
	c.converge()
	for i, d := range c.dbs {
		if d.NodeCount() != 500 || d.EdgeCount() != 499 {
			t.Fatalf("node%d: %d nodes / %d edges", i+1, d.NodeCount(), d.EdgeCount())
		}
		if n, _ := d.FindByProperty("city", "ist"); len(n) != 250 {
			t.Fatalf("node%d: city index has %d", i+1, len(n))
		}
		if len(d.ListCompositeIndexes()) != 1 {
			t.Fatalf("node%d: composite indexes %v", i+1, d.ListCompositeIndexes())
		}
	}
	// IDs keep growing above the migrated ones; the constraint holds.
	ldb := c.dbs[c.leader()]
	id, err := ldb.AddNodeWithLabels([]string{"User"}, graphdb.Props{"email": "new@x"})
	if err != nil {
		t.Fatal(err)
	}
	for _, old := range ids {
		if id == old {
			t.Fatalf("new node reused migrated ID %d", id)
		}
	}
	if _, err := ldb.AddNodeWithLabels([]string{"User"}, graphdb.Props{"email": "u7@x"}); !errors.Is(err, graphdb.ErrUniqueConstraintViolation) {
		t.Fatalf("constraint after migration: %v", err)
	}
	c.converge()
}
