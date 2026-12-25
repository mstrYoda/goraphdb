package replication

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	graphdb "github.com/mstrYoda/goraphdb"
	"github.com/mstrYoda/goraphdb/server"
)

// raftTestCluster runs N nodes in Raft replication mode in-process.
type raftTestCluster struct {
	t     *testing.T
	dirs  []string
	addrs []string
	dbs   []*graphdb.DB
	cms   []*ClusterManager
	fsync bool

	// Optional HTTP API per node (newRaftTestClusterHTTP).
	httpAddrs []string
	srvs      []*http.Server

	snaps  SnapshotConfig // Raft snapshot tuning for every node
	joiner []bool         // started without bootstrap (added with Join)
	secure *clusterSecurity
	base   string
}

// addNode adds a node that starts without bootstrapping (it must be added
// with Join). dir "" means a new empty directory. Returns its index.
func (c *raftTestCluster) addNode(dir string) int {
	i := len(c.dirs)
	if dir == "" {
		dir = filepath.Join(c.base, fmt.Sprintf("node%d", i+1))
	}
	c.dirs = append(c.dirs, dir)
	c.addrs = append(c.addrs, freeAddr(c.t))
	if c.httpAddrs != nil {
		c.httpAddrs = append(c.httpAddrs, freeAddr(c.t))
		c.srvs = append(c.srvs, nil)
	}
	c.joiner = append(c.joiner, true)
	c.dbs = append(c.dbs, nil)
	c.cms = append(c.cms, nil)
	c.start(i)
	return i
}

var givenAddrs sync.Map

// freeAddr returns an address nobody listens on and no other call returned:
// the system may offer a port again as soon as it is closed.
func freeAddr(t *testing.T) string {
	t.Helper()
	for {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addr := l.Addr().String()
		l.Close()
		if _, dup := givenAddrs.LoadOrStore(addr, true); !dup {
			return addr
		}
	}
}

func newRaftTestCluster(t *testing.T, n int) *raftTestCluster {
	return newRaftTestClusterSync(t, n, false)
}

func newRaftTestClusterSync(t *testing.T, n int, fsync bool) *raftTestCluster {
	return newRaftCluster(t, n, fsync, false)
}

// newRaftTestClusterHTTP also serves each node's HTTP API (server package).
func newRaftTestClusterHTTP(t *testing.T, n int) *raftTestCluster {
	return newRaftCluster(t, n, false, true)
}

func newRaftCluster(t *testing.T, n int, fsync, withHTTP bool) *raftTestCluster {
	return newRaftClusterWith(t, n, fsync, withHTTP, SnapshotConfig{})
}

func newRaftClusterWith(t *testing.T, n int, fsync, withHTTP bool, snaps SnapshotConfig) *raftTestCluster {
	return newRaftClusterSecure(t, n, fsync, withHTTP, snaps, nil)
}

func newRaftClusterSecure(t *testing.T, n int, fsync, withHTTP bool, snaps SnapshotConfig, sec *clusterSecurity) *raftTestCluster {
	c := &raftTestCluster{secure: sec, t: t, dbs: make([]*graphdb.DB, n), cms: make([]*ClusterManager, n), fsync: fsync,
		snaps: snaps, joiner: make([]bool, n)}
	base := t.TempDir()
	c.base = base
	for i := 0; i < n; i++ {
		c.dirs = append(c.dirs, filepath.Join(base, fmt.Sprintf("node%d", i+1)))
		c.addrs = append(c.addrs, freeAddr(t))
		if withHTTP {
			c.httpAddrs = append(c.httpAddrs, freeAddr(t))
		}
	}
	if withHTTP {
		c.srvs = make([]*http.Server, n)
	}
	for i := 0; i < n; i++ {
		c.start(i)
	}
	t.Cleanup(func() {
		for i := range c.cms {
			c.stop(i)
		}
	})
	return c
}

func (c *raftTestCluster) start(i int) {
	c.t.Helper()
	db, err := graphdb.Open(c.dirs[i], graphdb.Options{ShardCount: 1, NoSync: !c.fsync})
	if err != nil {
		c.t.Fatal(err)
	}
	var peers []ClusterPeer
	for j := range c.addrs {
		if j != i && !c.joiner[j] && !c.joiner[i] {
			peers = append(peers, ClusterPeer{ID: fmt.Sprintf("node%d", j+1), RaftAddr: c.addrs[j], HTTPAddr: c.httpURL(j)})
		}
	}
	cm, err := StartCluster(db, ClusterConfig{
		Snapshots:    c.snaps,
		HTTPAddr:     c.httpURL(i),
		NodeID:       fmt.Sprintf("node%d", i+1),
		RaftBindAddr: c.addrs[i],
		RaftDataDir:  filepath.Join(c.dirs[i], "raft"),
		Bootstrap:    !c.joiner[i],
		Peers:        peers,
		Replication:  ReplicationRaft,
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
		ClusterTLS:   c.secure.tlsConfig(),
		NodeToken:    c.secure.nodeToken(),
	})
	if err != nil {
		db.Close()
		c.t.Fatal(err)
	}
	c.dbs[i], c.cms[i] = db, cm
	if c.srvs != nil {
		srv := server.New(db, "")
		srv.SetRouter(cm.Router())
		srv.SetCluster(cm)
		c.secure.apply(srv)
		l, err := net.Listen("tcp", c.httpAddrs[i])
		if err != nil {
			c.t.Fatal(err)
		}
		hs := &http.Server{Handler: srv}
		go hs.Serve(l)
		c.srvs[i] = hs
	}
}

func (c *raftTestCluster) httpURL(i int) string {
	if c.httpAddrs == nil {
		return ""
	}
	return "http://" + c.httpAddrs[i]
}

func (c *raftTestCluster) stop(i int) {
	if c.srvs != nil && c.srvs[i] != nil {
		c.srvs[i].Close()
		c.srvs[i] = nil
	}
	if c.cms[i] != nil {
		c.cms[i].Close()
		c.cms[i] = nil
	}
	if c.dbs[i] != nil {
		c.dbs[i].Close()
		c.dbs[i] = nil
	}
}

// leader waits for a node that is Raft leader and accepts writes.
func (c *raftTestCluster) leader() int {
	c.t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		for i, cm := range c.cms {
			if cm != nil && cm.IsLeader() && c.dbs[i].Role() == "leader" {
				return i
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	c.t.Fatal("no leader elected")
	return -1
}

// converge waits until every running node applied everything committed so
// far and then requires identical applied indexes and state checksums.
func (c *raftTestCluster) converge() string {
	c.t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		var target uint64
		for _, cm := range c.cms {
			if cm != nil {
				if _, commit := cm.RaftAppliedIndex(); commit > target {
					target = commit
				}
			}
		}
		ok := true
		for _, cm := range c.cms {
			if cm == nil {
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			if err := cm.WaitApplied(ctx, target); err != nil {
				ok = false
			}
			cancel()
		}
		sums := map[string]bool{}
		applied := map[uint64]bool{}
		var detail []string
		for i, db := range c.dbs {
			if db == nil {
				continue
			}
			a, sum, err := db.StateChecksum()
			if err != nil {
				c.t.Fatal(err)
			}
			sums[sum] = true
			applied[a] = true
			detail = append(detail, fmt.Sprintf("node%d applied=%d nodes=%d", i+1, a, db.NodeCount()))
		}
		if ok && len(applied) == 1 {
			if len(sums) != 1 {
				c.t.Fatalf("replicas diverged at the same applied index: %v", detail)
			}
			for s := range sums {
				return s
			}
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("replicas did not converge to index %d: %v", target, detail)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestRaftCluster_ReplicatesAndConverges(t *testing.T) {
	c := newRaftTestCluster(t, 3)
	li := c.leader()
	db := c.dbs[li]

	if err := db.CreateUniqueConstraint("User", "email"); err != nil {
		t.Fatal(err)
	}
	if err := db.CreateIndex("city"); err != nil {
		t.Fatal(err)
	}

	// Followers reject direct writes (the HTTP router forwards them).
	for i, f := range c.dbs {
		if i != li {
			if _, err := f.AddNode(graphdb.Props{"x": 1}); !errors.Is(err, graphdb.ErrReadOnlyReplica) {
				t.Fatalf("follower write: %v", err)
			}
		}
	}

	var wg sync.WaitGroup
	var ids sync.Map
	for w := 0; w < 16; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			var prev graphdb.NodeID
			for i := 0; i < 40; i++ {
				id, err := db.AddNodeWithLabels([]string{"User"}, graphdb.Props{"email": fmt.Sprintf("w%d-%d", w, i), "city": "ist"})
				if err != nil {
					t.Error(err)
					return
				}
				if _, dup := ids.LoadOrStore(id, true); dup {
					t.Errorf("duplicate id %d", id)
				}
				if prev != 0 {
					if _, err := db.AddEdge(prev, id, "NEXT", nil); err != nil {
						t.Error(err)
					}
				}
				prev = id
			}
		}(w)
	}
	wg.Wait()
	// Rejections are reported to the caller.
	if _, err := db.AddNodeWithLabels([]string{"User"}, graphdb.Props{"email": "w0-0"}); !errors.Is(err, graphdb.ErrUniqueConstraintViolation) {
		t.Fatalf("duplicate email: %v", err)
	}

	c.converge()
	for i, d := range c.dbs {
		if d.NodeCount() != 640 || d.EdgeCount() != 624 {
			t.Fatalf("node%d: %d nodes / %d edges, want 640 / 624", i+1, d.NodeCount(), d.EdgeCount())
		}
		if n, _ := d.FindByProperty("city", "ist"); len(n) != 640 {
			t.Fatalf("node%d: index has %d entries", i+1, len(n))
		}
	}
}

// A node that left the cluster but is still open must refuse writes. Taking
// them as a standalone database would confirm writes that no other node has.
func TestRaftCluster_StoppedLeaderRefusesWrites(t *testing.T) {
	c := newRaftTestCluster(t, 3)
	li := c.leader()
	db := c.dbs[li]
	id, err := db.AddNode(graphdb.Props{"v": 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.cms[li].Close(); err != nil {
		t.Fatal(err)
	}
	c.cms[li] = nil
	nodes := db.NodeCount()
	ctx := context.Background()
	for name, write := range map[string]func() error{
		"AddNode":        func() error { _, err := db.AddNode(graphdb.Props{"v": 2}); return err },
		"AddNodeBatch":   func() error { _, err := db.AddNodeBatch([]graphdb.Props{{"v": 2}}); return err },
		"AddEdge":        func() error { _, err := db.AddEdge(id, id, "X", nil); return err },
		"SetNodeProps":   func() error { return db.SetNodeProps(id, graphdb.Props{"v": 2}) },
		"DeleteNode":     func() error { return db.DeleteNode(id) },
		"CreateIndex":    func() error { return db.CreateIndex("v") },
		"Writer.AddNode": func() error { _, err := db.Writer(ctx).AddNode(graphdb.Props{"v": 2}); return err },
		"Cypher":         func() error { _, err := db.Cypher(ctx, "CREATE (n:X {v: 2}) RETURN n"); return err },
		"Tx.Commit": func() error {
			tx, err := db.Begin()
			if err != nil {
				return err
			}
			if _, err := tx.AddNode(graphdb.Props{"v": 2}); err != nil {
				tx.Rollback()
				return err
			}
			return tx.Commit()
		},
	} {
		if err := write(); err == nil {
			t.Errorf("%s was confirmed by a node that left the cluster", name)
		}
	}
	if n := db.NodeCount(); n != nodes {
		t.Errorf("%d nodes, was %d", n, nodes)
	}
	if n, err := db.GetNode(id); err != nil || fmt.Sprint(n.Props["v"]) != "1" {
		t.Errorf("node changed: %v %v", n, err)
	}
}

// Every write acknowledged with majority durability survives the loss of
// the leader; the old leader rejoins and converges.
func TestRaftCluster_AckedWritesSurviveLeaderLoss(t *testing.T) {
	c := newRaftTestCluster(t, 3)
	li := c.leader()

	var acked sync.Map
	var stop atomic.Bool
	var wg sync.WaitGroup
	// Writers use their own copies of the node handles: c.stop/c.start
	// replace entries of c.dbs/c.cms concurrently.
	dbs := append([]*graphdb.DB(nil), c.dbs...)
	cms := append([]*ClusterManager(nil), c.cms...)
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; !stop.Load(); i++ {
				// Write to whichever node currently leads.
				for j, d := range dbs {
					if !cms[j].IsLeader() {
						continue
					}
					id, err := d.AddNode(graphdb.Props{"w": w, "i": i})
					if err == nil {
						acked.Store(id, fmt.Sprintf("%d/%d", w, i))
					}
					break
				}
			}
		}(w)
	}

	time.Sleep(700 * time.Millisecond)
	c.stop(li) // leader dies mid-stream
	nl := c.leader()
	time.Sleep(700 * time.Millisecond)
	stop.Store(true)
	wg.Wait()

	newLeader := c.dbs[nl]
	// A linearizable read point on the new leader must cover every write
	// acknowledged by the old one.
	if err := c.cms[nl].ReadBarrier(context.Background()); err != nil {
		t.Fatalf("read barrier on new leader: %v", err)
	}
	missing, total := 0, 0
	acked.Range(func(k, v any) bool {
		total++
		n, err := newLeader.GetNode(k.(graphdb.NodeID))
		if err != nil || fmt.Sprintf("%v/%v", n.Props["w"], n.Props["i"]) != v.(string) {
			missing++
		}
		return true
	})
	if total == 0 {
		t.Fatal("no writes acknowledged")
	}
	if missing > 0 {
		t.Fatalf("%d of %d acknowledged writes lost after leader failover", missing, total)
	}
	t.Logf("%d acknowledged writes, all present after failover", total)

	c.start(li) // old leader rejoins and catches up from the log
	c.converge()
}

// A restarted follower resumes from its stored applied index and converges.
func TestRaftCluster_FollowerRestartResumes(t *testing.T) {
	c := newRaftTestCluster(t, 3)
	li := c.leader()
	fi := (li + 1) % 3
	for i := 0; i < 100; i++ {
		if _, err := c.dbs[li].AddNode(graphdb.Props{"i": i}); err != nil {
			t.Fatal(err)
		}
	}
	c.converge()
	before := c.dbs[fi].RaftAppliedIndex()
	c.stop(fi)
	for i := 0; i < 100; i++ {
		if _, err := c.dbs[li].AddNode(graphdb.Props{"i": i}); err != nil {
			t.Fatal(err)
		}
	}
	c.start(fi)
	if got := c.dbs[fi].RaftAppliedIndex(); got < before {
		t.Fatalf("restarted follower lost its applied index: %d < %d", got, before)
	}
	c.converge()
	if c.dbs[fi].NodeCount() != 200 {
		t.Fatalf("follower has %d nodes, want 200", c.dbs[fi].NodeCount())
	}
}

// Async durability returns before replication but the write still lands.
func TestRaftCluster_AsyncDurability(t *testing.T) {
	c := newRaftTestCluster(t, 3)
	li := c.leader()
	w := c.dbs[li].Writer(graphdb.WithWriteDurability(context.Background(), graphdb.DurabilityAsync))
	for i := 0; i < 50; i++ {
		if _, err := w.AddNode(graphdb.Props{"i": i}); err != nil {
			t.Fatal(err)
		}
	}
	// Async writes are acknowledged before they are applied anywhere.
	waitFor(t, func() bool { return c.dbs[li].NodeCount() == 50 })
	c.converge()
	for i, d := range c.dbs {
		if d.NodeCount() != 50 {
			t.Fatalf("node%d: %d nodes", i+1, d.NodeCount())
		}
	}
}

// Throughput with fsync on, 16 concurrent writers, 3 voters on one machine.
// Run: GRAPHDB_BENCH=1 go test -run RaftCluster_Throughput -v ./replication
func TestRaftCluster_Throughput(t *testing.T) {
	if os.Getenv("GRAPHDB_BENCH") == "" {
		t.Skip("set GRAPHDB_BENCH=1")
	}
	for _, writers := range []int{1, 16} {
		c := newRaftTestClusterSync(t, 3, true)
		db := c.dbs[c.leader()]
		var n atomic.Int64
		var wg sync.WaitGroup
		dur := 5 * time.Second
		end := time.Now().Add(dur)
		for w := 0; w < writers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for time.Now().Before(end) {
					if _, err := db.AddNode(graphdb.Props{"v": 1}); err != nil {
						t.Error(err)
						return
					}
					n.Add(1)
				}
			}()
		}
		wg.Wait()
		t.Logf("raft, fsync on, %2d writers: %.0f acked writes/s", writers, float64(n.Load())/dur.Seconds())
		for i := range c.cms {
			c.stop(i)
		}
	}
}
