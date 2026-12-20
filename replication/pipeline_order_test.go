package replication

import (
	"fmt"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	graphdb "github.com/mstrYoda/goraphdb"
	pb "github.com/mstrYoda/goraphdb/replication/proto"
	"google.golang.org/grpc"
)

// TestApplyPipeline_OrderingNoErrors verifies that the follower's apply
// pipeline never produces "node not found" errors for dependent operations
// that were correctly ordered in the WAL.
//
// Regression: the 8-worker concurrent pipeline applied entries out of LSN
// order, so an UpdateNode(LSN=k+1) could run before its AddNode(LSN=k),
// returning an error, aborting the pipeline, and triggering a reconnect.
// Even with idempotent counters (Fix 1), spurious aborts cause replication
// lag and error log noise. The fix is to apply entries in strict LSN order.
//
// This test writes many AddNode+UpdateNode pairs to the leader, streams them
// over a real gRPC StreamWAL connection to a follower, and asserts the
// follower catches up with no errors and ends with the same node count and
// the correct updated property values.
func TestApplyPipeline_OrderingNoErrors(t *testing.T) {
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))

	leaderDir := t.TempDir()
	followerDir := t.TempDir()

	leader, err := graphdb.Open(leaderDir, graphdb.Options{
		ShardCount: 1, EnableWAL: true, WALNoSync: true, Role: "leader",
		Logger: quiet,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer leader.Close()

	// Write N AddNode ops, each immediately followed by an UpdateNode on the
	// same node. This is the pathological order for a concurrent pipeline:
	// if worker B picks the UpdateNode before worker A finishes the AddNode,
	// it errors out.
	const n = 200
	for i := 0; i < n; i++ {
		id, err := leader.AddNode(graphdb.Props{"name": "n", "v": 0})
		if err != nil {
			t.Fatalf("AddNode %d: %v", i, err)
		}
		if err := leader.UpdateNode(id, graphdb.Props{"v": i + 1}); err != nil {
			t.Fatalf("UpdateNode %d: %v", i, err)
		}
	}
	wantCount := leader.NodeCount()
	lastLSN := leader.WAL().LastLSN()
	t.Logf("leader: %d nodes, lastLSN=%d", wantCount, lastLSN)

	// Follower. NoSync=true because this test isolates ordering correctness
	// from fsync throughput — with the bug, abort+reconnect cycles cost many
	// seconds regardless of fsync speed; with NoSync the gap is even wider.
	follower, err := graphdb.Open(followerDir, graphdb.Options{
		ShardCount: 1, Role: "follower", NoSync: true,
		Logger: quiet,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer follower.Close()
	applier := graphdb.NewApplier(follower)

	// Stand up an in-process gRPC replication server on the leader.
	grpcLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	grpcAddr := grpcLis.Addr().String()
	grpcSrv := grpc.NewServer()
	pb.RegisterReplicationServiceServer(grpcSrv, NewServer(leader, leader.WAL(),
		WithLogger(quiet),
		WithPollInterval(10*time.Millisecond),
	))
	go func() { _ = grpcSrv.Serve(grpcLis) }()
	defer grpcSrv.Stop()

	// Follower replication client pointing at the in-process gRPC server.
	client := NewClient(grpcAddr, applier,
		WithFollowerID("follower-test"),
		WithClientLogger(quiet),
		WithBackoff(20*time.Millisecond, 100*time.Millisecond),
	)
	client.Start()
	defer client.Stop()

	// Wait until the follower has caught up (appliedLSN >= lastLSN) or timeout.
	startCatchup := time.Now()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if applier.AppliedLSN() >= lastLSN {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	catchupDur := time.Since(startCatchup)
	if got := applier.AppliedLSN(); got < lastLSN {
		t.Fatalf("follower did not catch up: appliedLSN=%d, want>=%d (timed out — apply pipeline aborted on ordering error)", got, lastLSN)
	}

	// With the concurrent pipeline bug, each "node not found" error aborts the
	// stream and forces a reconnect+re-apply cycle. For 200 ordered pairs this
	// manifests as multi-second catch-up latency. The fix (sequential or
	// key-sharded apply) completes the same workload in well under a second.
	if catchupDur > 5*time.Second {
		t.Errorf("catch-up took %v for %d entries — concurrent pipeline is aborting on dependent-op ordering (expected <5s)", catchupDur, 2*n)
	} else {
		t.Logf("catch-up took %v for %d entries", catchupDur, 2*n)
	}

	if got := follower.NodeCount(); got != wantCount {
		t.Errorf("node count: follower=%d leader=%d (mismatch indicates dropped/re-applied entries)", got, wantCount)
	}

	// Spot-check: every node should have the updated value v=i+1.
	for i := 0; i < n; i++ {
		id := graphdb.NodeID(i + 1)
		node, err := follower.GetNode(id)
		if err != nil {
			t.Errorf("GetNode(%d): %v", id, err)
			continue
		}
		v, ok := node.Props["v"]
		if !ok {
			t.Errorf("node %d: missing 'v' prop", id)
			continue
		}
		// Compare via fmt to avoid int/int64 interface mismatch.
		if fmt.Sprintf("%v", v) != fmt.Sprintf("%d", i+1) {
			t.Errorf("node %d: v=%v, want %d (UpdateNode was dropped or mis-ordered)", id, v, i+1)
		}
	}
}
