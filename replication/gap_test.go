package replication

import (
	"net"
	"testing"
	"time"

	graphdb "github.com/mstrYoda/goraphdb"
	pb "github.com/mstrYoda/goraphdb/replication/proto"
	"github.com/vmihailenco/msgpack/v5"
	"google.golang.org/grpc"
)

// gappyLeader streams LSNs 1, 2, 4 (3 is missing), then holds the stream.
type gappyLeader struct {
	pb.UnimplementedReplicationServiceServer
}

func (g *gappyLeader) StreamWAL(req *pb.StreamWALRequest, stream pb.ReplicationService_StreamWALServer) error {
	for _, lsn := range []uint64{1, 2, 4} {
		if lsn < req.FromLsn {
			continue
		}
		payload, _ := msgpack.Marshal(graphdb.WALAddNode{ID: graphdb.NodeID(lsn), Props: graphdb.Props{"lsn": lsn}})
		if err := stream.Send(&pb.WALEntryProto{Lsn: lsn, Op: uint32(graphdb.OpAddNode), Payload: payload}); err != nil {
			return err
		}
	}
	<-stream.Context().Done()
	return nil
}

// A follower must never apply past a hole in the LSN sequence: that would
// silently diverge it from the leader.
func TestClient_StopsAtLSNGap(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	pb.RegisterReplicationServiceServer(srv, &gappyLeader{})
	go srv.Serve(lis)
	defer srv.Stop()

	follower, err := graphdb.Open(t.TempDir(), graphdb.Options{ShardCount: 1, Role: "follower", NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer follower.Close()
	applier := graphdb.NewApplier(follower)
	client := NewClient(lis.Addr().String(), applier, WithBackoff(10*time.Millisecond, 50*time.Millisecond))
	client.Start()
	defer client.Stop()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && applier.AppliedLSN() < 2 {
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(200 * time.Millisecond) // several reconnect cycles

	if got := applier.AppliedLSN(); got != 2 {
		t.Fatalf("applied LSN = %d, want 2 (must stop before the gap)", got)
	}
	if ok, _ := follower.NodeExists(4); ok {
		t.Fatal("entry after the gap was applied")
	}
}
