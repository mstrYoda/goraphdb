// Command graphdb-ui starts the GraphDB management UI server.
//
// Standalone mode (default):
//
//	go run ./cmd/graphdb-ui -db ./mydata.db
//	go run ./cmd/graphdb-ui -db ./mydata.db -addr :7474 -ui ./ui/dist
//
// Cluster mode (3-node example):
//
//	# Node 1 (bootstrap):
//	go run ./cmd/graphdb-ui -db ./data1 -addr :7474 \
//	  -node-id node1 -raft-addr 127.0.0.1:7000 -grpc-addr 127.0.0.1:7001 \
//	  -bootstrap -peers "node2@127.0.0.1:7100@127.0.0.1:7101,node3@127.0.0.1:7200@127.0.0.1:7201"
//
//	# Node 2:
//	go run ./cmd/graphdb-ui -db ./data2 -addr :7475 \
//	  -node-id node2 -raft-addr 127.0.0.1:7100 -grpc-addr 127.0.0.1:7101 \
//	  -bootstrap -peers "node1@127.0.0.1:7000@127.0.0.1:7001,node3@127.0.0.1:7200@127.0.0.1:7201"
//
//	# Node 3:
//	go run ./cmd/graphdb-ui -db ./data3 -addr :7476 \
//	  -node-id node3 -raft-addr 127.0.0.1:7200 -grpc-addr 127.0.0.1:7201 \
//	  -bootstrap -peers "node1@127.0.0.1:7000@127.0.0.1:7001,node2@127.0.0.1:7100@127.0.0.1:7101"
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	graphdb "github.com/mstrYoda/goraphdb"
	"github.com/mstrYoda/goraphdb/replication"
	"github.com/mstrYoda/goraphdb/server"
)

func main() {
	// --- Database flags ---
	dbPath := flag.String("db", "./data.db", "Path to GraphDB database directory")
	addr := flag.String("addr", ":7474", "HTTP listen address")
	uiDir := flag.String("ui", "", "Path to built UI static files (ui/dist)")
	shards := flag.Int("shards", 1, "Number of database shards")

	// --- Cluster flags ---
	nodeID := flag.String("node-id", "", "Node ID for cluster mode (empty = standalone)")
	raftAddr := flag.String("raft-addr", "", "Raft transport bind address (e.g. 127.0.0.1:7000)")
	grpcAddr := flag.String("grpc-addr", "", "gRPC replication listen address (e.g. 127.0.0.1:7001)")
	bootstrap := flag.Bool("bootstrap", false, "Bootstrap a new Raft cluster")
	peers := flag.String("peers", "", `Comma-separated peer list: "id@raft_addr@grpc_addr[@http_addr],..."`)
	replMode := flag.String("replication", "wal", `Cluster replication mode: "wal" (async WAL shipping) or "raft" (every write committed by a majority; requires -shards 1)`)
	storageSync := flag.String("storage-sync", "sync", `bbolt fsync policy: "sync" (fsync every commit) or "nosync" (faster; a power loss can corrupt this node's file, which must then be rebuilt)`)
	readConsistency := flag.String("read-consistency", "leader", `Raft mode default read consistency: "leader" (linearizable; followers proxy reads to the leader), "read-your-writes" (any node, waits for the client's X-Graphdb-Min-Index) or "stale" (any node, no wait). Overridable per request with the X-Graphdb-Read-Consistency header`)
	writeDurability := flag.String("write-durability", "majority", `Raft mode default write acknowledgement: "majority" or "async" (overridable per request with the X-Graphdb-Write-Durability header)`)

	flag.Parse()

	clusterMode := *nodeID != ""

	opts := graphdb.DefaultOptions()
	opts.ShardCount = *shards

	switch *storageSync {
	case "sync":
		opts.NoSync = false
	case "nosync":
		opts.NoSync = true
	default:
		log.Fatalf("invalid -storage-sync %q (want sync or nosync)", *storageSync)
	}
	durability, err := graphdb.ParseWriteDurability(*writeDurability)
	if err != nil {
		log.Fatalf("invalid -write-durability: %v", err)
	}

	raftMode := clusterMode && *replMode == replication.ReplicationRaft
	switch {
	case !clusterMode:
	case raftMode:
		// The Raft log replaces the WAL.
		if *shards != 1 {
			log.Fatal("-replication raft requires -shards 1")
		}
	case *replMode == replication.ReplicationWAL:
		opts.EnableWAL = true
	default:
		log.Fatalf("invalid -replication %q (want wal or raft)", *replMode)
	}

	db, err := graphdb.Open(*dbPath, opts)
	if err != nil {
		log.Fatalf("failed to open database at %s: %v", *dbPath, err)
	}

	// Start cluster if configured.
	var cluster *replication.ClusterManager
	if clusterMode {
		if *raftAddr == "" {
			log.Fatal("-raft-addr is required in cluster mode")
		}
		if *grpcAddr == "" && !raftMode {
			log.Fatal("-grpc-addr is required in cluster mode")
		}

		clusterPeers, err := replication.ParsePeers(*peers)
		if err != nil {
			log.Fatalf("invalid -peers: %v", err)
		}

		// Construct this node's HTTP address for the cluster.
		// The addr flag is the HTTP listen address (e.g. ":7474").
		httpBase := "http://127.0.0.1" + *addr
		if (*addr)[0] != ':' {
			httpBase = "http://" + *addr
		}

		cluster, err = replication.StartCluster(db, replication.ClusterConfig{
			NodeID:          *nodeID,
			RaftBindAddr:    *raftAddr,
			GRPCAddr:        *grpcAddr,
			HTTPAddr:        httpBase,
			RaftDataDir:     filepath.Join(*dbPath, "raft"),
			Bootstrap:       *bootstrap,
			Peers:           clusterPeers,
			Replication:     *replMode,
			WriteDurability: durability,
		})
		if err != nil {
			log.Fatalf("failed to start cluster: %v", err)
		}
	}

	srv := server.New(db, *uiDir)
	if err := srv.SetReadConsistency(*readConsistency); err != nil {
		log.Fatalf("invalid -read-consistency: %v", err)
	}

	// Wire cluster components into the HTTP server.
	// - Router: transparent write forwarding (followers → leader)
	// - Cluster: /api/cluster status endpoint
	if cluster != nil {
		srv.SetRouter(cluster.Router())
		srv.SetCluster(cluster)
	}

	fmt.Println("╔══════════════════════════════════════╗")
	fmt.Println("║       GraphDB Management UI          ║")
	fmt.Println("╚══════════════════════════════════════╝")
	fmt.Printf("  Database : %s (%d shard(s))\n", *dbPath, *shards)
	fmt.Printf("  API      : http://localhost%s/api/\n", *addr)
	if *uiDir != "" {
		fmt.Printf("  UI       : http://localhost%s/\n", *addr)
	} else {
		fmt.Println("  UI       : not configured (use -ui ./ui/dist)")
		fmt.Println("  Dev mode : cd ui && npm run dev  (proxied to API)")
	}
	if clusterMode {
		fmt.Printf("  Cluster  : node=%s raft=%s grpc=%s bootstrap=%v replication=%s\n",
			*nodeID, *raftAddr, *grpcAddr, *bootstrap, *replMode)
		fmt.Printf("  Peers    : %d node(s)\n", len(clusterPeersList(*peers)))
	} else {
		fmt.Println("  Mode     : standalone")
	}
	fmt.Println()

	// -----------------------------------------------------------------------
	// Graceful shutdown: handle SIGTERM/SIGINT for clean resource cleanup.
	//
	// On signal:
	//   1. Stop accepting new HTTP connections (server.Shutdown)
	//   2. Wait for in-flight requests to complete (up to 10s)
	//   3. Close cluster (Raft + gRPC) if running
	//   4. Close database (flush WAL, close bbolt, stop compaction)
	// -----------------------------------------------------------------------
	httpServer := &http.Server{
		Addr:    *addr,
		Handler: srv,
	}

	// Start HTTP server in a goroutine.
	go func() {
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("HTTP server error: %v", err)
		}
	}()

	// Wait for interrupt signal.
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	sig := <-quit

	fmt.Printf("\n  Received %s — shutting down gracefully...\n", sig)

	// Phase 1: Stop HTTP server (allow 10s for in-flight requests).
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := httpServer.Shutdown(ctx); err != nil {
		log.Printf("HTTP shutdown error: %v", err)
	} else {
		fmt.Println("  ✓ HTTP server stopped")
	}

	// Phase 2: Stop cluster (Raft + gRPC).
	if cluster != nil {
		cluster.Close()
		fmt.Println("  ✓ Cluster stopped (Raft + gRPC)")
	}

	// Phase 3: Close database.
	db.Close()
	fmt.Println("  ✓ Database closed")
	fmt.Println("  Goodbye!")
}

func clusterPeersList(s string) []replication.ClusterPeer {
	p, _ := replication.ParsePeers(s)
	return p
}
