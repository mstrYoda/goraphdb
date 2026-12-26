// Command graphdb-ui starts the GraphDB management UI server.
//
// Standalone mode (default):
//
//	go run ./cmd/graphdb-ui -db ./mydata.db
//	go run ./cmd/graphdb-ui -db ./mydata.db -addr :7474 -ui ./ui/dist
//
// Cluster mode uses Raft replication by default (-replication raft, see the
// README); the example below is the deprecated WAL mode (-replication wal).
//
// Cluster mode (3-node example):
//
//	# Node 1 (bootstrap):
//	go run ./cmd/graphdb-ui -db ./data1 -addr :7474 \
//	  -node-id node1 -raft-addr 127.0.0.1:7000 -grpc-addr 127.0.0.1:7001 -replication wal \
//	  -bootstrap -peers "node2@127.0.0.1:7100@127.0.0.1:7101,node3@127.0.0.1:7200@127.0.0.1:7201"
//
//	# Node 2:
//	go run ./cmd/graphdb-ui -db ./data2 -addr :7475 \
//	  -node-id node2 -raft-addr 127.0.0.1:7100 -grpc-addr 127.0.0.1:7101 -replication wal \
//	  -bootstrap -peers "node1@127.0.0.1:7000@127.0.0.1:7001,node3@127.0.0.1:7200@127.0.0.1:7201"
//
//	# Node 3:
//	go run ./cmd/graphdb-ui -db ./data3 -addr :7476 \
//	  -node-id node3 -raft-addr 127.0.0.1:7200 -grpc-addr 127.0.0.1:7201 -replication wal \
//	  -bootstrap -peers "node1@127.0.0.1:7000@127.0.0.1:7001,node2@127.0.0.1:7100@127.0.0.1:7101"
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"strings"
	"syscall"
	"time"

	graphdb "github.com/mstrYoda/goraphdb"
	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
	"github.com/mstrYoda/goraphdb/internal/runtimeutil"
	"github.com/mstrYoda/goraphdb/replication"
	"github.com/mstrYoda/goraphdb/server"
)

func main() {
	if n, changed := runtimeutil.ConfigureContainerCPU(); changed {
		log.Printf("container CPU quota detected: set GOMAXPROCS=%d", n)
	}

	// --- Database flags ---
	dbPath := flag.String("db", "./data.db", "Path to GraphDB database directory")
	addr := flag.String("addr", "127.0.0.1:7474", "HTTP listen address. Any address other than loopback needs -auth-file (or -auth off)")
	uiDir := flag.String("ui", "", "Path to built UI static files (ui/dist)")
	shards := flag.Int("shards", 1, "Number of database shards")

	// --- Cluster flags ---
	nodeID := flag.String("node-id", "", "Node ID for cluster mode (empty = standalone)")
	raftAdvertise := flag.String("raft-advertise", "", "Raft address other nodes use to reach this node, e.g. node1.example:7000 (default: -raft-addr)")
	raftAddr := flag.String("raft-addr", "", "Raft transport bind address (e.g. 127.0.0.1:7000)")
	grpcAddr := flag.String("grpc-addr", "", "gRPC replication listen address (e.g. 127.0.0.1:7001)")
	bootstrap := flag.Bool("bootstrap", false, "Bootstrap a new Raft cluster")
	peers := flag.String("peers", "", `Comma-separated peer list: "id@raft_addr@grpc_addr[@http_addr],..."`)
	replMode := flag.String("replication", "raft", `Cluster replication mode: "raft" (every write committed by a majority; requires -shards 1) or "wal" (deprecated: async WAL shipping, acknowledged writes can be lost on failover)`)
	httpAdvertise := flag.String("http-advertise", "", `HTTP address other nodes use to reach this node (e.g. http://10.0.1.4:7474); default derived from -addr`)
	join := flag.String("join", "", `Raft mode: join an existing cluster through any member's HTTP address(es), comma-separated (e.g. http://node1:7474). Start the node empty and without -bootstrap`)
	migrateFrom := flag.String("migrate-to-raft", "", `Convert the database directory given here (any shard count, WAL mode or standalone) into a new Raft-mode database at -db, make it the first member of a new cluster (-node-id, -raft-addr), and exit`)
	rebuild := flag.Bool("raft-rebuild", false, `Raft mode: discard this node's database file and rebuild it from the cluster (snapshot + log), e.g. after a crash with -storage-sync nosync`)
	snapThreshold := flag.Uint64("raft-snapshot-threshold", 8192, "Raft mode: take a snapshot after this many new log entries")
	snapInterval := flag.Duration("raft-snapshot-interval", 2*time.Minute, "Raft mode: how often to check whether a snapshot is due")
	trailingLogs := flag.Uint64("raft-trailing-logs", 10240, "Raft mode: log entries kept after a snapshot (lagging followers catch up from the log instead of a snapshot)")
	storageSync := flag.String("storage-sync", "strict", `standalone durability profile: "strict"/"sync" (fsync every commit) or "bounded"/"nosync" (background flush every 200ms; may lose recent writes, rebuild after crash with -raft-rebuild)`)
	readConsistency := flag.String("read-consistency", "leader", `Raft mode default read consistency: "leader" (linearizable; followers proxy reads to the leader), "read-your-writes" (any node, waits for the client's X-Graphdb-Min-Index) or "stale" (any node, no wait). Overridable per request with the X-Graphdb-Read-Consistency header`)
	writeDurability := flag.String("write-durability", "majority", `Raft mode default write acknowledgement: "majority" or "async" (overridable per request with the X-Graphdb-Write-Durability header)`)
	gcPercent := flag.Int("gc-percent", 800, "Go GC target percentage (higher trades memory for fewer GC pauses/tail latency; 0 keeps runtime default or GOGC env)")

	gcHeadroom := flag.Int("gc-headroom-mb", 256, "Limit for -gc-percent: the heap grows by at most this many MB between collections (but always by up to 100%). 0 = no limit")
	pprofAddr := flag.String("pprof-addr", "", "Serve Go profiling data (/debug/pprof/) on this address, e.g. 127.0.0.1:6060. Off by default; do not expose it publicly")

	logFormat := flag.String("log-format", "text", `Log format: "text" or "json"`)
	logLevel := flag.String("log-level", "info", "Log level: debug (includes every request), info, warn or error. Can be changed at runtime with PUT /api/settings")
	backupDir := flag.String("backup-dir", "", "Directory for backups made by this server, best on another disk")
	backupEvery := flag.Duration("backup-every", 0, "Make a backup into -backup-dir this often, e.g. 24h (0 = only on request)")
	backupKeep := flag.Int("backup-keep", 7, "Backups to keep in -backup-dir; older ones are deleted (0 = keep all)")
	restoreFrom := flag.String("restore", "", `Create the database at -db from this backup ("-" = standard input) and exit. -db must be new or empty. With -node-id and -raft-addr it becomes the first member of a new cluster`)
	verifyBackup := flag.String("verify-backup", "", `Check that this backup is complete and undamaged ("-" = standard input), and exit`)
	maxReads := flag.Int("max-reads", server.DefaultMaxReads(), "Cypher reads that may execute at once; others wait for their turn (0 = no limit)")
	readWait := flag.Duration("max-read-wait", 10*time.Second, "How long a Cypher read waits for its turn before it is refused with status 503")
	slowQueryMs := flag.Float64("slow-query-ms", 100, "Log queries that take longer than this many milliseconds (0 = off). Can be changed at runtime with PUT /api/settings")

	mcpStdio := flag.Bool("mcp-stdio", false, `Serve the database at -db to one AI agent over standard input and output (Model Context Protocol) instead of HTTP. The agent's application starts this command. A running server offers the same at /mcp`)

	var sec securityFlags
	sec.register()

	flag.Parse()
	if sec.runTool() {
		return
	}
	level, err := setupLogging(*logFormat, *logLevel)
	if err != nil {
		log.Fatal(err)
	}

	if *pprofAddr != "" {
		// Its own listener, so profiles are never reachable through the API port.
		mux := http.NewServeMux()
		mux.HandleFunc("/debug/pprof/", pprof.Index)
		mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
		go func() { log.Printf("pprof server: %v", http.ListenAndServe(*pprofAddr, mux)) }()
	}

	if *gcPercent > 0 && os.Getenv("GOGC") == "" {
		if *gcHeadroom > 0 {
			runtimeutil.LimitGCHeadroom(*gcPercent, uint64(*gcHeadroom)<<20)
		} else {
			debug.SetGCPercent(*gcPercent)
		}
	}

	clusterMode := *nodeID != ""

	opts := graphdb.DefaultOptions()
	opts.ShardCount = *shards
	opts.SlowQueryThreshold = time.Duration(*slowQueryMs * float64(time.Millisecond))

	switch strings.ToLower(strings.TrimSpace(*storageSync)) {
	case "strict", "sync":
		opts.Durability = graphdb.DurabilityStrict
	case "bounded", "nosync":
		opts.Durability = graphdb.DurabilityBounded
	default:
		log.Fatalf("invalid -storage-sync %q (want strict/sync or bounded/nosync)", *storageSync)
	}
	durability, err := graphdb.ParseWriteDurability(*writeDurability)
	if err != nil {
		log.Fatalf("invalid -write-durability: %v", err)
	}

	snapshots := replication.SnapshotConfig{Threshold: *snapThreshold, Interval: *snapInterval, TrailingLogs: *trailingLogs}
	httpBase := *httpAdvertise
	if httpBase == "" {
		// The addr flag is the HTTP listen address (e.g. ":7474").
		httpBase = sec.scheme() + "://127.0.0.1" + *addr
		if !strings.HasPrefix(*addr, ":") {
			httpBase = sec.scheme() + "://" + *addr
		}
	}
	if *raftAdvertise == "" {
		*raftAdvertise = *raftAddr
	}

	if *verifyBackup != "" {
		runVerifyBackup(*verifyBackup)
		return
	}
	if *restoreFrom != "" {
		runRestore(*restoreFrom, *dbPath, *nodeID, *raftAddr, *raftAdvertise, httpBase, snapshots)
		return
	}
	if *migrateFrom != "" {
		// Its Raft node runs alone and only briefly, so no network checks.
		runMigration(*migrateFrom, *dbPath, *nodeID, *raftAddr, *raftAdvertise, httpBase, snapshots)
		return
	}

	listens := []string{*raftAddr}
	if *replMode == replication.ReplicationWAL {
		listens = append(listens, *grpcAddr)
	}
	if !clusterMode {
		listens = nil
	}
	if *mcpStdio {
		if clusterMode {
			log.Fatal("-mcp-stdio opens the database alone; agents reach a cluster at http(s)://NODE/mcp")
		}
		runMCP(*dbPath, opts)
		return
	}

	security, err := sec.load(*addr, listens)
	if err != nil {
		log.Fatal(err)
	}

	raftMode := clusterMode && *replMode == replication.ReplicationRaft
	switch {
	case !clusterMode:
	case raftMode:
		// The Raft log replaces the WAL.
		if *shards != 1 {
			log.Fatal("-replication raft requires -shards 1 (convert a sharded database with -migrate-to-raft)")
		}
		if *join != "" && *bootstrap {
			log.Fatal("-join and -bootstrap are mutually exclusive: a joining node must not create its own cluster")
		}
	case *replMode == replication.ReplicationWAL:
		log.Println("WARNING: -replication wal is deprecated: acknowledged writes can be lost on failover. Migrate with -migrate-to-raft.")
		opts.EnableWAL = true
	default:
		log.Fatalf("invalid -replication %q (want raft or wal)", *replMode)
	}

	if raftMode && *rebuild {
		moveAside(*dbPath, "raft-rebuild")
	}
	db, err := graphdb.Open(*dbPath, opts)
	if err != nil && raftMode && corruptFile(err) {
		// The cluster holds the data: rebuild this node's file from it.
		log.Printf("ERROR: cannot open database at %s: %v — moving it aside and rebuilding from the cluster", *dbPath, err)
		moveAside(*dbPath, "unreadable")
		db, err = graphdb.Open(*dbPath, opts)
	}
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

		cluster, err = replication.StartCluster(db, replication.ClusterConfig{
			Snapshots:       snapshots,
			NodeID:          *nodeID,
			RaftBindAddr:    *raftAddr,
			GRPCAddr:        *grpcAddr,
			HTTPAddr:        httpBase,
			RaftDataDir:     filepath.Join(*dbPath, "raft"),
			Bootstrap:       *bootstrap,
			Peers:           clusterPeers,
			Replication:     *replMode,
			WriteDurability: durability,

			RaftAdvertiseAddr: *raftAdvertise,
			ClusterTLS:        security.clusterTLS,
			NodeToken:         security.nodeToken,
			HTTPTransport:     security.transport,
		})
		if err != nil {
			log.Fatalf("failed to start cluster: %v", err)
		}
		if raftMode && *join != "" {
			go joinCluster(*join, graphdbJoin(*nodeID, *raftAdvertise, httpBase), security)
		}
	}

	srv := server.New(db, *uiDir)
	if err := security.apply(srv); err != nil {
		log.Fatal(err)
	}
	srv.SetLogLevel(level)
	if err := srv.SetReadLimit(*maxReads, *readWait); err != nil {
		log.Fatalf("-max-reads, -max-read-wait: %v", err)
	}
	stopHistory := srv.StartHistory()
	stopBackups := func() {}
	if *backupDir != "" {
		if stopBackups, err = srv.StartBackups(server.BackupSchedule{Dir: *backupDir, Every: *backupEvery, Keep: *backupKeep}); err != nil {
			log.Fatalf("-backup-dir: %v", err)
		}
	} else if *backupEvery != 0 {
		log.Fatal("-backup-every needs -backup-dir")
	}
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
	shown := *addr
	if strings.HasPrefix(shown, ":") {
		shown = "localhost" + shown
	}
	fmt.Printf("  API      : %s://%s/api/\n", sec.scheme(), shown)
	fmt.Printf("  Security : %s\n", security.summary)
	if *uiDir != "" {
		fmt.Printf("  UI       : %s://%s/\n", sec.scheme(), shown)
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
		Addr:              *addr,
		Handler:           srv,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       120 * time.Second,
		MaxHeaderBytes:    1 << 20,
		TLSConfig:         security.serverTLS,
	}

	// Start HTTP server in a goroutine.
	go func() {
		serve := httpServer.ListenAndServe
		if security.serverTLS != nil {
			serve = func() error { return httpServer.ListenAndServeTLS("", "") }
		}
		if err := serve(); err != nil && err != http.ErrServerClosed {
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
		httpServer.Close() // downloads and streams that are still running
	} else {
		fmt.Println("  ✓ HTTP server stopped")
	}

	stopHistory()
	stopBackups()

	// Phase 2: Stop cluster (Raft + gRPC).
	if cluster != nil {
		cluster.Close()
		fmt.Println("  ✓ Cluster stopped (Raft + gRPC)")
	}

	// Phase 3: Close database.
	if err := db.Close(); err != nil {
		log.Printf("database close error (the next start recovers): %v", err)
	} else {
		fmt.Println("  ✓ Database closed")
	}
	fmt.Println("  Goodbye!")
}

// setupLogging sends all logs of the process to stderr in one format.
func setupLogging(format, level string) (*slog.LevelVar, error) {
	v := new(slog.LevelVar)
	if err := v.UnmarshalText([]byte(level)); err != nil {
		return nil, fmt.Errorf("invalid -log-level %q (want debug, info, warn or error)", level)
	}
	o := &slog.HandlerOptions{Level: v}
	switch format {
	case "text":
		slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, o)))
	case "json":
		slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, o)))
	default:
		return nil, fmt.Errorf("invalid -log-format %q (want text or json)", format)
	}
	return v, nil
}

func clusterPeersList(s string) []replication.ClusterPeer {
	p, _ := replication.ParsePeers(s)
	return p
}

func graphdbJoin(id, raftAddr, httpAddr string) server.JoinRequest {
	return server.JoinRequest{NodeID: id, RaftAddr: raftAddr, HTTPAddr: httpAddr}
}

// joinCluster asks the cluster (through any listed member) to add this node,
// retrying until a member accepts. Joining again after a restart is a no-op.
func joinCluster(targets string, req server.JoinRequest, security *security) {
	body, _ := json.Marshal(req)
	client := &http.Client{Timeout: 30 * time.Second, Transport: security.transport}
	for attempt := 1; ; attempt++ {
		for _, t := range strings.Split(targets, ",") {
			t = strings.TrimRight(strings.TrimSpace(t), "/")
			if t == "" {
				continue
			}
			hr, err := http.NewRequest(http.MethodPost, t+"/api/cluster/join", bytes.NewReader(body))
			if err != nil {
				log.Printf("join via %s: %v", t, err)
				continue
			}
			hr.Header.Set("Content-Type", "application/json")
			if security.nodeToken != "" {
				hr.Header.Set("Authorization", "Bearer "+security.nodeToken)
			}
			resp, err := client.Do(hr)
			if err != nil {
				log.Printf("join via %s: %v", t, err)
				continue
			}
			msg, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				log.Printf("joined the cluster via %s", t)
				return
			}
			log.Printf("join via %s: HTTP %d: %s", t, resp.StatusCode, strings.TrimSpace(string(msg)))
		}
		time.Sleep(min(time.Duration(attempt)*time.Second, 10*time.Second))
	}
}

// moveAside renames the database files in dir (not the Raft log) so the
// node starts with an empty database and rebuilds it from the cluster.
func moveAside(dir, reason string) {
	files, _ := filepath.Glob(filepath.Join(dir, "shard_*.db"))
	stamp := time.Now().UTC().Format("20060102T150405")
	for _, f := range files {
		dst := fmt.Sprintf("%s.%s-%s", f, reason, stamp)
		if err := os.Rename(f, dst); err != nil {
			log.Fatalf("cannot move %s aside: %v", f, err)
		}
		// The page log of a file that was not closed properly belongs to it.
		for _, l := range []string{"-log0", "-log1"} {
			if err := os.Rename(f+l, dst+l); err != nil && !os.IsNotExist(err) {
				log.Fatalf("cannot move %s aside: %v", f+l, err)
			}
		}
		log.Printf("moved %s to %s; it will be rebuilt from the cluster", f, dst)
	}
}

// runMigration implements -migrate-to-raft.
func runMigration(src, dst, nodeID, raftAddr, raftAdvertise, httpAddr string, snapshots replication.SnapshotConfig) {
	if nodeID == "" || raftAddr == "" {
		log.Fatal("-migrate-to-raft needs -node-id and -raft-addr: the node they name becomes the first member of the new cluster")
	}
	fmt.Printf("Migrating %s -> %s ...\n", src, dst)
	st, err := graphdb.MigrateToRaft(src, graphdb.Options{}, dst)
	if err != nil {
		log.Fatalf("migration failed: %v", err)
	}
	fmt.Printf("  copied %d nodes, %d edges, %d indexes, %d composite indexes, %d constraints from %d shard(s)\n",
		st.Nodes, st.Edges, st.Indexes, st.CompositeIndexes, st.Constraints, st.Shards)
	firstMember(dst, nodeID, raftAddr, raftAdvertise, httpAddr, snapshots)
}

// firstMember makes a migrated or restored database the only member of a new
// Raft cluster.
func firstMember(dst, nodeID, raftAddr, raftAdvertise, httpAddr string, snapshots replication.SnapshotConfig) {
	opts := graphdb.DefaultOptions()
	opts.ShardCount = 1
	db, err := graphdb.Open(dst, opts)
	if err != nil {
		log.Fatalf("open %s: %v", dst, err)
	}
	defer db.Close()
	err = replication.FinishMigration(db, replication.ClusterConfig{
		NodeID:       nodeID,
		RaftBindAddr: raftAddr,
		RaftDataDir:  filepath.Join(dst, "raft"),
		HTTPAddr:     httpAddr,
		Snapshots:    snapshots,

		RaftAdvertiseAddr: raftAdvertise,
	})
	if err != nil {
		log.Fatalf("bootstrap Raft cluster: %v", err)
	}
	fmt.Println("Done. Next:")
	fmt.Printf("  1. start this node:   graphdb-ui -db %s -node-id %s -raft-addr %s -replication raft ...\n", dst, nodeID, raftAddr)
	fmt.Printf("  2. start other nodes EMPTY with -join %s (they receive the data as a snapshot)\n", httpAddr)
}

// corruptFile reports whether a database open error means the file itself
// is damaged (as opposed to permissions, locks, ...).
func corruptFile(err error) bool {
	return errors.Is(err, bolt.ErrInvalid) || errors.Is(err, bolt.ErrChecksum) || errors.Is(err, bolt.ErrVersionMismatch) ||
		errors.Is(err, bolt.ErrPageLogMissing) || errors.Is(err, bolt.ErrPageLogCorrupt)
}
