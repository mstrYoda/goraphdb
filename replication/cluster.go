package replication

import (
	"crypto/tls"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/raft"
	graphdb "github.com/mstrYoda/goraphdb"
	pb "github.com/mstrYoda/goraphdb/replication/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

// ---------------------------------------------------------------------------
// Cluster Manager — automatic cluster formation
//
// The ClusterManager wires together leader election (Raft), WAL replication
// (gRPC), and role management into a single, easy-to-use component. When
// the database is started in cluster mode, calling StartCluster sets up
// everything automatically:
//
//   - Starts a Raft node for leader election.
//   - When this node becomes the leader:
//     • DB role is set to "leader" (writes accepted)
//     • A gRPC replication server is started to serve WAL entries to followers
//   - When this node becomes a follower:
//     • DB role is set to "follower" (writes rejected)
//     • A gRPC replication client connects to the leader for WAL streaming
//
// Architecture:
//
//	                  ┌──────────────────────────────┐
//	                  │    ClusterManager.Start()     │
//	                  │                              │
//	                  │  1. Start Raft Election       │
//	                  │  2. Register OnRoleChange     │
//	                  └──────────┬───────────────────┘
//	                             │
//	              ┌──────────────┴──────────────┐
//	              ▼                             ▼
//	     ┌────────────────┐          ┌────────────────────┐
//	     │  becomeLeader  │          │  becomeFollower     │
//	     │                │          │                     │
//	     │ DB.SetRole     │          │ DB.SetRole          │
//	     │   ("leader")   │          │   ("follower")      │
//	     │                │          │                     │
//	     │ Start gRPC     │          │ Connect to leader   │
//	     │ repl server    │          │ gRPC repl client    │
//	     └────────────────┘          └────────────────────┘
//
// Limitations (v1):
//   - Replication is asynchronous; writes not yet shipped when a leader dies
//     are lost, and the election does not prefer the most caught-up node.
//   - The applied watermark is tracked per leader WAL (see
//     Applier.SwitchSource). A follower that starts following a node it has
//     never followed replays that node's whole WAL.
//   - Epoch-based LSN for seamless failover is planned for a future version.
// ---------------------------------------------------------------------------

// ClusterConfig configures automatic cluster formation with leader election
// and WAL replication.
type ClusterConfig struct {
	// NodeID is a unique identifier for this node in the cluster.
	NodeID string
	// RaftBindAddr is the address to bind the Raft transport to (e.g. "0.0.0.0:7000").
	RaftBindAddr string
	// RaftAdvertiseAddr is the address advertised to other Raft nodes.
	// If empty, RaftBindAddr is used.
	RaftAdvertiseAddr string
	// RaftDataDir is the directory for Raft's internal state (log store, stable store).
	RaftDataDir string
	// GRPCAddr is the address this node listens on for gRPC WAL replication
	// when it is the leader (e.g. "0.0.0.0:7001").
	GRPCAddr string
	// HTTPAddr is this node's HTTP API address (e.g. "http://127.0.0.1:7474").
	// Used by followers to forward write operations to the leader.
	HTTPAddr string
	// Bootstrap is true if this node should bootstrap a new cluster.
	// All initial nodes should set this to true with the same peer list.
	Bootstrap bool
	// Peers is the set of other nodes in the cluster.
	Peers []ClusterPeer
	// Logger for cluster events.
	Logger *slog.Logger

	// Replication selects how data reaches followers:
	//   "wal" (default): async WAL shipping over gRPC; Raft only elects.
	//   "raft": every write is a Raft log entry, acknowledged after a
	//          majority stored it (design 0001). Requires ShardCount = 1
	//          and EnableWAL = false; GRPCAddr is unused.
	Replication string
	// WriteDurability is the cluster default for Raft mode writes
	// (majority unless set). Requests can override it.
	WriteDurability graphdb.WriteDurability
	// Snapshots tunes Raft snapshots and log compaction (Raft mode).
	Snapshots SnapshotConfig

	// ClusterTLS, if set, protects Raft and gRPC traffic with mutual TLS.
	// It must require and verify client certificates. Every node of the
	// cluster needs it, or none.
	ClusterTLS *tls.Config
	// NodeToken is the secret nodes present to each other's HTTP API; it is
	// needed when the servers have authentication on.
	NodeToken string
	// HTTPTransport is used for HTTP requests to other nodes (nil = default).
	HTTPTransport http.RoundTripper
}

// ClusterPeer represents another node in the cluster.
type ClusterPeer struct {
	// ID is the unique identifier for this peer.
	ID string
	// RaftAddr is the peer's Raft transport address (e.g. "10.0.1.2:7000").
	RaftAddr string
	// GRPCAddr is the peer's gRPC replication address (e.g. "10.0.1.2:7001").
	GRPCAddr string
	// HTTPAddr is the peer's HTTP API address (e.g. "http://10.0.1.2:7474").
	// Used for write forwarding from followers to the leader.
	HTTPAddr string
}

// ClusterManager orchestrates leader election, WAL replication, and role
// transitions for a database node in a cluster.
type ClusterManager struct {
	db       *graphdb.DB
	config   ClusterConfig
	log      *slog.Logger
	election *Election
	applier  *graphdb.Applier
	router   *Router

	mu         sync.Mutex
	grpcServer *grpc.Server
	grpcLis    net.Listener
	replClient *Client
	proposer   *raftProposer // raft mode only
	fsm        *dataFSM      // raft mode only
	// readyTerm is the Raft term in which this node, as leader, committed
	// a barrier: from then on its commit index covers every entry
	// committed by earlier leaders (read index safety).
	readyTerm atomic.Uint64
	// roleChanges counts onRoleChange calls, for monitoring.
	roleChanges atomic.Uint64

	// Map of nodeID → gRPC address for leader discovery.
	peerGRPCAddrs map[string]string
	// Map of nodeID → HTTP address for write forwarding.
	peerHTTPAddrs map[string]string
}

// StartCluster initializes the cluster manager: starts Raft election, and
// automatically starts/stops gRPC replication server or client based on role.
//
// Requirements:
//   - The DB must be opened with EnableWAL: true.
//   - All cluster nodes should use the same ShardCount.
//
// The DB's role is initially set to "follower" (safe default that rejects
// writes until election completes). Once Raft elects a leader, the role
// is updated automatically via the OnRoleChange callback.
func StartCluster(db *graphdb.DB, cfg ClusterConfig) (*ClusterManager, error) {
	// Validate required fields.
	if cfg.NodeID == "" {
		return nil, fmt.Errorf("cluster: NodeID is required")
	}
	if cfg.RaftBindAddr == "" {
		return nil, fmt.Errorf("cluster: RaftBindAddr is required")
	}
	if cfg.Replication == "" {
		cfg.Replication = ReplicationWAL
	}
	if err := checkClusterTLS(cfg.ClusterTLS); err != nil {
		return nil, err
	}
	raftMode := cfg.Replication == ReplicationRaft
	if !raftMode && cfg.Replication != ReplicationWAL {
		return nil, fmt.Errorf("cluster: unknown replication mode %q (want wal or raft)", cfg.Replication)
	}
	if cfg.GRPCAddr == "" && !raftMode {
		return nil, fmt.Errorf("cluster: GRPCAddr is required")
	}
	if cfg.RaftDataDir == "" {
		return nil, fmt.Errorf("cluster: RaftDataDir is required")
	}
	if raftMode {
		if err := checkRaftStartable(db); err != nil {
			return nil, err
		}
		if db.WAL() != nil {
			return nil, fmt.Errorf("cluster: Raft replication replaces the WAL; open the DB with EnableWAL = false")
		}
		if db.ShardCount() != 1 {
			return nil, fmt.Errorf("cluster: Raft replication requires ShardCount = 1")
		}
		if cfg.WriteDurability == graphdb.DurabilityDefault {
			cfg.WriteDurability = graphdb.DurabilityMajority
		}
	} else if db.WAL() == nil {
		return nil, fmt.Errorf("cluster: WAL must be enabled (Options.EnableWAL = true)")
	}

	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}

	// Build peer address maps (self + peers).
	peerGRPCAddrs := make(map[string]string)
	peerHTTPAddrs := make(map[string]string)
	peerGRPCAddrs[cfg.NodeID] = cfg.GRPCAddr
	peerHTTPAddrs[cfg.NodeID] = cfg.HTTPAddr

	var raftPeers []PeerConfig
	for _, p := range cfg.Peers {
		peerGRPCAddrs[p.ID] = p.GRPCAddr
		peerHTTPAddrs[p.ID] = p.HTTPAddr
		// Skip self — the election bootstrap already adds the current node.
		if p.ID == cfg.NodeID {
			continue
		}
		raftPeers = append(raftPeers, PeerConfig{ID: p.ID, Addr: p.RaftAddr})
	}

	// Start in follower mode (safe default until election completes).
	db.SetRole("follower")

	// Create the query router. It will be updated with the leader's HTTP
	// address whenever the election callback fires.
	router := NewRouter(db,
		WithRouterLogger(log.With("component", "router")),
		WithPeerAuth(cfg.NodeToken, cfg.HTTPTransport),
	)

	cm := &ClusterManager{
		db:            db,
		config:        cfg,
		log:           log,
		applier:       graphdb.NewApplier(db),
		router:        router,
		peerGRPCAddrs: peerGRPCAddrs,
		peerHTTPAddrs: peerHTTPAddrs,
	}

	// Start Raft election.
	advertiseAddr := cfg.RaftAdvertiseAddr
	if advertiseAddr == "" {
		advertiseAddr = cfg.RaftBindAddr
	}

	// Hold cm.mu until cm.election is assigned: the role-change callback
	// runs on the election's goroutine (possibly before NewElection returns)
	// and dereferences cm.election under cm.mu.
	var fsm raft.FSM
	if raftMode {
		cm.fsm = newDataFSM(db, log)
		fsm = cm.fsm
	}
	cm.mu.Lock()
	var skipRestore func(raft.SnapshotStore) bool
	if raftMode {
		skipRestore = localStateCoversSnapshot(db, log)
	}
	election, err := NewElection(ElectionConfig{
		FSM:           fsm,
		TLS:           cfg.ClusterTLS,
		Snapshots:     cfg.Snapshots,
		SkipRestore:   skipRestore,
		NodeID:        cfg.NodeID,
		BindAddr:      cfg.RaftBindAddr,
		AdvertiseAddr: advertiseAddr,
		DataDir:       cfg.RaftDataDir,
		Bootstrap:     cfg.Bootstrap,
		Peers:         raftPeers,
		OnRoleChange:  cm.onRoleChange,
		Logger:        log,
	})
	if err != nil {
		cm.mu.Unlock()
		return nil, fmt.Errorf("cluster: start election: %w", err)
	}
	cm.election = election
	cm.mu.Unlock()

	if raftMode {
		cm.proposer = &raftProposer{
			r:                 election.Raft(),
			defaultDurability: cfg.WriteDurability,
			log:               log,
			closed:            make(chan struct{}),
		}
		if err := db.SetRaftProposer(cm.proposer); err != nil {
			election.Close()
			return nil, fmt.Errorf("cluster: %w", err)
		}
		router.setLeaderResolver(func() string {
			id := election.LeaderID()
			if id == "" || id == cfg.NodeID {
				return ""
			}
			return cm.peerHTTP(id)
		})
	}

	log.Info("cluster started",
		"node_id", cfg.NodeID,
		"raft_addr", cfg.RaftBindAddr,
		"grpc_addr", cfg.GRPCAddr,
		"http_addr", cfg.HTTPAddr,
		"bootstrap", cfg.Bootstrap,
		"peers", len(cfg.Peers),
		"replication", cfg.Replication,
	)

	return cm, nil
}

// onRoleChange is the Raft callback triggered when leadership changes.
func (cm *ClusterManager) onRoleChange(isLeader bool) {
	cm.roleChanges.Add(1)
	cm.mu.Lock()
	defer cm.mu.Unlock()

	if isLeader {
		cm.becomeLeader()
	} else {
		cm.becomeFollower()
	}
}

// becomeLeader transitions this node to the leader role.
func (cm *ClusterManager) becomeLeader() {
	cm.log.Info("cluster: transitioning to LEADER")

	// Stop replication client if running (was a follower before).
	if cm.replClient != nil {
		cm.replClient.Stop()
		cm.replClient = nil
	}

	// Switch DB role to leader (enables writes).
	cm.db.SetRole("leader")

	// Update router: this node IS the leader, so clear forwarding address
	// (writes will be handled locally).
	cm.router.SetLeaderHTTPAddr("")

	if cm.raftMode() {
		go cm.leaderBarrier()
		cm.log.Info("cluster: now serving as LEADER (raft replication)")
		return
	}

	// Start gRPC replication server so followers can connect.
	if cm.grpcServer == nil {
		if err := cm.startGRPCServer(); err != nil {
			cm.log.Error("cluster: failed to start gRPC replication server", "error", err)
			return
		}
	}

	cm.log.Info("cluster: now serving as LEADER",
		"grpc_addr", cm.config.GRPCAddr,
	)
}

// becomeFollower transitions this node to the follower role.
func (cm *ClusterManager) becomeFollower() {
	cm.log.Info("cluster: transitioning to FOLLOWER")

	// Switch DB role to follower (rejects writes).
	cm.db.SetRole("follower")

	// Stop gRPC server if running (was leader before).
	cm.stopGRPCServer()

	// Stop existing replication client if any.
	if cm.replClient != nil {
		cm.replClient.Stop()
		cm.replClient = nil
	}

	// Discover the leader's addresses.
	leaderID := cm.election.LeaderID()
	if cm.raftMode() {
		// Data arrives through the Raft log; only write forwarding needs
		// the leader's address.
		cm.router.SetLeaderHTTPAddr(cm.peerHTTP(leaderID))
		cm.log.Info("cluster: now FOLLOWER (raft replication)", "leader_id", leaderID)
		return
	}
	leaderGRPC, ok := cm.peerGRPCAddrs[leaderID]
	if !ok || leaderGRPC == "" {
		cm.log.Warn("cluster: leader gRPC address unknown, will retry on next leadership change",
			"leader_id", leaderID,
		)
		return
	}

	// Update router with the leader's HTTP address for write forwarding.
	leaderHTTP := cm.peerHTTPAddrs[leaderID]
	cm.router.SetLeaderHTTPAddr(leaderHTTP)
	if leaderHTTP != "" {
		cm.log.Info("cluster: router updated with leader HTTP address",
			"leader_id", leaderID,
			"leader_http", leaderHTTP,
		)
	}

	// Each node's WAL is its own LSN space: resume from the watermark we
	// reached on THIS leader's WAL (0 if we never followed it). Resetting
	// to 0 unconditionally (old behaviour) replayed the leader's entire WAL
	// over existing data on every follower restart.
	cm.applier.SwitchSource(leaderID)

	// Start replication client pointing to the new leader.
	cm.replClient = NewClient(
		leaderGRPC,
		cm.applier,
		WithFollowerID(cm.config.NodeID),
		WithClientLogger(cm.log),
		WithClientTLS(cm.config.ClusterTLS),
	)
	cm.replClient.Start()

	cm.log.Info("cluster: now replicating as FOLLOWER",
		"leader_id", leaderID,
		"leader_grpc", leaderGRPC,
	)
}

// startGRPCServer creates and starts the gRPC replication server.
func (cm *ClusterManager) startGRPCServer() error {
	lis, err := net.Listen("tcp", cm.config.GRPCAddr)
	if err != nil {
		return fmt.Errorf("listen gRPC %s: %w", cm.config.GRPCAddr, err)
	}

	cm.grpcLis = lis
	var opts []grpc.ServerOption
	if cm.config.ClusterTLS != nil {
		opts = append(opts, grpc.Creds(credentials.NewTLS(cm.config.ClusterTLS)))
	}
	cm.grpcServer = grpc.NewServer(opts...)

	replServer := NewServer(cm.db, cm.db.WAL(), WithLogger(cm.log))
	pb.RegisterReplicationServiceServer(cm.grpcServer, replServer)

	go func() {
		if err := cm.grpcServer.Serve(lis); err != nil {
			// Serve returns ErrServerStopped on graceful stop, which is expected.
			cm.log.Debug("cluster: gRPC server stopped", "error", err)
		}
	}()

	return nil
}

// stopGRPCServer stops the gRPC server.
// Uses Stop() (not GracefulStop()) because followers have long-running
// streaming RPCs that would block GracefulStop() indefinitely.
func (cm *ClusterManager) stopGRPCServer() {
	if cm.grpcServer != nil {
		cm.grpcServer.Stop()
		cm.grpcServer = nil
	}
	if cm.grpcLis != nil {
		cm.grpcLis.Close()
		cm.grpcLis = nil
	}
}

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

func (cm *ClusterManager) raftMode() bool { return cm.config.Replication == ReplicationRaft }

// ReplicationMode returns "wal" or "raft".
func (cm *ClusterManager) ReplicationMode() string { return cm.config.Replication }

// RaftAppliedIndex returns the last Raft index applied to the local
// database (raft mode), and the Raft commit index this node knows of.
func (cm *ClusterManager) RaftAppliedIndex() (applied, commit uint64) {
	if !cm.raftMode() {
		return 0, 0
	}
	return cm.db.RaftAppliedIndex(), cm.election.Raft().CommitIndex()
}

// RaftGauges returns the state of Raft for monitoring (raft mode).
func (cm *ClusterManager) RaftGauges() map[string]float64 {
	if !cm.raftMode() {
		return nil
	}
	r := cm.election.Raft()
	applied, commit := cm.RaftAppliedIndex()
	b := func(v bool) float64 {
		if v {
			return 1
		}
		return 0
	}
	leader := cm.IsLeader()
	g := map[string]float64{
		"is_leader": b(leader), "has_leader": b(cm.LeaderID() != ""), "role_changes": float64(cm.roleChanges.Load()),
		"commit_index": float64(commit), "applied_index": float64(applied), "apply_lag": float64(cm.applyLag(commit)),
	}
	if term, err := strconv.ParseFloat(r.Stats()["term"], 64); err == nil {
		g["term"] = term
	}
	g["last_contact_seconds"] = 0
	if t := r.LastContact(); !leader && !t.IsZero() {
		g["last_contact_seconds"] = time.Since(t).Seconds()
	}
	if m, err := cm.Members(); err == nil {
		g["peers"] = float64(len(m) - 1)
	}
	return g
}

// applyLag is how many committed entries the state machine has not seen. The
// database's own index does not count entries without data (elections).
func (cm *ClusterManager) applyLag(commit uint64) uint64 {
	if seen := cm.election.Raft().AppliedIndex(); seen < commit {
		return commit - seen
	}
	return 0
}

// Router returns the query router that handles read/write splitting
// and write forwarding to the leader.
func (cm *ClusterManager) Router() *Router {
	return cm.router
}

// Election returns the underlying Raft election module.
func (cm *ClusterManager) Election() *Election {
	return cm.election
}

// Applier returns the WAL applier used by the replication client.
func (cm *ClusterManager) Applier() *graphdb.Applier {
	return cm.applier
}

// NodeID returns this node's unique identifier.
func (cm *ClusterManager) NodeID() string {
	return cm.config.NodeID
}

// IsLeader returns true if this node is currently the Raft leader.
func (cm *ClusterManager) IsLeader() bool {
	return cm.election.IsLeader()
}

// LeaderID returns the ID of the current leader, or empty if unknown.
func (cm *ClusterManager) LeaderID() string {
	return cm.election.LeaderID()
}

// Peers returns the configured cluster peers.
func (cm *ClusterManager) Peers() []ClusterPeer {
	return cm.config.Peers
}

// HTTPAddr returns this node's HTTP address.
func (cm *ClusterManager) HTTPAddr() string {
	return cm.config.HTTPAddr
}

// GRPCAddr returns this node's gRPC address.
func (cm *ClusterManager) GRPCAddr() string {
	return cm.config.GRPCAddr
}

// RaftAddr returns this node's Raft address.
func (cm *ClusterManager) RaftAddr() string {
	if cm.config.RaftAdvertiseAddr != "" {
		return cm.config.RaftAdvertiseAddr
	}
	return cm.config.RaftBindAddr
}

// PeerHTTPAddrs returns a map of nodeID → HTTP address for all known peers (including self).
func (cm *ClusterManager) PeerHTTPAddrs() map[string]string {
	// Return a copy to avoid concurrent map access.
	m := make(map[string]string, len(cm.peerHTTPAddrs))
	if cm.raftMode() {
		// Members added at runtime; only current members are listed.
		for id, addr := range cm.db.RaftPeers() {
			m[id] = addr
		}
	}
	for k, v := range cm.peerHTTPAddrs {
		if v != "" || m[k] == "" {
			m[k] = v
		}
	}
	if cm.raftMode() {
		if members, err := cm.Members(); err == nil {
			keep := map[string]bool{}
			for _, mem := range members {
				keep[mem.ID] = true
			}
			for id := range m {
				if !keep[id] {
					delete(m, id)
				}
			}
		}
	}
	return m
}

// peerHTTP returns a member's HTTP address: from the start-up peer list,
// else from the replicated member addresses (Raft mode).
func (cm *ClusterManager) peerHTTP(id string) string {
	if a := cm.peerHTTPAddrs[id]; a != "" {
		return a
	}
	if cm.raftMode() {
		return cm.db.RaftPeers()[id]
	}
	return ""
}

// WALLastLSN returns the last WAL LSN on this node.
// This is meaningful for leaders (shows how far the WAL has progressed).
func (cm *ClusterManager) WALLastLSN() uint64 {
	if w := cm.db.WAL(); w != nil {
		return w.LastLSN()
	}
	return 0
}

// AppliedLSN returns the last applied LSN on this node.
// This is meaningful for followers (shows how far replication has progressed).
func (cm *ClusterManager) AppliedLSN() uint64 {
	if cm.applier != nil {
		return cm.applier.AppliedLSN()
	}
	return 0
}

// Close shuts down the cluster manager, stopping the replication client,
// gRPC server, and Raft election.
func (cm *ClusterManager) Close() error {
	cm.mu.Lock()
	defer cm.mu.Unlock()

	// Stop replication client.
	if cm.replClient != nil {
		cm.replClient.Stop()
		cm.replClient = nil
	}

	// Persist the replication watermark so a restart resumes from the last
	// applied LSN instead of re-applying the entire WAL (which double-counts).
	if cm.applier != nil {
		cm.applier.PersistAppliedLSN()
	}

	// Stop gRPC server.
	cm.stopGRPCServer()

	// Stop election. In raft mode, close the proposer first so writes fail
	// fast instead of proposing to a stopped Raft node. It stays installed:
	// without one, the database would take writes as a standalone database and
	// confirm what no other node has.
	if cm.raftMode() {
		if cm.proposer != nil {
			close(cm.proposer.closed)
		}
	}
	if cm.election != nil {
		cm.election.Close()
	}

	cm.log.Info("cluster stopped", "node_id", cm.config.NodeID)
	return nil
}

// ---------------------------------------------------------------------------
// Peer parsing helpers
// ---------------------------------------------------------------------------

// ParsePeers parses a comma-separated peer list. Two formats are supported:
//
// 3-part (without HTTP):
//
//	"id@raft_addr@grpc_addr"
//
// 4-part (with HTTP address for write forwarding):
//
//	"id@raft_addr@grpc_addr@http_addr"
//
// Examples:
//
//	"node2@10.0.1.2:7000@10.0.1.2:7001"
//	"node2@10.0.1.2:7000@10.0.1.2:7001@http://10.0.1.2:7474"
func ParsePeers(s string) ([]ClusterPeer, error) {
	if s == "" {
		return nil, nil
	}

	parts := strings.Split(s, ",")
	peers := make([]ClusterPeer, 0, len(parts))

	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}

		fields := strings.Split(p, "@")
		if len(fields) < 3 || len(fields) > 4 {
			return nil, fmt.Errorf("invalid peer format %q: expected id@raft_addr@grpc_addr[@http_addr]", p)
		}

		peer := ClusterPeer{
			ID:       fields[0],
			RaftAddr: fields[1],
			GRPCAddr: fields[2],
		}
		if len(fields) == 4 {
			peer.HTTPAddr = fields[3]
		}

		peers = append(peers, peer)
	}

	return peers, nil
}
