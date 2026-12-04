package replication

import (
	"context"
	"fmt"
	"time"

	"github.com/hashicorp/raft"
	graphdb "github.com/mstrYoda/goraphdb"
)

// ---------------------------------------------------------------------------
// Membership and snapshots (Raft mode, design 0001 §7)
//
// A new node starts empty without -bootstrap and asks the cluster to add it
// (Join). The leader records the node's HTTP address in the replicated
// state, then adds it as a voter; Raft sends it the latest snapshot and the
// log after it.
// ---------------------------------------------------------------------------

// Member is one server in the Raft configuration.
type Member struct {
	ID       string `json:"id"`
	RaftAddr string `json:"raft_addr"`
	HTTPAddr string `json:"http_addr,omitempty"`
	Voter    bool   `json:"voter"`
	Leader   bool   `json:"leader"`
}

// Members returns the current Raft configuration.
func (cm *ClusterManager) Members() ([]Member, error) {
	r := cm.election.Raft()
	f := r.GetConfiguration()
	if err := f.Error(); err != nil {
		return nil, err
	}
	leader := cm.election.LeaderID()
	var out []Member
	for _, s := range f.Configuration().Servers {
		id := string(s.ID)
		http := cm.config.HTTPAddr
		if id != cm.config.NodeID {
			http = cm.peerHTTP(id)
		}
		out = append(out, Member{
			ID: id, RaftAddr: string(s.Address), HTTPAddr: http,
			Voter: s.Suffrage == raft.Voter, Leader: id == leader,
		})
	}
	return out, nil
}

// ClusterMembers returns Members() for the HTTP API.
func (cm *ClusterManager) ClusterMembers() (any, error) { return cm.Members() }

// Join adds a node to the cluster as a voter (leader only; Raft mode).
// Joining a node that is already a member with the same address is a no-op.
func (cm *ClusterManager) Join(ctx context.Context, id, raftAddr, httpAddr string) error {
	if !cm.raftMode() {
		return fmt.Errorf("cluster: join is only supported in raft replication mode")
	}
	if id == "" || raftAddr == "" {
		return fmt.Errorf("cluster: join needs a node ID and a Raft address")
	}
	if !cm.IsLeader() {
		return fmt.Errorf("%w: join must be sent to the leader", graphdb.ErrReadOnlyReplica)
	}
	if cm.db.RaftMigrated() && cm.election.LatestSnapshotIndex() == 0 {
		// The migrated data is not in the log: a new member must receive it
		// as a snapshot.
		return fmt.Errorf("cluster: migrated database has no snapshot yet; run -migrate-to-raft to completion first")
	}
	if httpAddr != "" {
		if err := cm.db.SetRaftPeer(ctx, id, httpAddr); err != nil {
			return fmt.Errorf("cluster: record member address: %w", err)
		}
	}
	f := cm.election.Raft().AddVoter(raft.ServerID(id), raft.ServerAddress(raftAddr), 0, 10*time.Second)
	if err := f.Error(); err != nil {
		return fmt.Errorf("cluster: add voter %s: %w", id, mapRaftError(err))
	}
	cm.log.Info("cluster: member added", "id", id, "raft_addr", raftAddr, "http_addr", httpAddr)
	return nil
}

// Leave removes a node from the cluster (leader only; Raft mode).
func (cm *ClusterManager) Leave(ctx context.Context, id string) error {
	if !cm.raftMode() {
		return fmt.Errorf("cluster: leave is only supported in raft replication mode")
	}
	if !cm.IsLeader() {
		return fmt.Errorf("%w: leave must be sent to the leader", graphdb.ErrReadOnlyReplica)
	}
	f := cm.election.Raft().RemoveServer(raft.ServerID(id), 0, 10*time.Second)
	if err := f.Error(); err != nil {
		return fmt.Errorf("cluster: remove %s: %w", id, mapRaftError(err))
	}
	if err := cm.db.SetRaftPeer(ctx, id, ""); err != nil {
		cm.log.Warn("cluster: could not clear removed member's address", "id", id, "error", err)
	}
	cm.log.Info("cluster: member removed", "id", id)
	return nil
}

// Snapshot takes a Raft snapshot now and compacts the log (Raft mode).
func (cm *ClusterManager) Snapshot() error {
	if !cm.raftMode() {
		return fmt.Errorf("cluster: snapshots are only supported in raft replication mode")
	}
	return cm.election.Raft().Snapshot().Error()
}

// checkRaftStartable refuses to start Raft replication on a database that
// holds data the Raft log does not describe: followers would never receive
// it. Such a database must be converted with MigrateToRaft first.
func checkRaftStartable(db *graphdb.DB) error {
	if db.RaftAppliedIndex() == 0 && !db.RaftMigrated() && (db.NodeCount() > 0 || db.EdgeCount() > 0) {
		return fmt.Errorf("cluster: this database already holds data that was not written through Raft; " +
			"convert it first with graphdb-ui -migrate-to-raft (see README, Raft Replication Mode)")
	}
	return nil
}

// FinishMigration turns a database produced by graphdb.MigrateToRaft into
// the first member of a new Raft cluster: it bootstraps a single-member
// configuration with cfg's node ID and Raft address, then takes a snapshot
// that replaces the whole log, so members that join later receive the
// migrated data as a snapshot. Run it once, with the node otherwise stopped;
// then start the node normally and add the others with Join.
func FinishMigration(db *graphdb.DB, cfg ClusterConfig) error {
	if !db.RaftMigrated() {
		return fmt.Errorf("cluster: database was not produced by MigrateToRaft")
	}
	cfg.Replication = ReplicationRaft
	cfg.Bootstrap = true
	cfg.Peers = nil
	cm, err := StartCluster(db, cfg)
	if err != nil {
		return err
	}
	defer cm.Close()
	r := cm.election.Raft()
	deadline := time.Now().Add(30 * time.Second)
	for r.State() != raft.Leader {
		if time.Now().After(deadline) {
			return fmt.Errorf("cluster: single-member cluster elected no leader")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err := r.Barrier(30 * time.Second).Error(); err != nil {
		return fmt.Errorf("cluster: barrier: %w", err)
	}
	orig := r.ReloadableConfig()
	full := orig
	full.TrailingLogs = 0 // drop every log entry the snapshot covers
	if err := r.ReloadConfig(full); err != nil {
		return err
	}
	defer r.ReloadConfig(orig)
	if err := r.Snapshot().Error(); err != nil {
		return fmt.Errorf("cluster: snapshot: %w", err)
	}
	cm.log.Info("cluster: migration finished; snapshot taken", "snapshot_index", cm.election.LatestSnapshotIndex())
	return nil
}
