package replication

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/hashicorp/raft"
	graphdb "github.com/mstrYoda/goraphdb"
)

// ---------------------------------------------------------------------------
// Read consistency (design 0001 §8, Raft mode)
//
//   leader            ReadBarrier on the leader: confirm leadership with a
//                     heartbeat round (VerifyLeader) and wait until the local
//                     state machine applied the read index. Linearizable.
//   read-your-writes  WaitApplied(token) on any node: the token is the Raft
//                     index returned by the client's writes.
//   stale             no wait.
// ---------------------------------------------------------------------------

// ErrReadTimeout is returned when the local state machine did not reach the
// requested index in time (lagging or partitioned replica).
var ErrReadTimeout = errors.New("replication: replica did not catch up in time")

// DefaultReadWait bounds how long a read waits for the local replica.
const DefaultReadWait = 5 * time.Second

// leaderBarrier commits a barrier entry at the start of a leadership term.
// Until it is applied, the leader's commit index may not yet cover entries
// committed by the previous leader, so reads use the last log index instead.
func (cm *ClusterManager) leaderBarrier() {
	r := cm.election.Raft()
	term := r.CurrentTerm()
	if err := r.Barrier(10 * time.Second).Error(); err != nil {
		cm.log.Warn("cluster: leader barrier failed", "error", err)
		return
	}
	cm.readyTerm.Store(term)
	cm.publishPeerAddrs()
}

// publishPeerAddrs records this node's and the configured peers' HTTP
// addresses in the replicated state, so members that joined later (and know
// no peer list) can forward writes and reads to whichever node leads.
func (cm *ClusterManager) publishPeerAddrs() {
	known := cm.db.RaftPeers()
	want := map[string]string{cm.config.NodeID: cm.config.HTTPAddr}
	for _, p := range cm.config.Peers {
		want[p.ID] = p.HTTPAddr
	}
	for id, addr := range want {
		if addr == "" || known[id] == addr {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		err := cm.db.SetRaftPeer(ctx, id, addr)
		cancel()
		if err != nil {
			cm.log.Warn("cluster: could not record member address", "id", id, "error", err)
			return
		}
	}
}

// ReadBarrier makes a linearizable read possible on this node: it returns
// nil once this node is confirmed leader and has applied every entry that
// was committed before the call. Returns graphdb.ErrReadOnlyReplica
// (wrapped) when this node is not the leader.
func (cm *ClusterManager) ReadBarrier(ctx context.Context) error {
	if !cm.raftMode() {
		return nil
	}
	r := cm.election.Raft()
	if r.State() != raft.Leader {
		return fmt.Errorf("%w: not the Raft leader", graphdb.ErrReadOnlyReplica)
	}
	term := r.CurrentTerm()
	readIndex := r.LastIndex() // covers everything committed so far
	if cm.readyTerm.Load() == term {
		readIndex = r.CommitIndex()
	}
	if err := r.VerifyLeader().Error(); err != nil {
		return fmt.Errorf("%w: %v", graphdb.ErrReadOnlyReplica, err)
	}
	if r.CurrentTerm() != term {
		return fmt.Errorf("%w: leadership changed during read", graphdb.ErrReadOnlyReplica)
	}
	return cm.WaitApplied(ctx, readIndex)
}

// WaitApplied blocks until this node's state machine has applied every
// entry up to index, ctx is done, or DefaultReadWait passes.
func (cm *ClusterManager) WaitApplied(ctx context.Context, index uint64) error {
	if !cm.raftMode() || index == 0 {
		return nil
	}
	f, r := cm.fsm, cm.election.Raft()
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, DefaultReadWait)
		defer cancel()
	}
	target := index
	resolved := false
	for {
		if f.seen.Load() >= target {
			return nil
		}
		// Once Raft dispatched everything up to target, entries that never
		// reach the FSM (no-ops, barriers) cannot be waited for: wait for
		// the last one that does instead.
		if !resolved && r.AppliedIndex() >= target {
			target = cm.lastFSMEntry(target)
			resolved = true
			continue
		}
		ch := f.changed()
		if f.seen.Load() >= target {
			return nil
		}
		select {
		case <-ch:
		case <-time.After(5 * time.Millisecond):
		case <-ctx.Done():
			return fmt.Errorf("%w: applied %d, need %d", ErrReadTimeout, f.seen.Load(), index)
		}
	}
}

// lastFSMEntry returns the highest index ≤ index whose entry is handed to
// the FSM (command or configuration), or 0 if the entries are compacted into
// a snapshot (which the FSM state already includes).
func (cm *ClusterManager) lastFSMEntry(index uint64) uint64 {
	if index <= cm.election.LatestSnapshotIndex() {
		return 0 // the database state includes the snapshot
	}
	store := cm.election.logStore
	for i := index; i > 0; i-- {
		var l raft.Log
		if err := store.GetLog(i, &l); err != nil {
			return 0
		}
		if l.Type == raft.LogCommand || l.Type == raft.LogConfiguration {
			return i
		}
	}
	return 0
}
