package replication

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/raft"
	graphdb "github.com/mstrYoda/goraphdb"
)

// ---------------------------------------------------------------------------
// Raft replication mode (design 0001)
//
// The Raft log carries every mutation. dataFSM hands committed entries to
// graphdb.DB.ApplyRaftBatch on every node; raftProposer submits commands on
// the leader. The WAL and gRPC log shipping are not used in this mode.
// ---------------------------------------------------------------------------

// Replication modes.
const (
	ReplicationWAL  = "wal"
	ReplicationRaft = "raft"
)

// dataFSM adapts graphdb's state machine to raft.BatchingFSM.
type dataFSM struct {
	db  *graphdb.DB
	log *slog.Logger

	// seen is the highest log index handed to this FSM (commands and
	// configuration entries; Raft never passes no-op or barrier entries).
	// Reads wait on it: raft.AppliedIndex only says an entry was dispatched,
	// not that the FSM finished applying it.
	seen     atomic.Uint64
	notifyMu sync.Mutex
	notify   chan struct{} // closed and replaced whenever seen advances
}

var _ raft.BatchingFSM = (*dataFSM)(nil)

func newDataFSM(db *graphdb.DB, log *slog.Logger) *dataFSM {
	return &dataFSM{db: db, log: log, notify: make(chan struct{})}
}

// advance records that every entry up to index has been applied.
func (f *dataFSM) advance(index uint64) {
	if index <= f.seen.Load() {
		return
	}
	f.seen.Store(index)
	f.notifyMu.Lock()
	close(f.notify)
	f.notify = make(chan struct{})
	f.notifyMu.Unlock()
}

// changed returns a channel closed the next time seen advances.
func (f *dataFSM) changed() <-chan struct{} {
	f.notifyMu.Lock()
	defer f.notifyMu.Unlock()
	return f.notify
}

func (f *dataFSM) Apply(l *raft.Log) interface{} {
	return f.ApplyBatch([]*raft.Log{l})[0]
}

func (f *dataFSM) ApplyBatch(logs []*raft.Log) []interface{} {
	if len(logs) > 0 {
		defer f.advance(logs[len(logs)-1].Index)
	}
	out := make([]interface{}, len(logs))
	entries := make([]graphdb.RaftEntry, 0, len(logs))
	pos := make([]int, 0, len(logs))
	for i, l := range logs {
		if l.Type != raft.LogCommand {
			continue // configuration changes etc. carry no data
		}
		entries = append(entries, graphdb.RaftEntry{Index: l.Index, Data: l.Data})
		pos = append(pos, i)
	}
	if len(entries) == 0 {
		return out
	}
	for j, r := range f.db.ApplyRaftBatch(entries) {
		out[pos[j]] = r
	}
	return out
}

// Snapshot captures the database at the current applied index. Raft calls
// it on the FSM goroutine; Persist then streams it concurrently with new
// applies (bbolt MVCC).
func (f *dataFSM) Snapshot() (raft.FSMSnapshot, error) {
	sn, err := f.db.RaftSnapshot()
	if err != nil {
		return nil, err
	}
	return &dbSnapshot{sn: sn, log: f.log}, nil
}

// Restore replaces the database with a snapshot (a new or lagging node
// receiving InstallSnapshot, or start-up when the local file is older than
// the latest snapshot).
func (f *dataFSM) Restore(rc io.ReadCloser) error {
	defer rc.Close()
	if err := f.db.RestoreRaftSnapshot(rc); err != nil {
		f.log.Error("raft: snapshot restore failed", "error", err)
		return err
	}
	return nil
}

type dbSnapshot struct {
	sn  *graphdb.RaftSnapshot
	log *slog.Logger
}

func (s *dbSnapshot) Persist(sink raft.SnapshotSink) error {
	start := time.Now()
	n, err := s.sn.WriteTo(sink)
	if err != nil {
		sink.Cancel()
		return err
	}
	if err := sink.Close(); err != nil {
		return err
	}
	s.log.Info("raft: snapshot persisted", "id", sink.ID(), "applied_index", s.sn.AppliedIndex(),
		"bytes", n, "took", time.Since(start).Round(time.Millisecond))
	return nil
}

func (s *dbSnapshot) Release() { s.sn.Release() }

// localStateCoversSnapshot reports whether the database file already
// includes the latest snapshot's state, so Raft need not restore it at
// start-up (restoring rewrites the whole file). False if the file is older,
// e.g. after a crash with -storage-sync nosync lost recent commits.
func localStateCoversSnapshot(db *graphdb.DB, log *slog.Logger) func(raft.SnapshotStore) bool {
	return func(store raft.SnapshotStore) bool {
		snaps, err := store.List()
		if err != nil || len(snaps) == 0 {
			return true
		}
		_, rc, err := store.Open(snaps[0].ID)
		if err != nil {
			log.Warn("raft: cannot open latest snapshot; restoring it", "error", err)
			return false
		}
		defer rc.Close()
		snapApplied, err := graphdb.ReadRaftSnapshotHeader(rc)
		if err != nil {
			log.Warn("raft: unreadable snapshot header; restoring it", "error", err)
			return false
		}
		local := db.RaftAppliedIndex()
		if local >= snapApplied {
			return true
		}
		log.Warn("raft: local database is older than the latest snapshot; restoring the snapshot",
			"local_applied", local, "snapshot_applied", snapApplied)
		return false
	}
}

// raftProposer implements graphdb.RaftProposer on top of raft.Apply.
type raftProposer struct {
	r                 *raft.Raft
	defaultDurability graphdb.WriteDurability
	log               *slog.Logger
	// closed is closed when the cluster manager shuts Raft down.
	closed chan struct{}
}

const defaultProposeTimeout = 10 * time.Second

func (p *raftProposer) Propose(ctx context.Context, cmd []byte, d graphdb.WriteDurability) (graphdb.RaftResult, error) {
	if d == graphdb.DurabilityDefault {
		d = p.defaultDurability
	}
	select {
	case <-p.closed:
		return graphdb.RaftResult{}, fmt.Errorf("%w: this node left the cluster", graphdb.ErrReadOnlyReplica)
	default:
	}
	if p.r.State() != raft.Leader {
		return graphdb.RaftResult{}, fmt.Errorf("%w: not the Raft leader", graphdb.ErrReadOnlyReplica)
	}
	timeout := defaultProposeTimeout
	if dl, ok := ctx.Deadline(); ok {
		timeout = time.Until(dl)
		if timeout <= 0 {
			return graphdb.RaftResult{}, ctx.Err()
		}
	}
	f := p.r.Apply(cmd, timeout)

	if d == graphdb.DurabilityAsync {
		go func() {
			if err := f.Error(); err != nil {
				p.log.Warn("raft: async write not committed", "error", err)
			} else if res, ok := f.Response().(graphdb.RaftResult); ok && res.Err != nil {
				p.log.Warn("raft: async write rejected by state machine", "index", res.Index, "error", res.Err)
			}
		}()
		return graphdb.RaftResult{}, nil
	}

	// Resolves after a majority stored the entry AND this node's FSM
	// applied it, so the leader reads its own write afterwards.
	//
	// Never wait on the future unbounded: with BatchApplyCh, a proposal
	// still buffered in Raft's apply channel when Raft shuts down is never
	// resolved. The Apply timeout only bounds enqueueing.
	done := make(chan error, 1)
	go func() { done <- f.Error() }()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case err := <-done:
		if err != nil {
			return graphdb.RaftResult{}, mapRaftError(err)
		}
	case <-timer.C:
		return graphdb.RaftResult{}, fmt.Errorf("%w: not applied within %s", graphdb.ErrWriteOutcomeUnknown, timeout)
	case <-p.closed:
		return graphdb.RaftResult{}, fmt.Errorf("%w: node shutting down", graphdb.ErrWriteOutcomeUnknown)
	}
	res, ok := f.Response().(graphdb.RaftResult)
	if !ok {
		return graphdb.RaftResult{}, fmt.Errorf("replication: unexpected FSM response %T", f.Response())
	}
	return res, res.Err
}

func mapRaftError(err error) error {
	switch {
	case errors.Is(err, raft.ErrNotLeader):
		return fmt.Errorf("%w: %v", graphdb.ErrReadOnlyReplica, err)
	case errors.Is(err, raft.ErrLeadershipLost), errors.Is(err, raft.ErrLeadershipTransferInProgress):
		// The entry may still commit under the next leader.
		return fmt.Errorf("%w: %v", graphdb.ErrWriteOutcomeUnknown, err)
	case errors.Is(err, raft.ErrRaftShutdown):
		return fmt.Errorf("%w: %v", graphdb.ErrReadOnlyReplica, err)
	}
	return err
}
