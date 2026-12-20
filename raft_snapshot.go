package graphdb

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	bolt "go.etcd.io/bbolt"
)

// ---------------------------------------------------------------------------
// Raft snapshots (design 0001 §7, P3)
//
// A snapshot is the database file as of an applied Raft index:
//
//	magic (8 bytes) | applied index (8 bytes, big endian) | bbolt file
//
// Raft takes one periodically and then deletes the log entries it covers.
// A node that is missing those entries (new, wiped, or far behind) receives
// the snapshot (InstallSnapshot) and RestoreRaftSnapshot swaps it in.
// ---------------------------------------------------------------------------

var raftSnapshotMagic = [8]byte{'G', 'D', 'B', 'S', 'N', 'A', 'P', 1}

// ErrBadSnapshot is returned for data that is not a goraphdb Raft snapshot.
var ErrBadSnapshot = errors.New("graphdb: not a raft snapshot")

// RaftSnapshot is a consistent, point-in-time view of the database taken at
// an applied index. It must be released.
type RaftSnapshot struct {
	tx      *bolt.Tx
	applied uint64
	release func()
	once    sync.Once
}

// RaftSnapshot captures the current state. It is cheap (a bbolt read
// transaction); WriteTo does the copying. Must be called between applies
// (Raft calls it on the FSM goroutine).
func (db *DB) RaftSnapshot() (*RaftSnapshot, error) {
	if len(db.shards) != 1 {
		return nil, fmt.Errorf("graphdb: Raft snapshots require ShardCount = 1")
	}
	db.raftFSM.mu.Lock()
	defer db.raftFSM.mu.Unlock()
	s := db.shards[0]
	// Held until Release: compaction or a restore must not swap the file
	// under the open read transaction.
	s.swapMu.RLock()
	tx, err := s.bdb().Begin(false)
	if err != nil {
		s.swapMu.RUnlock()
		return nil, err
	}
	return &RaftSnapshot{tx: tx, applied: db.raftFSM.applied, release: s.swapMu.RUnlock}, nil
}

// AppliedIndex is the last Raft index the snapshot includes.
func (sn *RaftSnapshot) AppliedIndex() uint64 { return sn.applied }

// WriteTo streams the snapshot.
func (sn *RaftSnapshot) WriteTo(w io.Writer) (int64, error) {
	var hdr [16]byte
	copy(hdr[:8], raftSnapshotMagic[:])
	binary.BigEndian.PutUint64(hdr[8:], sn.applied)
	if _, err := w.Write(hdr[:]); err != nil {
		return 0, err
	}
	n, err := sn.tx.WriteTo(w)
	return n + 16, err
}

// Release ends the read transaction. Safe to call more than once.
func (sn *RaftSnapshot) Release() {
	sn.once.Do(func() {
		_ = sn.tx.Rollback()
		sn.release()
	})
}

// ReadRaftSnapshotHeader reads the header of a snapshot stream and returns
// the applied index it was taken at. The stream is left at the bbolt data.
func ReadRaftSnapshotHeader(r io.Reader) (uint64, error) {
	var hdr [16]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, fmt.Errorf("%w: %v", ErrBadSnapshot, err)
	}
	if !bytes.Equal(hdr[:8], raftSnapshotMagic[:]) {
		return 0, ErrBadSnapshot
	}
	return binary.BigEndian.Uint64(hdr[8:]), nil
}

// RestoreRaftSnapshot replaces the whole database with a snapshot stream
// and reloads all derived in-memory state (counters, index and constraint
// registries, applied index, caches). Reads running during the swap wait
// for it and then read the new file (see shard.view).
func (db *DB) RestoreRaftSnapshot(r io.Reader) error {
	if len(db.shards) != 1 {
		return fmt.Errorf("graphdb: Raft snapshots require ShardCount = 1")
	}
	applied, err := ReadRaftSnapshotHeader(r)
	if err != nil {
		return err
	}
	s := db.shards[0]

	// 1. Write the new file next to the old one and check it opens.
	tmp := s.path + ".restore.tmp"
	if err := writeFileSync(tmp, r); err != nil {
		os.Remove(tmp)
		return fmt.Errorf("graphdb: restore: %w", err)
	}
	chk, err := bolt.Open(tmp, 0600, &bolt.Options{ReadOnly: true})
	if err != nil {
		os.Remove(tmp)
		return fmt.Errorf("graphdb: restore: snapshot is not a valid database: %w", err)
	}
	chk.Close()

	// 2. Swap it in. No apply, snapshot or compaction runs meanwhile.
	db.raftFSM.mu.Lock()
	defer db.raftFSM.mu.Unlock()
	s.swapMu.Lock()
	if err := s.bdb().Close(); err != nil {
		s.swapMu.Unlock()
		os.Remove(tmp)
		return fmt.Errorf("graphdb: restore: close: %w", err)
	}
	if err := os.Rename(tmp, s.path); err != nil {
		// Keep serving the old file.
		if old, oerr := bolt.Open(s.path, 0600, s.boltOpts); oerr == nil {
			tuneBolt(old, s.boltOpts.NoSync)
			s.handle.Store(old)
		}
		s.swapMu.Unlock()
		return fmt.Errorf("graphdb: restore: rename: %w", err)
	}
	syncDir(filepath.Dir(s.path))
	nb, err := bolt.Open(s.path, 0600, s.boltOpts)
	if err != nil {
		s.swapMu.Unlock()
		db.raftFatal(fmt.Errorf("reopen after restore: %w", err))
	}
	tuneBolt(nb, s.boltOpts.NoSync)
	s.handle.Store(nb)
	if err := s.initBuckets(); err != nil {
		s.swapMu.Unlock()
		db.raftFatal(err)
	}
	err = s.view(func(tx *bolt.Tx) error {
		s.nodeCount.Store(uint64(tx.Bucket(bucketNodes).Stats().KeyN))
		s.edgeCount.Store(uint64(tx.Bucket(bucketEdges).Stats().KeyN))
		if k, _ := tx.Bucket(bucketNodes).Cursor().Last(); k != nil {
			s.observeNodeID(decodeNodeID(k))
		}
		if k, _ := tx.Bucket(bucketEdges).Cursor().Last(); k != nil {
			s.observeEdgeID(EdgeID(decodeUint64(k)))
		}
		return nil
	})
	s.swapMu.Unlock()
	if err != nil {
		db.raftFatal(err)
	}

	// 3. Derived state.
	clearSyncMap(&db.indexedProps)
	clearSyncMap(&db.compositeIndexes)
	clearSyncMap(&db.uniqueConstraints)
	db.discoverSchema()
	db.discoverUniqueConstraints()
	db.raftFSM.applied = 0
	db.loadRaftApplied()
	if db.raftFSM.applied != applied {
		db.log.Warn("raft snapshot: header and stored applied index differ",
			"header", applied, "stored", db.raftFSM.applied)
	}
	db.ncache.Purge()
	db.bumpReadEpoch()
	db.refillBloom()
	db.log.Info("raft snapshot restored", "applied_index", db.raftFSM.applied,
		"nodes", s.nodeCount.Load(), "edges", s.edgeCount.Load())
	return nil
}

// refillBloom adds every stored edge to the edge filter. Entries of edges
// that no longer exist only cause false positives, which HasEdge tolerates.
func (db *DB) refillBloom() {
	if db.edgeBloom == nil {
		return
	}
	for _, s := range db.shards {
		_ = s.view(func(tx *bolt.Tx) error {
			return tx.Bucket(bucketAdjOut).ForEach(func(k, v []byte) error {
				if len(k) >= 16 && len(v) >= 8 {
					db.edgeBloom.Add(NodeID(binary.BigEndian.Uint64(k[:8])), NodeID(binary.BigEndian.Uint64(v[:8])))
				}
				return nil
			})
		})
	}
}

func clearSyncMap(m *sync.Map) {
	m.Range(func(k, _ any) bool {
		m.Delete(k)
		return true
	})
}

func writeFileSync(path string, r io.Reader) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if _, err := io.Copy(f, r); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

func syncDir(dir string) {
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		d.Close()
	}
}
