package graphdb

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"time"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
)

// ---------------------------------------------------------------------------
// Online Compaction
//
// BoltDB uses a copy-on-write B+ tree. When pages are freed (after deletes
// or updates), they go onto an internal freelist but the file never shrinks.
// Over time, heavy delete workloads cause unbounded disk growth.
//
// Compaction rewrites the database to a fresh file containing only live data,
// then atomically swaps the new file into place. The process is:
//
//  1. Open a read transaction (consistent snapshot of all live data).
//  2. Insert every key of the snapshot into a new temporary file. (Copying
//     the pages with bolt.Tx.WriteTo would copy the free ones as well.)
//  3. Seal the current file and rename the temp file → original path (atomic
//     on POSIX).
//  4. Open the compacted file and make it the shard's handle.
//  5. Reload in-memory counters.
//  6. Close the old file when the reads still using it are done.
//
// Writes to the shard are blocked for steps 1→5 so none can be lost by the
// file swap. Reads continue: those already running finish on the old file.
// ---------------------------------------------------------------------------

// compact rewrites a single shard's bbolt file to reclaim free pages.
// Returns the bytes saved (old size − new size), or 0 if compaction
// didn't reduce the file size (e.g., no free pages to reclaim).
func (s *shard) compact() (int64, error) {
	oldSize, err := s.fileSize()
	if err != nil {
		return 0, fmt.Errorf("graphdb: compact: failed to stat %s: %w", s.path, err)
	}

	old, err := s.compactAndSwap()
	if old != nil {
		// Waits for reads that still use the old file, without holding any
		// lock they or writers need.
		if closeErr := old.Close(); closeErr != nil && err == nil {
			err = fmt.Errorf("graphdb: compact: failed to close the old file: %w", closeErr)
		}
	}
	if err != nil {
		return 0, err
	}

	newSize, _ := s.fileSize()
	saved := oldSize - newSize
	if saved < 0 {
		saved = 0
	}
	return saved, nil
}

// compactAndSwap writes the live data to a new file and switches the shard to
// it. It returns the old handle, which the caller must close.
func (s *shard) compactAndSwap() (*bolt.DB, error) {
	// Block all writers from the snapshot until the compacted file is live.
	// Without this, a write committed to the old file after the snapshot
	// is silently lost when the file is replaced.
	s.swapMu.Lock()
	defer s.swapMu.Unlock()

	tmpPath := s.path + ".compact.tmp"
	if err := s.writeCompacted(tmpPath); err != nil {
		os.Remove(tmpPath)
		return nil, fmt.Errorf("graphdb: compact: failed to write the new file: %w", err)
	}

	old, err := s.swapFile(tmpPath)
	if err != nil {
		return old, fmt.Errorf("graphdb: compact: %w", err)
	}

	// Reload counters from the fresh database.
	// The persisted meta counters are only refreshed on Close/Tx commit, so
	// they may be older than the in-memory allocators. Never let an ID
	// allocator move backwards, or previously issued IDs would be reused.
	prevNextNode := s.nextNodeID.Load()
	prevNextEdge := s.nextEdgeID.Load()
	if loadErr := s.loadCounters(); loadErr != nil {
		return old, fmt.Errorf("graphdb: compact: failed to reload counters: %w", loadErr)
	}
	raiseToAtLeast(&s.nextNodeID, prevNextNode)
	raiseToAtLeast(&s.nextEdgeID, prevNextEdge)
	return old, nil
}

// writeCompacted writes the shard's live data to a new file at path and syncs
// it, which must happen before a rename makes it the database.
func (s *shard) writeCompacted(path string) error {
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return err // left over from a crash
	}
	opts := *s.boltOpts
	opts.PageLog = false
	opts.NoSync = true // synced once, below
	opts.InitialMmapSize = 0
	dst, err := bolt.Open(path, 0600, &opts)
	if err != nil {
		return err
	}
	err = bolt.Compact(dst, s.bdb(), 16<<20)
	if err == nil {
		err = dst.Sync()
	}
	if closeErr := dst.Close(); err == nil {
		err = closeErr
	}
	return err
}

// freeRatio returns the part of the shard's file that holds no data.
func (s *shard) freeRatio() float64 {
	size, err := s.fileSize()
	if err != nil || size == 0 {
		return 0
	}
	st := s.bdb().Stats()
	return float64(st.FreePageN+st.PendingPageN) * float64(s.bdb().Info().PageSize) / float64(size)
}

// swapFile replaces the shard's file with the synced file at tmpPath and
// switches the handle. The caller holds swapMu.
//
// It returns the old handle, which the caller must close after releasing the
// locks: Close waits for running reads, and those may start further reads
// (which already use the new file) before they end. If it is nil, there is
// nothing to close. After an error the shard still serves the old data unless
// the error wraps errSwapped.
func (s *shard) swapFile(tmpPath string) (*bolt.DB, error) {
	old := s.bdb()
	if runtime.GOOS == "windows" {
		// An open file cannot be replaced there.
		if err := old.Close(); err != nil {
			os.Remove(tmpPath)
			return nil, fmt.Errorf("failed to close db: %w", err)
		}
		renameErr := os.Rename(tmpPath, s.path)
		if err := s.openFile(); err != nil {
			return nil, fmt.Errorf("%w: %w", errSwapped, err)
		}
		if renameErr != nil {
			return nil, fmt.Errorf("failed to rename: %w", renameErr)
		}
		return nil, nil
	}

	// Finish the old file's page log first: the new file uses the same log
	// names. From here on the path always holds a complete database.
	if err := old.Seal(); err != nil {
		os.Remove(tmpPath)
		return nil, fmt.Errorf("failed to finish the old file: %w", err)
	}
	if err := os.Rename(tmpPath, s.path); err != nil {
		os.Remove(tmpPath)
		if uerr := old.Unseal(); uerr != nil {
			err = errors.Join(err, uerr)
		}
		return nil, fmt.Errorf("failed to rename: %w", err)
	}
	syncDir(filepath.Dir(s.path))
	if err := s.openFile(); err != nil {
		return nil, fmt.Errorf("%w: %w", errSwapped, err)
	}
	return old, nil
}

// errSwapped: the file was replaced but could not be opened. The shard serves
// reads from the old file and rejects writes until it is reopened.
var errSwapped = errors.New("failed to open the new file")

// openFile opens the file at s.path and makes it the shard's handle.
func (s *shard) openFile() error {
	db, err := bolt.Open(s.path, 0600, s.boltOpts)
	if err != nil {
		return err
	}
	tuneBolt(db, s.boltOpts.NoSync)
	s.handle.Store(db)
	return nil
}

// Compact performs online compaction on all shards, reclaiming disk space
// from deleted data. Each shard is compacted sequentially to minimize
// disruption. Returns the total bytes reclaimed across all shards.
//
// This is safe to call while the database is serving reads. Writes wait while
// a shard is compacted. Compact returns after reads that started before the
// swap, including open snapshots and iterators, have ended.
//
// For automatic periodic compaction, set Options.CompactionInterval.
func (db *DB) Compact() (int64, error) {
	return db.compactShards(0)
}

// minBackgroundFree is the free part of a file from which periodic compaction
// rewrites it: a rewrite blocks writers, so it has to be worth it.
const minBackgroundFree = 0.2

// compactShards compacts the shards whose files are free by at least minFree.
func (db *DB) compactShards(minFree float64) (int64, error) {
	if db.isClosed() {
		return 0, fmt.Errorf("graphdb: database is closed")
	}

	var totalSaved int64
	for i, s := range db.shards {
		if minFree > 0 && s.freeRatio() < minFree {
			continue
		}
		db.log.Info("compacting shard", "shard", i, "path", s.path)

		saved, err := s.compact()
		if err != nil {
			db.log.Error("compaction failed", "shard", i, "error", err)
			return totalSaved, fmt.Errorf("graphdb: compaction failed on shard %d: %w", i, err)
		}

		totalSaved += saved
		db.log.Info("shard compacted",
			"shard", i,
			"bytes_saved", saved,
		)
	}

	db.log.Info("compaction complete", "total_bytes_saved", totalSaved)
	return totalSaved, nil
}

// startCompactionLoop launches a background goroutine that periodically
// compacts shards with enough free space. Stopped when the quit channel is closed (in DB.Close()).
func (db *DB) startCompactionLoop(interval time.Duration, quit chan struct{}) {
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				if db.isClosed() {
					return
				}
				saved, err := db.compactShards(minBackgroundFree)
				if err != nil {
					db.log.Error("background compaction failed", "error", err)
				} else if saved > 0 {
					db.log.Info("background compaction reclaimed space", "bytes_saved", saved)
				}
			case <-quit:
				return
			}
		}
	}()
}
