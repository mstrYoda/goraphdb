package graphdb

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/vmihailenco/msgpack/v5"
)

// ---------------------------------------------------------------------------
// Write-Ahead Log (WAL)
//
// The WAL is an append-only, segment-rotated log of all committed mutations.
// It serves as the replication stream: followers connect to the leader and
// replay WAL entries to maintain a synchronized copy of the graph.
//
// Architecture:
//
//	┌──────────────────────────────────────────────────────────┐
//	│  Leader DB                                               │
//	│                                                          │
//	│  AddNode() ─► bbolt commit ─► WAL.Append(entry)         │
//	│                                    │                     │
//	│                                    ▼                     │
//	│  ┌──────────┐ ┌──────────┐ ┌──────────┐                 │
//	│  │wal-00001 │ │wal-00002 │ │wal-00003 │  (segments)     │
//	│  └──────────┘ └──────────┘ └──────────┘                 │
//	│                                    │                     │
//	└────────────────────────────────────┼─────────────────────┘
//	                                     │ gRPC StreamWAL
//	                                     ▼
//	                              ┌──────────────┐
//	                              │  Follower DB  │
//	                              │  ApplyLoop()  │
//	                              └──────────────┘
//
// On-disk format per entry:
//
//	┌────────────┬──────────────────────┬────────────┐
//	│ frameLen   │ entry (msgpack)      │ CRC32      │
//	│ (4 bytes)  │ (frameLen bytes)     │ (4 bytes)  │
//	└────────────┴──────────────────────┴────────────┘
//
//	- frameLen: uint32 big-endian, length of the msgpack-encoded entry
//	- entry:    WALEntry serialized with msgpack
//	- CRC32:    Castagnoli checksum over the entry bytes (integrity check)
//
// Segment rotation:
//	When the current segment exceeds walSegmentMaxSize (64MB), a new segment
//	file is created. Segment files are named "wal-NNNNNNNNNN.log" where N
//	is the zero-padded segment number. Old segments are retained until
//	explicitly pruned (after all followers have acknowledged past them).
//
// Thread safety:
//	All WAL methods are safe for concurrent use. The mutex protects file I/O
//	and segment rotation. The nextLSN counter is atomic for lock-free reads.
// ---------------------------------------------------------------------------

const (
	walSegmentMaxSize    = 64 * 1024 * 1024     // 64MB per segment file
	walFilePattern       = "wal-%010d.log"      // segment filename format
	walFrameOverhead     = 4 + 4                // frameLen(4) + crc32(4) = 8 bytes per entry
	walGroupCommitPeriod = 2 * time.Millisecond // how often the background goroutine fsyncs
)

// WAL is the write-ahead log for replication.
//
// Group commit: Instead of fsyncing after every Append(), writes are buffered
// in the OS page cache and a background goroutine fsyncs periodically
// (every walGroupCommitPeriod). This batches multiple writes into a single
// fsync call, dramatically improving throughput under concurrent writes.
//
// Since walAppend is called AFTER bbolt commit (which already fsyncs to its
// own file), losing the last few ms of WAL entries on a crash only affects
// replication — the data is already durable in bbolt. The follower will
// request the missing entries when it reconnects.
type WAL struct {
	mu          sync.Mutex
	dir         string        // directory containing WAL segment files
	currentSeg  *os.File      // open file handle for the active segment
	currentSegN uint64        // current segment number
	currentSize int64         // bytes written to current segment
	nextLSN     atomic.Uint64 // next LSN to assign (atomic for lock-free reads)
	noSync      bool          // skip fsync for testing (unsafe for production)
	log         *slog.Logger
	closed      bool
	stopOnce    sync.Once

	// Group commit: background fsync goroutine.
	dirty  atomic.Bool   // true when there are unflushed writes
	stopCh chan struct{} // signals the sync goroutine to stop
	doneCh chan struct{} // closed when the sync goroutine exits
}

// OpenWAL opens or creates a WAL in the given directory.
// It scans existing segments to determine the next LSN (for crash recovery)
// and opens the latest segment for appending.
func OpenWAL(dir string, noSync bool, logger *slog.Logger) (*WAL, error) {
	walDir := filepath.Join(dir, "wal")
	if err := os.MkdirAll(walDir, 0755); err != nil {
		return nil, fmt.Errorf("graphdb: WAL: failed to create directory: %w", err)
	}

	w := &WAL{
		dir:    walDir,
		noSync: noSync,
		log:    logger,
	}

	// Scan existing segments to find the latest one and recover the next LSN.
	segments, err := w.listSegments()
	if err != nil {
		return nil, fmt.Errorf("graphdb: WAL: failed to list segments: %w", err)
	}

	if len(segments) > 0 {
		lastSeg := segments[len(segments)-1]
		w.currentSegN = lastSeg

		// Recover the highest LSN. Walk backwards: the newest segment may be
		// empty (crash right after rotation), and restarting at LSN 1 would
		// re-issue LSNs that followers have already applied.
		var lastLSN uint64
		for i := len(segments) - 1; i >= 0 && lastLSN == 0; i-- {
			info, err := w.scanSegment(segments[i])
			if err != nil {
				return nil, fmt.Errorf("graphdb: WAL: failed to scan segment %d: %w", segments[i], err)
			}
			lastLSN = info.lastLSN

			if i == len(segments)-1 && info.validEnd < info.size {
				// Torn tail (crash mid-write). Appending after the garbage
				// would make every later entry in this segment unreadable.
				// Rather than truncating (destructive if the damage is not
				// really at the tail), seal this segment and start a new
				// one; readers skip a bad tail when a newer segment exists.
				logger.Warn("WAL: torn tail detected, starting a new segment",
					"segment", lastSeg,
					"valid_bytes", info.validEnd,
					"file_bytes", info.size,
				)
				w.currentSegN = lastSeg + 1
			}
		}
		w.nextLSN.Store(lastLSN + 1)
	} else {
		// Fresh WAL — start at segment 0, LSN 1.
		w.currentSegN = 0
		w.nextLSN.Store(1)
	}

	// Open the current segment for appending.
	segPath := w.segmentPath(w.currentSegN)
	f, err := os.OpenFile(segPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return nil, fmt.Errorf("graphdb: WAL: failed to open segment: %w", err)
	}

	info, _ := f.Stat()
	w.currentSeg = f
	if info != nil {
		w.currentSize = info.Size()
	}

	// Start the group-commit background goroutine (only if fsync is enabled).
	if !w.noSync {
		w.stopCh = make(chan struct{})
		w.doneCh = make(chan struct{})
		go w.syncLoop()
	}

	logger.Info("WAL opened",
		"dir", walDir,
		"segment", w.currentSegN,
		"next_lsn", w.nextLSN.Load(),
		"group_commit", !w.noSync,
	)

	return w, nil
}

// Append writes a new entry to the WAL. It assigns an LSN, serializes the
// entry, writes the frame to disk, and fsyncs (unless noSync is set).
//
// This is called AFTER a successful bbolt commit, so the WAL contains only
// committed mutations. If this method fails, the mutation IS committed in
// bbolt but NOT logged — the operator should be alerted.
//
// Returns the assigned LSN.
func (w *WAL) Append(op OpType, payload []byte) (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return 0, fmt.Errorf("graphdb: WAL is closed")
	}

	// Assign LSN. On any failure below the LSN is handed back (we hold w.mu,
	// so nobody else can have taken the next one): a consumed-but-unwritten
	// LSN would be a permanent hole that followers detect as a gap.
	lsn := w.nextLSN.Add(1) - 1
	committed := false
	defer func() {
		if !committed {
			w.nextLSN.Store(lsn)
		}
	}()

	entry := WALEntry{
		LSN:       lsn,
		Timestamp: time.Now().UnixNano(),
		Op:        op,
		Payload:   payload,
	}

	// Serialize the entry.
	entryData, err := msgpack.Marshal(&entry)
	if err != nil {
		return 0, fmt.Errorf("graphdb: WAL: failed to marshal entry: %w", err)
	}

	// Build the frame: frameLen(4) + entryData + crc32(4).
	frameLen := uint32(len(entryData))
	checksum := crc32.Checksum(entryData, crc32Table)

	frame := make([]byte, 4+len(entryData)+4)
	binary.BigEndian.PutUint32(frame[0:4], frameLen)
	copy(frame[4:4+len(entryData)], entryData)
	binary.BigEndian.PutUint32(frame[4+len(entryData):], checksum)

	// Write the frame to the OS page cache (no fsync here).
	// The background syncLoop will fsync periodically (group commit).
	if _, err := w.currentSeg.Write(frame); err != nil {
		// A short write leaves a partial frame; anything appended after it
		// would be unreadable. Cut it off, or seal the segment if we can't.
		if terr := w.currentSeg.Truncate(w.currentSize); terr != nil {
			w.log.Error("WAL: failed to truncate partial frame, rotating segment", "error", terr)
			if rerr := w.rotateSegment(); rerr != nil {
				w.log.Error("WAL: segment rotation failed", "error", rerr)
			}
		}
		return 0, fmt.Errorf("graphdb: WAL: failed to write frame: %w", err)
	}
	committed = true
	w.dirty.Store(true) // signal the sync goroutine

	w.currentSize += int64(len(frame))

	// Rotate segment if it exceeds the size limit.
	if w.currentSize >= walSegmentMaxSize {
		if err := w.rotateSegment(); err != nil {
			w.log.Error("WAL: segment rotation failed", "error", err)
			// Non-fatal: we can continue writing to the current segment.
		}
	}

	return lsn, nil
}

// LastLSN returns the last assigned LSN (0 if no entries have been written).
func (w *WAL) LastLSN() uint64 {
	v := w.nextLSN.Load()
	if v == 0 {
		return 0
	}
	return v - 1
}

// Close flushes and closes the WAL.
func (w *WAL) Close() error {
	// Stop the background sync goroutine first (idempotent: a second
	// Close must not panic on a closed channel).
	if w.stopCh != nil {
		w.stopOnce.Do(func() {
			close(w.stopCh)
			<-w.doneCh // wait for it to finish
		})
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return nil
	}
	w.closed = true

	if w.currentSeg != nil {
		// Final fsync to flush any remaining dirty data.
		if err := w.currentSeg.Sync(); err != nil {
			return err
		}
		return w.currentSeg.Close()
	}
	return nil
}

// syncLoop is the group commit background goroutine. It periodically fsyncs
// the WAL file to batch multiple writes into a single fsync call.
//
// Critical design: the mutex is held ONLY to grab the segment reference and
// clear the dirty flag — the actual fsync runs WITHOUT the lock. This allows
// Append() calls to proceed concurrently with the fsync, which is essential
// for high write throughput in cluster mode. Without this, the ~25ms fsync
// on macOS blocks all 16 writers, degrading throughput from 385 to 101 ops/s.
//
// Safety: if segment rotation happens during fsync, the rotation code already
// syncs the old segment before closing it, so our fsync on the (now-closed)
// file harmlessly returns an error that we ignore.
func (w *WAL) syncLoop() {
	defer close(w.doneCh)
	ticker := time.NewTicker(walGroupCommitPeriod)
	defer ticker.Stop()

	for {
		select {
		case <-w.stopCh:
			// Final sync before exit — hold lock for safety during shutdown.
			w.mu.Lock()
			if w.dirty.Load() && w.currentSeg != nil && !w.closed {
				_ = w.currentSeg.Sync()
				w.dirty.Store(false)
			}
			w.mu.Unlock()
			return
		case <-ticker.C:
			if !w.dirty.CompareAndSwap(true, false) {
				continue // nothing to sync
			}
			// Grab segment ref under lock, then sync OUTSIDE the lock.
			// This is the key optimization: Append() can proceed while
			// we're waiting for the kernel to flush pages to disk.
			w.mu.Lock()
			seg := w.currentSeg
			closed := w.closed
			w.mu.Unlock()

			if seg != nil && !closed {
				if err := seg.Sync(); err != nil {
					// Benign: segment may have been rotated+closed between
					// the unlock and the Sync(). The rotation already synced.
					w.log.Debug("WAL: group commit fsync (may be post-rotation)", "error", err)
				}
			}
		}
	}
}

// ---------------------------------------------------------------------------
// WAL Reader — used by followers to replay entries from a given LSN.
// ---------------------------------------------------------------------------

// WALReader reads entries sequentially from the WAL starting at a given LSN.
// It transparently crosses segment boundaries.
type WALReader struct {
	wal      *WAL
	segments []uint64 // sorted segment numbers
	segIdx   int      // current segment index
	file     *os.File // current segment file handle
	fromLSN  uint64   // minimum LSN to return

	badFrameRetries int  // consecutive corrupt-frame reads in the active segment
	retriedAtSeal   bool // already re-read a bad frame after seeing a newer segment
}

// NewReader creates a WALReader that returns entries with LSN >= fromLSN.
// The reader scans segments to find the starting position.
func (w *WAL) NewReader(fromLSN uint64) (*WALReader, error) {
	segments, err := w.listSegments()
	if err != nil {
		return nil, fmt.Errorf("graphdb: WAL reader: failed to list segments: %w", err)
	}

	return &WALReader{
		wal:      w,
		segments: segments,
		fromLSN:  fromLSN,
	}, nil
}

// Next reads the next WAL entry. Returns io.EOF when no more entries are
// currently available. The reader supports tailing: after receiving io.EOF,
// callers can call Next() again later — new entries appended to the active
// segment (or to new segments after rotation) will be returned.
//
// Partial frames: the leader may be in the middle of writing a frame when we
// read it. On a short read we seek back to the start of the frame so the next
// call re-reads it whole, instead of resuming mid-frame and misinterpreting
// payload bytes as a frame header.
func (r *WALReader) Next() (*WALEntry, error) {
	for {
		// Open the next segment file if needed.
		if r.file == nil {
			if r.segIdx >= len(r.segments) {
				// Refresh segment list — the writer may have rotated.
				segs, err := r.wal.listSegments()
				if err != nil {
					return nil, err
				}
				r.segments = segs
				if r.segIdx >= len(r.segments) {
					return nil, io.EOF
				}
			}
			path := r.wal.segmentPath(r.segments[r.segIdx])
			f, err := os.Open(path)
			if err != nil {
				return nil, fmt.Errorf("graphdb: WAL reader: failed to open segment: %w", err)
			}
			r.file = f
		}

		frameStart, err := r.file.Seek(0, io.SeekCurrent)
		if err != nil {
			return nil, err
		}

		entryData, status, err := r.readFrame()
		if err != nil {
			return nil, err
		}

		switch status {
		case frameOK:
			r.badFrameRetries = 0
		case framePartial, frameCorrupt:
			// Rewind so this frame is re-read from its start next time.
			if _, err := r.file.Seek(frameStart, io.SeekStart); err != nil {
				return nil, err
			}
			if !r.hasNewerSegment() {
				// Active segment: most likely the writer hasn't finished
				// this frame yet. Wait for more data.
				if status == frameCorrupt {
					r.badFrameRetries++
					if r.badFrameRetries > walReaderMaxBadFrameRetries {
						return nil, fmt.Errorf("graphdb: WAL reader: persistent corrupt frame in active segment %d at offset %d",
							r.segments[r.segIdx], frameStart)
					}
				}
				return nil, io.EOF
			}
			// A newer segment exists, so this segment is sealed. The writer
			// always finishes a frame before rotating, so re-read once to
			// rule out a frame that completed after our short read.
			if !r.retriedAtSeal {
				r.retriedAtSeal = true
				continue
			}
			r.retriedAtSeal = false
			r.wal.log.Warn("WAL reader: torn/corrupt tail in sealed segment, moving to next segment",
				"segment", r.segments[r.segIdx], "offset", frameStart)
			r.advanceSegment()
			continue
		case frameEOF:
			if r.hasNewerSegment() {
				r.advanceSegment()
				continue
			}
			// At the tail of the active segment. Keep the file open for tailing.
			return nil, io.EOF
		}
		r.retriedAtSeal = false

		// Deserialize the entry. A CRC-valid frame that fails to decode is a
		// format/version problem; skipping it would silently diverge the
		// follower, so surface it.
		var entry WALEntry
		if err := msgpack.Unmarshal(entryData, &entry); err != nil {
			return nil, fmt.Errorf("graphdb: WAL reader: failed to decode entry in segment %d at offset %d: %w",
				r.segments[r.segIdx], frameStart, err)
		}

		// Skip entries below the requested LSN.
		if entry.LSN < r.fromLSN {
			continue
		}

		return &entry, nil
	}
}

// frameStatus classifies the result of reading one WAL frame.
type frameStatus int

const (
	frameOK      frameStatus = iota
	frameEOF                 // clean end of file at a frame boundary
	framePartial             // file ends inside a frame
	frameCorrupt             // frame fully present but CRC/length invalid
)

// walReaderMaxBadFrameRetries bounds how long a reader waits on a corrupt
// frame in the active segment before reporting an error (~5s at 50ms polls).
const walReaderMaxBadFrameRetries = 100

// readFrame reads one frame at the current file offset.
func (r *WALReader) readFrame() ([]byte, frameStatus, error) {
	var hdr [4]byte
	n, err := io.ReadFull(r.file, hdr[:])
	if err == io.EOF && n == 0 {
		return nil, frameEOF, nil
	}
	if err == io.ErrUnexpectedEOF {
		return nil, framePartial, nil
	}
	if err != nil {
		return nil, 0, err
	}
	frameLen := int64(binary.BigEndian.Uint32(hdr[:]))

	// Never trust the length blindly: a torn header could claim up to 4GB.
	// Compare against the bytes actually present before allocating.
	if frameLen > 64*1024 {
		pos, err := r.file.Seek(0, io.SeekCurrent)
		if err != nil {
			return nil, 0, err
		}
		info, err := r.file.Stat()
		if err != nil {
			return nil, 0, err
		}
		if remaining := info.Size() - pos; frameLen+4 > remaining {
			return nil, framePartial, nil
		}
	}

	buf := make([]byte, frameLen+4)
	if _, err := io.ReadFull(r.file, buf); err != nil {
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return nil, framePartial, nil
		}
		return nil, 0, err
	}
	entryData := buf[:frameLen]
	if binary.BigEndian.Uint32(buf[frameLen:]) != crc32.Checksum(entryData, crc32Table) {
		return nil, frameCorrupt, nil
	}
	return entryData, frameOK, nil
}

// hasNewerSegment reports whether a segment newer than the current one exists.
func (r *WALReader) hasNewerSegment() bool {
	segs, err := r.wal.listSegments()
	if err != nil {
		return false
	}
	cur := r.segments[r.segIdx]
	for _, s := range segs {
		if s > cur {
			r.segments = segs
			// Re-locate the current segment in the refreshed list.
			for i, x := range segs {
				if x == cur {
					r.segIdx = i
				}
			}
			return true
		}
	}
	return false
}

// advanceSegment closes the current file and moves to the next segment.
func (r *WALReader) advanceSegment() {
	if r.file != nil {
		r.file.Close()
		r.file = nil
	}
	r.segIdx++
}

// Close closes the reader's file handle.
func (r *WALReader) Close() error {
	if r.file != nil {
		return r.file.Close()
	}
	return nil
}

// ---------------------------------------------------------------------------
// Segment management
// ---------------------------------------------------------------------------

// segmentPath returns the full path for a segment number.
func (w *WAL) segmentPath(segN uint64) string {
	return filepath.Join(w.dir, fmt.Sprintf(walFilePattern, segN))
}

// listSegments returns all segment numbers in sorted order.
func (w *WAL) listSegments() ([]uint64, error) {
	entries, err := os.ReadDir(w.dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}

	var segments []uint64
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".log") {
			continue
		}
		var segN uint64
		if _, parseErr := fmt.Sscanf(e.Name(), walFilePattern, &segN); parseErr == nil {
			segments = append(segments, segN)
		}
	}
	sort.Slice(segments, func(i, j int) bool { return segments[i] < segments[j] })
	return segments, nil
}

// rotateSegment closes the current segment and opens a new one.
// Must be called with w.mu held.
func (w *WAL) rotateSegment() error {
	if w.currentSeg != nil {
		if err := w.currentSeg.Sync(); err != nil {
			return err
		}
		if err := w.currentSeg.Close(); err != nil {
			return err
		}
	}

	w.currentSegN++
	w.currentSize = 0

	path := w.segmentPath(w.currentSegN)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return fmt.Errorf("graphdb: WAL: failed to create new segment: %w", err)
	}

	w.currentSeg = f
	w.log.Info("WAL segment rotated", "segment", w.currentSegN)
	return nil
}

// segmentScan describes the valid prefix of a segment file.
type segmentScan struct {
	lastLSN  uint64 // highest LSN in the valid prefix (0 if none)
	validEnd int64  // byte offset where the valid prefix ends
	size     int64  // total file size
}

// scanSegment reads a segment and returns its highest LSN and the length of
// its valid prefix. validEnd < size means the segment has a torn or corrupt
// tail. Used at startup for crash recovery and by pruning.
func (w *WAL) scanSegment(segN uint64) (segmentScan, error) {
	var res segmentScan
	path := w.segmentPath(segN)
	f, err := os.Open(path)
	if err != nil {
		return res, err
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return res, err
	}
	res.size = info.Size()

	var off int64
	for {
		var frameLenBuf [4]byte
		if _, err := io.ReadFull(f, frameLenBuf[:]); err != nil {
			break // EOF or partial header
		}
		frameLen := int64(binary.BigEndian.Uint32(frameLenBuf[:]))
		if off+4+frameLen+4 > res.size {
			break // frame extends past EOF: torn
		}

		buf := make([]byte, frameLen+4)
		if _, err := io.ReadFull(f, buf); err != nil {
			break // partial entry
		}

		entryData := buf[:frameLen]
		if binary.BigEndian.Uint32(buf[frameLen:]) != crc32.Checksum(entryData, crc32Table) {
			break // corrupted entry — stop scanning
		}

		var entry WALEntry
		if err := msgpack.Unmarshal(entryData, &entry); err != nil {
			break
		}
		if entry.LSN > res.lastLSN {
			res.lastLSN = entry.LSN
		}
		off += 4 + frameLen + 4
	}
	res.validEnd = off
	return res, nil
}

// scanSegmentForLastLSN returns the highest valid LSN in a segment.
func (w *WAL) scanSegmentForLastLSN(segN uint64) (uint64, error) {
	res, err := w.scanSegment(segN)
	return res.lastLSN, err
}

// PruneSegmentsBefore removes segment files that contain only entries with
// LSN < minLSN. Used after all followers have acknowledged past a given LSN
// to reclaim disk space.
func (w *WAL) PruneSegmentsBefore(minLSN uint64) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	segments, err := w.listSegments()
	if err != nil {
		return 0, err
	}

	pruned := 0
	for _, segN := range segments {
		// Never prune the active segment.
		if segN >= w.currentSegN {
			break
		}

		// Check if this segment's highest LSN is below minLSN.
		lastLSN, err := w.scanSegmentForLastLSN(segN)
		if err != nil || lastLSN == 0 {
			continue // skip unreadable segments
		}

		if lastLSN < minLSN {
			path := w.segmentPath(segN)
			if err := os.Remove(path); err != nil {
				w.log.Warn("WAL: failed to prune segment", "segment", segN, "error", err)
				continue
			}
			w.log.Info("WAL: pruned segment", "segment", segN, "last_lsn", lastLSN)
			pruned++
		}
	}

	return pruned, nil
}
