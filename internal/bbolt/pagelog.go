package bbolt

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"time"

	berrors "github.com/mstrYoda/goraphdb/internal/bbolt/errors"
	"github.com/mstrYoda/goraphdb/internal/bbolt/internal/common"
)

// Page log (GoraphDB addition, not in upstream bbolt).
//
// Upstream syncs the database file twice per commit: once for the data pages
// and once for the meta page that points to them. With Options.PageLog a
// commit instead appends all of its page images as one checksummed record to
// a log file and syncs only that:
//
//  1. write the data pages to the database file, not synced
//  2. append the record (data pages and meta page) to the log and sync it;
//     this is the moment the transaction is durable
//  3. write the meta page to the database file, not synced; this is the
//     moment readers see the transaction
//
// Step 1 is safe before step 2 because bbolt never writes to a page that the
// previous state still uses. After a crash the database file may hold any mix
// of synced and lost writes. Recovery writes the logged pages again, in
// order, which restores exactly the last durable transaction.
//
// Checkpoints. There are two log files (segments). When the active one is
// full, commits continue in the other one while a goroutine syncs the
// database file. After that the old segment is not needed and becomes free.
// `synced` is the last transaction known to be fully in the synced database
// file; recovery replays the transactions after it.
//
// Large transactions sync their data pages in the database file directly
// (like upstream) and log only the meta page.
//
// Compatibility. While a log is in use both meta pages carry
// common.LoggedVersion and the log's id, so software that does not know the
// log refuses the file with "version mismatch" instead of reading a possibly
// torn one, and a wrong or missing log is detected. Close (and Open without
// PageLog) finish the log, restore the normal version and remove the log
// files: the result is an ordinary bbolt file.
//
// Error rule: if a sync fails we cannot know what is on disk. The log then
// refuses all further commits (ErrPageLogFailed) and keeps its files, and the
// next Open recovers.

const (
	pageLogMagic       = "GPHPLOG1"
	defaultPageLogSize = 64 << 20

	// Each segment has two header slots, written alternately, so a torn
	// header write never destroys the valid one.
	segSlotSize  = 4096
	segDataStart = 2 * segSlotSize
	segHeaderLen = 40

	recHeaderLen   = 32 // length, crc, epoch, txid, synced
	frameHeaderLen = 16 // page id, page count, used bytes
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// pageLogSupported: the log needs reads through the mmap to see writes that
// are not synced yet (not the case on OpenBSD) and files that can be removed
// and replaced as on POSIX.
const pageLogSupported = runtime.GOOS == "linux" || runtime.GOOS == "darwin" || runtime.GOOS == "freebsd"

// ioHook lets tests observe and fail file operations. Operations are "write",
// "truncate", "sync" (before), "synced" (after), "remove" and "syncdir".
var ioHook func(op, path string, off int64, b []byte) error

// errSkipSync, returned by ioHook for a sync, skips the real one.
var errSkipSync = errors.New("skip sync")

func hook(op, path string, off int64, b []byte) error {
	if ioHook == nil {
		return nil
	}
	return ioHook(op, path, off, b)
}

func pwrite(f *os.File, b []byte, off int64) error {
	if err := hook("write", f.Name(), off, b); err != nil {
		return err
	}
	_, err := f.WriteAt(b, off)
	return err
}

func syncData(f *os.File) error {
	if err := hook("sync", f.Name(), 0, nil); err == nil {
		if err := fdatasyncFile(f); err != nil {
			return err
		}
	} else if err != errSkipSync {
		return err
	}
	return hook("synced", f.Name(), 0, nil)
}

// syncDir makes file creation and removal in the directory of path durable.
func syncDir(path string) error {
	dir := filepath.Dir(path)
	if err := hook("syncdir", dir, 0, nil); err == errSkipSync {
		return nil
	} else if err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

type segment struct {
	f     *os.File
	epoch uint64 // increases with every reuse; records of older epochs are ignored
	off   int64  // end of the last record
	alloc int64  // end of the preallocated area
	free  bool   // checkpointed, may be used next
}

type pageLog struct {
	db    *DB
	id    uint32
	limit int64 // segment size at which the log switches to the other segment

	// Used by the writer only (DB.rwlock).
	cur     int
	buf     []byte // record being built
	metaBuf []byte
	direct  bool // the current transaction synced its data pages in the database file

	mu     sync.Mutex // guards the fields below and segs[1-cur]
	cond   *sync.Cond
	segs   [2]segment
	synced common.Txid
	err    error // set once, on the first failure that leaves the disk state unknown
	wg     sync.WaitGroup
}

func segmentPath(path string, i int) string { return fmt.Sprintf("%s-log%d", path, i) }

// startPageLog creates an empty log and marks the database file. The file
// must be fully synced and unmarked.
func startPageLog(db *DB, limit int) (*pageLog, error) {
	// Do not touch a truncated file (marking would extend it).
	if _, err := db.fileSize(); err != nil {
		return nil, err
	}
	best := bestMeta(db.file, db.pageSize)
	if best == nil {
		// Report the reason, like mmap does.
		buf := make([]byte, db.pageSize)
		if _, err := db.file.ReadAt(buf, 0); err != nil {
			return nil, err
		}
		if err := common.LoadPageMeta(buf).Validate(); err != nil {
			return nil, err
		}
		return nil, berrors.ErrInvalid
	}
	l := &pageLog{db: db, id: rand.Uint32() | 1, limit: int64(limit), metaBuf: make([]byte, db.pageSize)}
	if limit <= 0 {
		l.limit = defaultPageLogSize
	}
	l.cond = sync.NewCond(&l.mu)
	// Marking uses the next two transaction ids.
	l.synced = best.Txid() + 2

	fail := func(err error) (*pageLog, error) {
		l.closeFiles()
		return nil, fmt.Errorf("start page log: %w", err)
	}
	for i := range l.segs {
		s := &l.segs[i]
		f, err := os.OpenFile(segmentPath(db.path, i), os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0600)
		if err != nil {
			return fail(err)
		}
		*s = segment{f: f, epoch: uint64(i + 1), off: segDataStart, alloc: segDataStart, free: i == 1}
		if err := l.writeHeader(s); err != nil {
			return fail(err)
		}
	}
	if err := syncDir(db.path); err != nil {
		return fail(err)
	}
	if err := rewriteMetas(db.file, db.pageSize, common.LoggedVersion, l.id); err != nil {
		return fail(err)
	}
	return l, nil
}

func (l *pageLog) closeFiles() {
	for i := range l.segs {
		if l.segs[i].f != nil {
			_ = l.segs[i].f.Close()
		}
	}
}

// writeHeader starts a new epoch of a segment and syncs it.
func (l *pageLog) writeHeader(s *segment) error {
	var h [segHeaderLen]byte
	copy(h[:], pageLogMagic)
	binary.LittleEndian.PutUint32(h[8:], l.id)
	binary.LittleEndian.PutUint32(h[12:], uint32(l.db.pageSize))
	binary.LittleEndian.PutUint64(h[16:], s.epoch)
	binary.LittleEndian.PutUint64(h[24:], uint64(l.syncedTxid()))
	binary.LittleEndian.PutUint32(h[32:], crc32.Checksum(h[:32], crcTable))
	// The two segments use odd and even epochs, so /2 alternates the slot.
	if err := pwrite(s.f, h[:], int64(s.epoch/2%2)*segSlotSize); err != nil {
		return err
	}
	return syncData(s.f)
}

func (l *pageLog) syncedTxid() common.Txid {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.synced
}

func (l *pageLog) setSynced(txid common.Txid) {
	l.mu.Lock()
	l.synced = max(l.synced, txid)
	l.mu.Unlock()
}

func (l *pageLog) failure() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.err
}

// fail stops the log for good and returns the error for the caller.
func (l *pageLog) fail(err error) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.err == nil {
		l.err = fmt.Errorf("%w: %w", berrors.ErrPageLogFailed, err)
		l.db.Logger().Errorf("page log of %s failed: %v", l.db.path, err)
	}
	l.cond.Broadcast()
	return l.err
}

// writePages writes the data pages of transaction txid to the database file
// and starts its log record.
func (l *pageLog) writePages(txid common.Txid, pages common.Pages) error {
	if err := l.failure(); err != nil {
		return err
	}
	pageSize := l.db.pageSize
	var total int64
	for _, p := range pages {
		total += (int64(p.Overflow()) + 1) * int64(pageSize)
	}
	l.direct = total > l.limit/4
	if cap(l.buf) < recHeaderLen {
		l.buf = make([]byte, recHeaderLen, 256<<10)
	}
	l.buf = l.buf[:recHeaderLen]

	for _, p := range pages {
		b := pageBytes(p, pageSize)
		if err := pwrite(l.db.file, b, int64(p.Id())*int64(pageSize)); err != nil {
			return err
		}
		if !l.direct {
			l.addFrame(p.Id(), b)
		}
	}
	if l.direct {
		if err := syncData(l.db.file); err != nil {
			return l.fail(err)
		}
		// This sync also covered everything before this transaction, and
		// the older log records must no longer be replayed: they could
		// overwrite pages this transaction has reused.
		l.setSynced(txid - 1)
	}
	return nil
}

// addFrame adds a page image to the record, without its trailing zeros.
func (l *pageLog) addFrame(id common.Pgid, b []byte) {
	used := usedBytes(b)
	var h [frameHeaderLen]byte
	binary.LittleEndian.PutUint64(h[:], uint64(id))
	binary.LittleEndian.PutUint32(h[8:], uint32(len(b)/l.db.pageSize))
	binary.LittleEndian.PutUint32(h[12:], uint32(used))
	l.buf = append(append(l.buf, h[:]...), b[:used]...)
}

func usedBytes(b []byte) int {
	n := len(b)
	for n >= 8 && binary.LittleEndian.Uint64(b[n-8:]) == 0 {
		n -= 8
	}
	return n
}

// commit makes transaction txid durable and then visible.
func (l *pageLog) commit(txid common.Txid, meta []byte) error {
	if err := l.failure(); err != nil {
		return err
	}
	metaID := txid % 2
	l.addFrame(common.Pgid(metaID), meta)

	s := &l.segs[l.cur]
	rec := l.buf
	binary.LittleEndian.PutUint32(rec, uint32(len(rec)-8))
	binary.LittleEndian.PutUint64(rec[8:], s.epoch)
	binary.LittleEndian.PutUint64(rec[16:], uint64(txid))
	binary.LittleEndian.PutUint64(rec[24:], uint64(l.syncedTxid()))
	binary.LittleEndian.PutUint32(rec[4:], crc32.Checksum(rec[8:], crcTable))

	// A failed write leaves an incomplete record, which the next commit
	// overwrites. Only this transaction fails (for example: disk full).
	if err := s.reserve(int64(len(rec))); err != nil {
		return err
	}
	if err := pwrite(s.f, rec, s.off); err != nil {
		return err
	}
	start := time.Now()
	if err := syncData(s.f); err != nil {
		return l.fail(err)
	}
	l.db.observed(ObserveSync, start)
	if err := pwrite(l.db.file, meta, int64(metaID)*int64(l.db.pageSize)); err != nil {
		return l.fail(err)
	}
	s.off += int64(len(rec))
	if cap(l.buf) > 4<<20 {
		l.buf = nil
	}
	l.rotate(txid)
	return nil
}

// reserve writes zeros ahead of the log position in growing steps. Syncing an
// overwrite is cheaper than syncing a file that grows, because the file
// system does not have to update its metadata.
func (s *segment) reserve(n int64) error {
	end := s.off + n
	if end <= s.alloc {
		return nil
	}
	step := min(max(s.alloc, 256<<10), 4<<20)
	to := max(s.alloc+step, end)
	zero := make([]byte, min(to-s.alloc, 1<<20))
	for s.alloc < to {
		b := zero[:min(to-s.alloc, int64(len(zero)))]
		if err := pwrite(s.f, b, s.alloc); err != nil {
			return err
		}
		s.alloc += int64(len(b))
	}
	return nil
}

func (db *DB) observed(op ObserveOp, start time.Time) {
	if db.observe != nil {
		db.observe(op, time.Since(start))
	}
}

// rotate switches segments when the active one is full and starts the
// checkpoint that frees the full one.
func (l *pageLog) rotate(txid common.Txid) {
	s := &l.segs[l.cur]
	if s.off < l.limit {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	next := &l.segs[1-l.cur]
	if !next.free {
		// The previous checkpoint is still running. Keep using this
		// segment, but do not let it grow without bound.
		if s.off < 4*l.limit {
			return
		}
		start := time.Now()
		for !next.free && l.err == nil {
			l.cond.Wait()
		}
		l.db.observed(ObserveCheckpointWait, start)
	}
	if l.err != nil {
		return // the next commit reports it
	}
	next.free = false
	l.cur = 1 - l.cur
	l.wg.Add(1)
	go l.checkpoint(s, txid, next.epoch+1)
}

// checkpoint syncs the database file, which then contains every transaction
// up to txid, and frees the segment that held them.
func (l *pageLog) checkpoint(s *segment, txid common.Txid, epoch uint64) {
	defer l.wg.Done()
	if l.failure() != nil {
		return
	}
	start := time.Now()
	if err := syncData(l.db.file); err != nil {
		_ = l.fail(err)
		return
	}
	l.db.observed(ObserveCheckpoint, start)
	l.setSynced(txid)
	s.epoch, s.off = epoch, segDataStart
	if err := l.writeHeader(s); err != nil {
		_ = l.fail(err)
		return
	}
	l.mu.Lock()
	s.free = true
	l.cond.Broadcast()
	l.mu.Unlock()
}

// close finishes the log: afterwards the database file is synced, unmarked
// and complete without the log. After a failure everything is left as it is
// for the recovery in the next Open.
func (l *pageLog) close() error {
	l.wg.Wait()
	defer l.closeFiles()
	if err := l.failure(); err != nil {
		return err
	}
	if err := syncData(l.db.file); err != nil {
		return err
	}
	if err := rewriteMetas(l.db.file, l.db.pageSize, common.Version, 0); err != nil {
		return err
	}
	return removePageLog(l.db.path)
}

func removePageLog(path string) error {
	removed := false
	for i := 0; i < 2; i++ {
		p := segmentPath(path, i)
		if err := hook("remove", p, 0, nil); err != nil {
			return err
		}
		if err := os.Remove(p); err == nil {
			removed = true
		} else if !os.IsNotExist(err) {
			return err
		}
	}
	if !removed {
		return nil
	}
	return syncDir(path)
}

// readMeta reads the meta page in the given slot; nil if it is not valid.
func readMeta(f *os.File, pageSize, slot int) *common.Meta {
	buf := make([]byte, pageSize)
	if n, _ := f.ReadAt(buf, int64(slot)*int64(pageSize)); n < pageSize {
		return nil
	}
	m := common.LoadPageMeta(buf)
	if m.Validate() != nil || int(m.PageSize()) != pageSize {
		return nil
	}
	return m
}

// bestMeta returns the current meta page of the file; nil if none is valid.
func bestMeta(f *os.File, pageSize int) *common.Meta {
	a, b := readMeta(f, pageSize, 0), readMeta(f, pageSize, 1)
	if a == nil || (b != nil && b.Txid() > a.Txid()) {
		return b
	}
	return a
}

// rewriteMetas gives both meta pages a new version and log id. It works like
// two empty commits: each step overwrites the older meta page and is synced,
// so a valid current one exists at every moment.
func rewriteMetas(f *os.File, pageSize int, version, logID uint32) error {
	m := bestMeta(f, pageSize)
	if m == nil {
		return berrors.ErrInvalid
	}
	for i := 0; i < 2; i++ {
		m.IncTxid()
		m.SetVersion(version)
		m.SetFlags(logID)
		buf := make([]byte, pageSize)
		p := common.LoadPage(buf)
		m.Write(p)
		if err := pwrite(f, buf, int64(p.Id())*int64(pageSize)); err != nil {
			return err
		}
		if err := syncData(f); err != nil {
			return err
		}
	}
	return nil
}

// PageLogTxids returns how many transaction IDs starting the page log used in
// this open, and ending it will use: the two empty commits of rewriteMetas, or
// 0 without a page log. The data does not change in them.
func (db *DB) PageLogTxids() int {
	if db.usePageLog {
		return 2
	}
	return 0
}

// errNeedsRecovery is returned for a read-only open of a file with a log.
var errNeedsRecovery = errors.New("page log needs recovery")

// recoverPageLog brings a file that was not closed properly back to its last
// durable transaction and to the normal format. It does nothing if the file
// does not use a log.
func (db *DB) recoverPageLog() error {
	best := bestMeta(db.file, db.pageSize)
	if best != nil && best.Version() == common.Version {
		// The marker is set after the log is created and cleared after
		// the file is complete, so any log here is a leftover.
		if db.readOnly {
			return nil
		}
		return removePageLog(db.path)
	}

	segs, err := readSegments(db.path)
	if err != nil {
		return err
	}
	if len(segs) == 0 && best == nil {
		return nil // not a log problem; the caller reports the invalid file
	}
	if len(segs) != 2 || segs[0].id != segs[1].id || (best != nil && best.Flags() != segs[0].id) {
		return fmt.Errorf("%w: %s", berrors.ErrPageLogMissing, db.path)
	}
	if db.readOnly {
		return errNeedsRecovery
	}
	if best == nil {
		db.pageSize = segs[0].pageSize
	}
	if err := db.replay(segs, best); err != nil {
		return err
	}
	if err := rewriteMetas(db.file, db.pageSize, common.Version, 0); err != nil {
		return err
	}
	return removePageLog(db.path)
}

// logSegment is a segment as found on disk.
type logSegment struct {
	path     string
	id       uint32
	pageSize int
	epoch    uint64
	synced   common.Txid
	records  []logRecord
}

type logRecord struct {
	path string
	off  int64
	size int
	txid common.Txid
}

// readSegments finds the valid records of both segments, oldest segment first.
func readSegments(path string) ([]logSegment, error) {
	var segs []logSegment
	for i := 0; i < 2; i++ {
		s, err := readSegment(segmentPath(path, i))
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if s != nil {
			segs = append(segs, *s)
		}
	}
	if len(segs) == 2 && segs[0].epoch > segs[1].epoch {
		segs[0], segs[1] = segs[1], segs[0]
	}
	return segs, nil
}

func readSegment(path string) (*logSegment, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}

	var s *logSegment
	for slot := int64(0); slot < 2; slot++ {
		var h [segHeaderLen]byte
		if n, _ := f.ReadAt(h[:], slot*segSlotSize); n < len(h) {
			continue
		}
		if string(h[:8]) != pageLogMagic || crc32.Checksum(h[:32], crcTable) != binary.LittleEndian.Uint32(h[32:]) {
			continue
		}
		epoch := binary.LittleEndian.Uint64(h[16:])
		if s == nil || epoch > s.epoch {
			s = &logSegment{
				path:     path,
				id:       binary.LittleEndian.Uint32(h[8:]),
				pageSize: int(binary.LittleEndian.Uint32(h[12:])),
				epoch:    epoch,
				synced:   common.Txid(binary.LittleEndian.Uint64(h[24:])),
			}
		}
	}
	if s == nil {
		return nil, nil
	}

	for off := int64(segDataStart); ; {
		rec, err := readRecord(f, off, info.Size())
		if err != nil {
			return nil, err
		}
		if rec == nil || binary.LittleEndian.Uint64(rec) != s.epoch {
			return s, nil
		}
		s.synced = max(s.synced, common.Txid(binary.LittleEndian.Uint64(rec[16:])))
		s.records = append(s.records, logRecord{path, off, len(rec), common.Txid(binary.LittleEndian.Uint64(rec[8:]))})
		off += 8 + int64(len(rec))
	}
}

// readRecord returns the record at off without its length and checksum, or
// nil if there is no complete record.
func readRecord(f *os.File, off, fileSize int64) ([]byte, error) {
	var h [8]byte
	if off+recHeaderLen > fileSize {
		return nil, nil
	}
	if _, err := f.ReadAt(h[:], off); err != nil {
		return nil, err
	}
	size := int64(binary.LittleEndian.Uint32(h[:]))
	if size < recHeaderLen-8 || off+8+size > fileSize {
		return nil, nil
	}
	rec := make([]byte, size)
	if _, err := f.ReadAt(rec, off+8); err != nil {
		return nil, err
	}
	if crc32.Checksum(rec, crcTable) != binary.LittleEndian.Uint32(h[4:]) {
		return nil, nil
	}
	return rec, nil
}

// replay writes the logged pages that may be missing in the database file and
// syncs it. It refuses to continue if a needed record is missing, rather than
// silently dropping durable transactions.
func (db *DB) replay(segs []logSegment, best *common.Meta) error {
	synced := max(segs[0].synced, segs[1].synced)
	last := synced
	var records []logRecord
	for _, s := range segs {
		for _, r := range s.records {
			if r.txid <= synced {
				continue
			}
			if r.txid != last+1 {
				return fmt.Errorf("%w: transaction %d follows %d in %s", berrors.ErrPageLogCorrupt, r.txid, last, r.path)
			}
			last = r.txid
			records = append(records, r)
		}
	}
	// A meta page is written to the file only after its record was synced.
	if best != nil && best.Txid() > last {
		return fmt.Errorf("%w: %s is at transaction %d but the log ends at %d", berrors.ErrPageLogCorrupt, db.path, best.Txid(), last)
	}
	db.Logger().Infof("page log: replaying %d transactions into %s", len(records), db.path)
	for _, r := range records {
		if err := db.replayRecord(r); err != nil {
			return err
		}
	}

	m := bestMeta(db.file, db.pageSize)
	if m == nil || (len(records) > 0 && m.Txid() != last) {
		return fmt.Errorf("%w: no valid meta page in %s after replay", berrors.ErrPageLogCorrupt, db.path)
	}
	// The file may have lost a size change.
	if info, err := db.file.Stat(); err != nil {
		return err
	} else if size := int64(m.Pgid()) * int64(db.pageSize); info.Size() < size {
		if err := db.truncate(size); err != nil {
			return err
		}
	}
	return syncData(db.file)
}

func (db *DB) replayRecord(r logRecord) error {
	f, err := os.Open(r.path)
	if err != nil {
		return err
	}
	defer f.Close()
	rec, err := readRecord(f, r.off, r.off+8+int64(r.size))
	if err != nil {
		return err
	}
	bad := fmt.Errorf("%w: transaction %d in %s", berrors.ErrPageLogCorrupt, r.txid, r.path)
	if rec == nil {
		return bad
	}
	for b := rec[recHeaderLen-8:]; len(b) > 0; {
		if len(b) < frameHeaderLen {
			return bad
		}
		id := binary.LittleEndian.Uint64(b)
		size := int64(binary.LittleEndian.Uint32(b[8:])) * int64(db.pageSize)
		used := int64(binary.LittleEndian.Uint32(b[12:]))
		b = b[frameHeaderLen:]
		if used > size || used > int64(len(b)) || id > uint64(maxMapSize/db.pageSize) {
			return bad
		}
		page := make([]byte, size)
		copy(page, b[:used])
		if err := pwrite(db.file, page, int64(id)*int64(db.pageSize)); err != nil {
			return err
		}
		b = b[used:]
	}
	return nil
}

// truncate changes the size of the database file.
func (db *DB) truncate(size int64) error {
	if err := hook("truncate", db.file.Name(), size, nil); err != nil {
		return err
	}
	return db.file.Truncate(size)
}
