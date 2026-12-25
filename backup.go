package graphdb

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"path/filepath"
	"time"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
)

// ---------------------------------------------------------------------------
// Backup and restore (design 0004)
//
// A backup is one gzip stream:
//
//	magic (8 bytes) | header length (4) | header (JSON)
//	for each shard: size (8) | bbolt file
//	SHA-256 of everything before it (32)
//
// Integers are big endian. It holds the database as of one moment; writes
// continue while it is made.
// ---------------------------------------------------------------------------

var backupMagic = [8]byte{'G', 'D', 'B', 'K', 'U', 'P', 0, 1}

const (
	maxBackupHeader = 1 << 20
	maxBackupShards = 1 << 12

	// restorePrefix names the directory a restore works in, inside the
	// target. Open refuses a database directory that contains one.
	restorePrefix = ".restoring-"
)

// ErrBadBackup is returned for data that is not a complete, undamaged backup.
var ErrBadBackup = errors.New("graphdb: not a valid backup")

// BackupInfo describes a backup.
type BackupInfo struct {
	CreatedAt time.Time `json:"created_at"`
	Shards    int       `json:"shards"`
	Nodes     uint64    `json:"nodes"`
	Edges     uint64    `json:"edges"`
	// RaftIndex is the last Raft log entry it includes, 0 outside a cluster.
	RaftIndex uint64 `json:"raft_index,omitempty"`
	// The highest IDs given out. A restored database continues after them, so
	// the ID of something deleted before the backup is not used again.
	LastNodeID uint64 `json:"last_node_id"`
	LastEdgeID uint64 `json:"last_edge_id"`
	// Bytes is the size of the database files in it, before compression.
	Bytes int64 `json:"bytes"`
}

// Backup writes a backup of the database to w. Reads and writes continue
// meanwhile. The backup holds everything committed before the call. A write or
// transaction that runs at the same time is in it completely or not at all.
//
// It fails when ctx is done or the database is closed. After an error, what
// was written is not a valid backup, which Restore and VerifyBackup detect.
func (db *DB) Backup(ctx context.Context, w io.Writer) (BackupInfo, error) {
	info := BackupInfo{CreatedAt: time.Now().UTC(), Shards: len(db.shards)}
	if db.isClosed() {
		return info, fmt.Errorf("graphdb: database is closed")
	}
	if len(db.shards) > 1 && !db.RaftMode() && db.follower.Load() {
		// Replicated writes are applied shard by shard, without the locks below.
		return info, fmt.Errorf("graphdb: backup: a follower with several shards cannot be backed up, use the leader: %w", ErrReadOnlyReplica)
	}
	copies, err := db.beginCopies()
	if err != nil {
		return info, fmt.Errorf("graphdb: backup: %w", err)
	}
	defer func() {
		for _, c := range copies {
			c.close()
		}
	}()
	for i, c := range copies {
		info.Bytes += c.tx.Size()
		info.Nodes += uint64(c.tx.Bucket(bucketNodes).Stats().KeyN)
		info.Edges += uint64(c.tx.Bucket(bucketEdges).Stats().KeyN)
		if k, _ := c.tx.Bucket(bucketNodes).Cursor().Last(); k != nil {
			info.LastNodeID = max(info.LastNodeID, decodeUint64(k))
		}
		if k, _ := c.tx.Bucket(bucketEdges).Cursor().Last(); k != nil {
			info.LastEdgeID = max(info.LastEdgeID, decodeUint64(k))
		}
		if i == 0 {
			meta := c.tx.Bucket(bucketMeta)
			if v := meta.Get(metaRaftApplied); v != nil {
				info.RaftIndex = decodeUint64(v)
			}
			if v := meta.Get(metaRaftNodeHi); v != nil { // the next one
				info.LastNodeID = max(info.LastNodeID, decodeUint64(v)-1)
			}
			if v := meta.Get(metaRaftEdgeHi); v != nil {
				info.LastEdgeID = max(info.LastEdgeID, decodeUint64(v)-1)
			}
		}
	}
	if p := db.primaryShard(); !db.RaftMode() {
		info.LastNodeID = max(info.LastNodeID, p.nextNodeID.Load())
		info.LastEdgeID = max(info.LastEdgeID, p.nextEdgeID.Load())
	}

	// gzip writes a few hundred bytes at a time.
	buf := bufio.NewWriterSize(&backupWriter{ctx: ctx, db: db, w: w}, 256<<10)
	zw, err := gzip.NewWriterLevel(buf, gzip.BestSpeed)
	if err != nil {
		return info, err
	}
	sum := sha256.New()
	out := io.MultiWriter(zw, sum)
	if err := writeBackup(out, info, copies); err != nil {
		return info, fmt.Errorf("graphdb: backup: %w", err)
	}
	if _, err := zw.Write(sum.Sum(nil)); err != nil {
		return info, fmt.Errorf("graphdb: backup: %w", err)
	}
	if err := zw.Close(); err != nil {
		return info, fmt.Errorf("graphdb: backup: %w", err)
	}
	if err := buf.Flush(); err != nil {
		return info, fmt.Errorf("graphdb: backup: %w", err)
	}
	return info, nil
}

func writeBackup(out io.Writer, info BackupInfo, copies []*shardCopy) error {
	header, err := json.Marshal(info)
	if err != nil {
		return err
	}
	b := append(backupMagic[:], binary.BigEndian.AppendUint32(nil, uint32(len(header)))...)
	if _, err := out.Write(append(b, header...)); err != nil {
		return err
	}
	for i, c := range copies {
		if _, err := out.Write(binary.BigEndian.AppendUint64(nil, uint64(c.tx.Size()))); err != nil {
			return err
		}
		n, err := c.tx.WriteFileTo(c.file, out)
		if err != nil {
			return fmt.Errorf("shard %d: %w", i, err)
		}
		if n != c.tx.Size() {
			return fmt.Errorf("shard %d: copied %d of %d bytes", i, n, c.tx.Size())
		}
	}
	return nil
}

// backupWriter ends a backup that is no longer wanted or possible.
type backupWriter struct {
	ctx context.Context
	db  *DB
	w   io.Writer
}

func (b *backupWriter) Write(p []byte) (int, error) {
	if err := b.ctx.Err(); err != nil {
		return 0, err
	}
	if b.db.isClosed() {
		return 0, errors.New("the database is closing")
	}
	return b.w.Write(p)
}

// shardCopy is a view of a shard at one moment that can be copied. The file
// is opened together with the transaction, so a compaction that replaces it
// meanwhile does not matter.
type shardCopy struct {
	tx   *bolt.Tx
	file *os.File
}

func (c *shardCopy) close() {
	_ = c.file.Close()
	_ = c.tx.Rollback()
}

// beginCopies begins on all shards between two writes.
func (db *DB) beginCopies() (copies []*shardCopy, err error) {
	if len(db.shards) > 1 {
		if db.wal != nil {
			db.writeOrder.Lock()
			defer db.writeOrder.Unlock()
		} else {
			db.shardGate.Lock()
			defer db.shardGate.Unlock()
		}
	}
	defer func() {
		if err != nil {
			for _, c := range copies {
				c.close()
			}
			copies = nil
		}
	}()
	for i, s := range db.shards {
		c, err := s.beginCopy()
		if err != nil {
			return copies, fmt.Errorf("shard %d: %w", i, err)
		}
		copies = append(copies, c)
	}
	return copies, nil
}

func (s *shard) beginCopy() (*shardCopy, error) {
	s.swapMu.RLock() // the path and the handle must be the same file
	defer s.swapMu.RUnlock()
	tx, err := s.bdb().Begin(false)
	if err != nil {
		return nil, err
	}
	f, err := tx.OpenFile()
	if err != nil {
		_ = tx.Rollback()
		return nil, err
	}
	return &shardCopy{tx: tx, file: f}, nil
}

// BackupToFile writes a backup to a new file at path and reads it back to
// check it. The file appears under its name only when it is complete.
func (db *DB) BackupToFile(ctx context.Context, path string) (BackupInfo, error) {
	tmp := path + ".partial"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0600)
	if err != nil {
		return BackupInfo{}, fmt.Errorf("graphdb: backup: %w", err)
	}
	done := false
	defer func() {
		_ = f.Close()
		if !done {
			_ = os.Remove(tmp)
		}
	}()
	info, err := db.Backup(ctx, f)
	if err != nil {
		return info, err
	}
	if err := f.Sync(); err != nil {
		return info, fmt.Errorf("graphdb: backup: %w", err)
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return info, fmt.Errorf("graphdb: backup: %w", err)
	}
	if _, err := VerifyBackup(f); err != nil {
		return info, err
	}
	if err := f.Close(); err != nil {
		return info, fmt.Errorf("graphdb: backup: %w", err)
	}
	if _, err := os.Lstat(path); err == nil {
		return info, fmt.Errorf("graphdb: backup: %s exists", path)
	}
	if err := os.Rename(tmp, path); err != nil {
		return info, fmt.Errorf("graphdb: backup: %w", err)
	}
	done = true
	syncDir(filepath.Dir(path))
	return info, nil
}

// VerifyBackup reads a whole backup and checks that it is complete and
// undamaged. Restore checks its contents as well.
func VerifyBackup(r io.Reader) (BackupInfo, error) {
	return readBackup(r, func(_ int, r io.Reader) error {
		_, err := io.Copy(io.Discard, r)
		return err
	})
}

// readBackup hands each shard's file to shard and checks the checksum. What
// shard received is only good if readBackup returns no error.
func readBackup(r io.Reader, shard func(i int, r io.Reader) error) (BackupInfo, error) {
	var info BackupInfo
	bad := func(what string, err error) (BackupInfo, error) {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			err = errors.New("the file ends too early")
		}
		return info, fmt.Errorf("%w: %s: %v", ErrBadBackup, what, err)
	}
	zr, err := gzip.NewReader(bufio.NewReaderSize(r, 1<<16))
	if err != nil {
		return bad("header", err)
	}
	in := &hashReader{r: zr, h: sha256.New()}
	var fixed [12]byte
	if _, err := io.ReadFull(in, fixed[:]); err != nil {
		return bad("header", err)
	}
	if !bytes.Equal(fixed[:7], backupMagic[:7]) {
		return bad("header", errors.New("this is something else"))
	}
	if fixed[7] != backupMagic[7] {
		return bad("header", fmt.Errorf("format %d is newer than this version of GoraphDB", fixed[7]))
	}
	n := binary.BigEndian.Uint32(fixed[8:])
	if n > maxBackupHeader {
		return bad("header", errors.New("damaged"))
	}
	header := make([]byte, n)
	if _, err := io.ReadFull(in, header); err != nil {
		return bad("header", err)
	}
	if err := json.Unmarshal(header, &info); err != nil {
		return bad("header", err)
	}
	if info.Shards < 1 || info.Shards > maxBackupShards {
		return bad("header", fmt.Errorf("%d shards", info.Shards))
	}
	for i := range info.Shards {
		var size [8]byte
		if _, err := io.ReadFull(in, size[:]); err != nil {
			return bad(fmt.Sprintf("shard %d", i), err)
		}
		want := binary.BigEndian.Uint64(size[:])
		if want > 1<<62 {
			return bad(fmt.Sprintf("shard %d", i), errors.New("damaged size"))
		}
		part := &io.LimitedReader{R: in, N: int64(want)}
		if err := shard(i, part); err != nil {
			if in.err != nil && in.err != io.EOF {
				return bad(fmt.Sprintf("shard %d", i), in.err)
			}
			return info, err
		}
		if part.N != 0 {
			return bad(fmt.Sprintf("shard %d", i), io.ErrUnexpectedEOF)
		}
	}
	sum := in.h.Sum(nil)
	var stored [sha256.Size]byte
	if _, err := io.ReadFull(zr, stored[:]); err != nil {
		return bad("checksum", err)
	}
	if !bytes.Equal(sum, stored[:]) {
		return bad("checksum", errors.New("the contents are damaged"))
	}
	// Reads the end of the gzip stream, with its own checksum.
	if n, err := io.Copy(io.Discard, zr); err != nil || n != 0 {
		if err == nil {
			err = errors.New("data after the end")
		}
		return bad("end", err)
	}
	return info, nil
}

type hashReader struct {
	r   io.Reader
	h   hash.Hash
	err error
}

func (h *hashReader) Read(p []byte) (int, error) {
	n, err := h.r.Read(p)
	h.h.Write(p[:n])
	if err != nil {
		h.err = err
	}
	return n, err
}

// RestoreOptions changes what Restore produces.
type RestoreOptions struct {
	// ForRaft prepares the database to become the first member of a new Raft
	// cluster (replication.FinishMigration does the rest). It needs a backup
	// with one shard; use MigrateToRaft on the restored database otherwise.
	ForRaft bool
}

// Restore creates a database in dir from a backup. dir must not exist or be
// empty: Restore never replaces data. It checks the checksum, the structure
// of the files and every record before the database appears in dir. Open it
// with Options.ShardCount = BackupInfo.Shards.
//
// The result is an independent database: what a backup of a cluster member
// says about its cluster is removed.
func Restore(r io.Reader, dir string, opts RestoreOptions) (info BackupInfo, err error) {
	entries, err := os.ReadDir(dir)
	if err != nil && !os.IsNotExist(err) {
		return info, fmt.Errorf("graphdb: restore: %w", err)
	}
	created := os.IsNotExist(err)
	for _, e := range entries {
		if e.Name() != "lost+found" { // the root of a volume
			return info, fmt.Errorf("graphdb: restore: %s is not empty (it contains %s); restore into a new directory", dir, e.Name())
		}
	}
	if err := os.MkdirAll(dir, 0750); err != nil {
		return info, fmt.Errorf("graphdb: restore: %w", err)
	}
	// Inside dir: it is the file system with the space, and dir itself can be
	// a mount point, which cannot be replaced.
	work, err := os.MkdirTemp(dir, restorePrefix)
	if err != nil {
		return info, fmt.Errorf("graphdb: restore: %w", err)
	}
	moved := 0
	defer func() {
		if err != nil && moved > 0 {
			return // Open refuses the directory while work exists
		}
		if rerr := os.RemoveAll(work); err == nil && rerr != nil {
			err = fmt.Errorf("graphdb: restore: %w", rerr)
		}
		if err != nil && created {
			_ = os.Remove(dir)
		}
	}()

	name := func(i int) string { return fmt.Sprintf("shard_%04d.db", i) }
	info, err = readBackup(r, func(i int, r io.Reader) error {
		if err := writeFileSync(filepath.Join(work, name(i)), r); err != nil {
			return fmt.Errorf("graphdb: restore: %w", err)
		}
		return nil
	})
	if err != nil {
		return info, err
	}
	if opts.ForRaft && info.Shards != 1 {
		return info, fmt.Errorf("graphdb: restore: the backup has %d shards and a Raft cluster needs one; restore it as a standalone database, then convert that with MigrateToRaft", info.Shards)
	}
	for i := range info.Shards {
		if err := cleanRestoredShard(filepath.Join(work, name(i)), i, info, opts); err != nil {
			return info, fmt.Errorf("graphdb: restore: shard %d: %w", i, err)
		}
	}
	if err := checkRestored(work, info); err != nil {
		return info, fmt.Errorf("graphdb: restore: %w", err)
	}
	for i := range info.Shards {
		if err := os.Rename(filepath.Join(work, name(i)), filepath.Join(dir, name(i))); err != nil {
			return info, fmt.Errorf("graphdb: restore: %w", err)
		}
		moved++
	}
	syncDir(dir)
	syncDir(filepath.Dir(filepath.Clean(dir)))
	return info, nil
}

// cleanRestoredShard checks the structure of a shard's file and removes what
// belongs to the node and cluster it came from. Above all the applied log
// positions: with them, a new cluster would skip its first writes.
func cleanRestoredShard(path string, i int, info BackupInfo, opts RestoreOptions) error {
	b, err := bolt.Open(path, 0600, &bolt.Options{NoSync: true})
	if err != nil {
		return fmt.Errorf("%w: %v", ErrBadBackup, err)
	}
	defer b.Close()
	err = b.View(func(tx *bolt.Tx) error {
		var first error
		for err := range tx.Check() {
			if first == nil {
				first = err
			}
		}
		if first == nil && (tx.Bucket(bucketMeta) == nil || tx.Bucket(bucketNodes) == nil || tx.Bucket(bucketEdges) == nil) {
			first = errors.New("not a GoraphDB database")
		}
		return first
	})
	if err != nil {
		return fmt.Errorf("%w: %v", ErrBadBackup, err)
	}
	err = b.Update(func(tx *bolt.Tx) error {
		meta := tx.Bucket(bucketMeta)
		var drop [][]byte
		c := meta.Cursor()
		for k, _ := c.First(); k != nil; k, _ = c.Next() {
			if bytes.HasPrefix(k, []byte("raft_")) || bytes.HasPrefix(k, metaAppliedLSN) {
				drop = append(drop, bytes.Clone(k))
			}
		}
		for _, k := range drop {
			if err := meta.Delete(k); err != nil {
				return err
			}
		}
		if i != 0 {
			return nil
		}
		if err := meta.Put(metaNextNodeID, encodeUint64(info.LastNodeID)); err != nil {
			return err
		}
		if err := meta.Put(metaNextEdgeID, encodeUint64(info.LastEdgeID)); err != nil {
			return err
		}
		if !opts.ForRaft {
			return nil
		}
		if err := meta.Put(metaRaftNodeHi, encodeUint64(info.LastNodeID+1)); err != nil {
			return err
		}
		if err := meta.Put(metaRaftEdgeHi, encodeUint64(info.LastEdgeID+1)); err != nil {
			return err
		}
		return meta.Put(metaRaftMigrated, []byte{1})
	})
	if err != nil {
		return err
	}
	if err := b.Sync(); err != nil {
		return err
	}
	return b.Close()
}

// checkRestored reads every record of the restored database.
func checkRestored(dir string, info BackupInfo) error {
	db, err := Open(dir, Options{ShardCount: info.Shards})
	if err != nil {
		return err
	}
	defer db.Close()
	rep, err := db.VerifyIntegrity()
	if err != nil {
		return err
	}
	if !rep.OK() {
		return fmt.Errorf("%w: %d damaged records, the first: %s", ErrBadBackup, len(rep.Errors), rep.Errors[0].Message)
	}
	if uint64(rep.NodesChecked) != info.Nodes || uint64(rep.EdgesChecked) != info.Edges {
		return fmt.Errorf("%w: found %d nodes and %d edges, expected %d and %d", ErrBadBackup, rep.NodesChecked, rep.EdgesChecked, info.Nodes, info.Edges)
	}
	return db.Close()
}
