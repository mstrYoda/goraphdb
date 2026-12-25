package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/mstrYoda/goraphdb"
)

// ---------------------------------------------------------------------------
// Backups (design 0004)
//
// GET /api/backup streams one to the client. StartBackups makes them on a
// schedule into a directory of this node.
// ---------------------------------------------------------------------------

const (
	backupPrefix = "goraphdb-"
	backupSuffix = ".gdbackup"
	backupTime   = "20060102T150405Z"

	// clientStall is how long a download may make no progress.
	clientStall = time.Minute
	// backupRetry is the pause after a scheduled backup failed.
	backupRetry = 5 * time.Minute
)

// BackupSchedule says where and when a node makes backups by itself.
type BackupSchedule struct {
	Dir   string
	Every time.Duration // 0 = only on request
	Keep  int           // older ones are deleted; 0 = keep all
}

type backupState struct {
	busy     sync.Mutex // held while a backup is made
	cfg      BackupSchedule
	ctx      context.Context // done when the server stops
	wg       sync.WaitGroup
	mu       sync.Mutex // guards the fields below
	running  bool
	started  time.Time
	last     time.Time // when the last good one was made
	took     time.Duration
	lastErr  string
	failures uint64
}

// BackupFile is a backup in the backup directory.
type BackupFile struct {
	Name      string    `json:"name"`
	Bytes     int64     `json:"bytes"`
	CreatedAt time.Time `json:"created_at"`
}

// StartBackups turns on backups to a directory. The returned function ends a
// running backup and stops the schedule.
func (s *Server) StartBackups(cfg BackupSchedule) (stop func(), err error) {
	if err := os.MkdirAll(cfg.Dir, 0700); err != nil {
		return nil, err
	}
	// Fails at the start instead of at night.
	probe, err := os.CreateTemp(cfg.Dir, ".probe-")
	if err != nil {
		return nil, err
	}
	probe.Close()
	os.Remove(probe.Name())

	b := &s.backups
	ctx, cancel := context.WithCancel(context.Background())
	b.cfg, b.ctx = cfg, ctx
	files, err := b.files()
	if err != nil {
		cancel()
		return nil, err
	}
	if len(files) > 0 {
		b.last = files[0].CreatedAt
	}
	if cfg.Every > 0 {
		b.wg.Add(1)
		go func() {
			defer b.wg.Done()
			for {
				// Counted from the newest file, so restarts change nothing.
				b.mu.Lock()
				wait := time.Until(b.last.Add(cfg.Every))
				if b.lastErr != "" {
					wait = max(wait, min(backupRetry, cfg.Every))
				}
				b.mu.Unlock()
				select {
				case <-ctx.Done():
					return
				case <-time.After(max(wait, 0)):
				}
				b.busy.Lock()
				s.backupToDir()
				b.busy.Unlock()
			}
		}()
	}
	return func() { cancel(); b.wg.Wait() }, nil
}

// backupToDir makes one backup and deletes old ones. The caller holds busy.
func (s *Server) backupToDir() {
	b := &s.backups
	start := time.Now()
	b.mu.Lock()
	b.running, b.started = true, start
	b.mu.Unlock()

	name := backupPrefix + start.UTC().Format(backupTime) + backupSuffix
	info, err := s.db.BackupToFile(b.ctx, filepath.Join(b.cfg.Dir, name))

	b.mu.Lock()
	b.running = false
	if err == nil {
		b.last, b.took, b.lastErr = start, time.Since(start), ""
	} else if b.ctx.Err() == nil {
		b.lastErr = err.Error()
		b.failures++
	}
	b.mu.Unlock()
	if err != nil {
		if b.ctx.Err() == nil {
			slog.Error("backup failed", "file", name, "error", err)
		}
		return
	}
	slog.Info("backup made", "file", name, "nodes", info.Nodes, "edges", info.Edges, "took", time.Since(start).Round(time.Millisecond))
	b.prune()
}

// prune deletes the oldest backups, and only files that this server names.
func (b *backupState) prune() {
	if b.cfg.Keep <= 0 {
		return
	}
	files, err := b.files()
	if err != nil {
		slog.Warn("backup: cannot list old backups", "error", err)
		return
	}
	for _, f := range files[min(b.cfg.Keep, len(files)):] {
		if err := os.Remove(filepath.Join(b.cfg.Dir, f.Name)); err != nil {
			slog.Warn("backup: cannot delete an old backup", "file", f.Name, "error", err)
			continue
		}
		slog.Info("old backup deleted", "file", f.Name)
	}
}

// files lists the backups in the directory, newest first.
func (b *backupState) files() ([]BackupFile, error) {
	entries, err := os.ReadDir(b.cfg.Dir)
	if err != nil {
		return nil, err
	}
	files := []BackupFile{}
	for _, e := range entries {
		at, ok := strings.CutPrefix(e.Name(), backupPrefix)
		at, ok2 := strings.CutSuffix(at, backupSuffix)
		made, err := time.Parse(backupTime, at)
		if !ok || !ok2 || err != nil || !e.Type().IsRegular() {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue // deleted meanwhile
		}
		files = append(files, BackupFile{Name: e.Name(), Bytes: info.Size(), CreatedAt: made})
	}
	slices.SortFunc(files, func(a, b BackupFile) int { return b.CreatedAt.Compare(a.CreatedAt) })
	return files, nil
}

// handleBackup streams a backup of this node. In a cluster, a request without
// ?node= goes to the leader (see consistentRead), so the backup holds every
// write that was acknowledged before it.
func (s *Server) handleBackup(w http.ResponseWriter, r *http.Request) {
	if !s.backups.busy.TryLock() {
		writeError(w, 409, "a backup is already running")
		return
	}
	defer s.backups.busy.Unlock()
	out := &download{w: w, rc: http.NewResponseController(w), name: backupPrefix + time.Now().UTC().Format(backupTime) + backupSuffix}
	_, err := s.db.Backup(r.Context(), out)
	if err == nil {
		// Not left to the next request on this connection.
		_ = out.rc.SetWriteDeadline(time.Time{})
		return
	}
	if !out.begun {
		code := 500
		if errors.Is(err, graphdb.ErrReadOnlyReplica) {
			code = 409
		}
		writeError(w, code, err.Error())
		return
	}
	slog.Warn("backup download ended early", "error", err)
	// Breaks the connection, so the client does not take it for complete.
	panic(http.ErrAbortHandler)
}

// download sends the headers with the first byte, so an error before that can
// still be reported, and gives up on a client that stopped reading.
type download struct {
	w     http.ResponseWriter
	rc    *http.ResponseController
	name  string
	begun bool
}

func (d *download) Write(p []byte) (int, error) {
	if !d.begun {
		d.begun = true
		d.w.Header().Set("Content-Type", "application/octet-stream")
		d.w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=%q", d.name))
		d.w.Header().Set("Cache-Control", "no-store")
	}
	_ = d.rc.SetWriteDeadline(time.Now().Add(clientStall))
	return d.w.Write(p)
}

type backupStatus struct {
	Enabled bool `json:"enabled"`
	// The rest is only there if the server has a backup directory.
	Dir        string       `json:"dir,omitempty"`
	EveryMs    int64        `json:"every_ms,omitempty"`
	Keep       int          `json:"keep,omitempty"`
	Running    bool         `json:"running"`
	StartedAt  *time.Time   `json:"started_at,omitempty"`
	LastAt     *time.Time   `json:"last_at,omitempty"`
	LastTookMs int64        `json:"last_took_ms,omitempty"`
	LastError  string       `json:"last_error,omitempty"`
	Files      []BackupFile `json:"files"`
}

func (s *Server) handleListBackups(w http.ResponseWriter, _ *http.Request) {
	b := &s.backups
	if b.ctx == nil {
		writeJSON(w, 200, backupStatus{Files: []BackupFile{}})
		return
	}
	files, err := b.files()
	if err != nil {
		writeError(w, 500, err.Error())
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	st := backupStatus{Enabled: true, Dir: b.cfg.Dir, EveryMs: b.cfg.Every.Milliseconds(), Keep: b.cfg.Keep, Running: b.running, LastTookMs: b.took.Milliseconds(), LastError: b.lastErr, Files: files}
	if b.running {
		st.StartedAt = &b.started
	}
	if !b.last.IsZero() {
		st.LastAt = &b.last
	}
	writeJSON(w, 200, st)
}

// handleMakeBackup starts a backup to the directory; GET /api/backups tells
// how it went.
func (s *Server) handleMakeBackup(w http.ResponseWriter, _ *http.Request) {
	b := &s.backups
	if b.ctx == nil {
		writeError(w, 409, "this server has no backup directory (-backup-dir); GET /api/backup downloads a backup")
		return
	}
	if !b.busy.TryLock() {
		writeError(w, 409, "a backup is already running")
		return
	}
	b.mu.Lock()
	b.running, b.started = true, time.Now() // for a status request that comes at once
	b.mu.Unlock()
	b.wg.Add(1)
	go func() {
		defer b.wg.Done()
		defer b.busy.Unlock()
		s.backupToDir()
	}()
	writeJSON(w, 202, map[string]bool{"started": true})
}

// summary is what everyone who may read metrics can know about backups, nil
// without a backup directory.
func (b *backupState) summary() map[string]any {
	if b.ctx == nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	at := int64(0)
	if !b.last.IsZero() {
		at = b.last.UnixMilli()
	}
	return map[string]any{"every_ms": b.cfg.Every.Milliseconds(), "last_at_ms": at, "failing": b.lastErr != ""}
}

func (b *backupState) writeMetrics(w io.Writer) {
	if b.ctx == nil {
		return
	}
	b.mu.Lock()
	last, took, failures := b.last, b.took, b.failures
	b.mu.Unlock()
	at := 0.0
	if !last.IsZero() {
		at = float64(last.UnixMilli()) / 1000
	}
	head(w, "graphdb_backup_last_success_timestamp_seconds", "When the newest backup in the backup directory was made, 0 = never", "gauge")
	fmt.Fprintf(w, "graphdb_backup_last_success_timestamp_seconds %f\n", at)
	head(w, "graphdb_backup_interval_seconds", "Configured time between backups, 0 = only on request", "gauge")
	fmt.Fprintf(w, "graphdb_backup_interval_seconds %g\n", b.cfg.Every.Seconds())
	head(w, "graphdb_backup_last_duration_seconds", "Duration of the last backup of this process", "gauge")
	fmt.Fprintf(w, "graphdb_backup_last_duration_seconds %g\n", took.Seconds())
	head(w, "graphdb_backup_failures_total", "Backups to the backup directory that failed", "counter")
	fmt.Fprintf(w, "graphdb_backup_failures_total %d\n", failures)
}
