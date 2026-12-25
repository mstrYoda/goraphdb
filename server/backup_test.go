package server

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mstrYoda/goraphdb"
)

func TestBackupDownload(t *testing.T) {
	s := authServer(t)
	do(s, "POST", "/api/cypher", "w", `{"query":"CREATE (n:P {v: 1}) RETURN n"}`)
	for _, tok := range []string{"", "r", "w"} {
		if r := do(s, "GET", "/api/backup", tok, ""); r.Code != 401 && r.Code != 403 {
			t.Errorf("token %q: %d", tok, r.Code)
		}
	}
	r := do(s, "GET", "/api/backup", "a", "")
	if r.Code != 200 || !strings.Contains(r.Header().Get("Content-Disposition"), ".gdbackup") {
		t.Fatal(r.Code, r.Header())
	}
	info, err := graphdb.Restore(r.Body, filepath.Join(t.TempDir(), "x"), graphdb.RestoreOptions{})
	if err != nil || info.Nodes != s.db.NodeCount() || info.Nodes == 0 {
		t.Fatal(info, err)
	}
	s.backups.busy.Lock()
	if r := do(s, "GET", "/api/backup", "a", ""); r.Code != 409 {
		t.Error(r.Code)
	}
	s.backups.busy.Unlock()
	if r := do(s, "POST", "/api/backups", "a", ""); r.Code != 409 || !strings.Contains(r.Body.String(), "-backup-dir") {
		t.Error(r.Code, r.Body)
	}
	if m := decodeJSONBody(t, do(s, "GET", "/api/backups", "a", "").Body.Bytes()); m["enabled"] != false {
		t.Error(m)
	}
}

// A backup that fails after it began must not look complete to the client.
func TestBrokenDownloadIsAnError(t *testing.T) {
	db := newServerTestDB(t)
	for i := range 300 {
		var b strings.Builder
		for k := range 3000 { // does not compress well
			b.WriteByte(byte('!' + (k*k*31+i*k*7+i*i)%90))
		}
		if _, err := db.AddNode(graphdb.Props{"b": b.String()}); err != nil {
			t.Fatal(err)
		}
	}
	s := New(db, "")
	srv := httptest.NewUnstartedServer(s)
	srv.Config.ConnState = func(c net.Conn, st http.ConnState) {
		if tc, ok := c.(*net.TCPConn); ok && st == http.StateNew {
			tc.SetWriteBuffer(4096)
		}
	}
	srv.Start()
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/api/backup")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var got bytes.Buffer
	io.CopyN(&got, resp.Body, 100)
	go db.Close()
	_, err = io.Copy(&got, resp.Body)
	if err == nil {
		// All of it was already on its way: then it must be good.
		if _, verr := graphdb.VerifyBackup(&got); verr != nil {
			t.Fatal("an incomplete download without an error:", verr)
		}
	}
}

func TestScheduledBackups(t *testing.T) {
	db := newServerTestDB(t)
	db.AddNode(graphdb.Props{"a": 1})
	dir := t.TempDir()
	mine := []string{"goraphdb-notes.gdbackup", "other-20200101T000000Z.gdbackup", "goraphdb-20200101T000000Z.gdbackup.txt"}
	for _, n := range append(mine, "goraphdb-20200101T000000Z.gdbackup", "goraphdb-20200102T000000Z.gdbackup") {
		os.WriteFile(filepath.Join(dir, n), []byte("x"), 0600)
	}
	s := New(db, "")
	// The newest file is years old, so the first one is due at once.
	stop, err := s.StartBackups(BackupSchedule{Dir: dir, Every: time.Hour, Keep: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	status := func() map[string]any {
		return decodeJSONBody(t, do(s, "GET", "/api/backups", "", "").Body.Bytes())
	}
	wait := func(what string, f func() bool) {
		t.Helper()
		for end := time.Now().Add(20 * time.Second); !f(); time.Sleep(10 * time.Millisecond) {
			if time.Now().After(end) {
				t.Fatal(what, status())
			}
		}
	}
	good := func() (n int) {
		files, _ := s.backups.files()
		for _, b := range files {
			f, err := os.Open(filepath.Join(dir, b.Name))
			if err != nil {
				continue
			}
			if _, err := graphdb.VerifyBackup(f); err == nil {
				n++
			}
			f.Close()
		}
		return n
	}
	wait("scheduled backup", func() bool { return good() == 1 && status()["running"] == false })
	if _, err := os.Stat(filepath.Join(dir, "goraphdb-20200101T000000Z.gdbackup")); !os.IsNotExist(err) {
		t.Error("the oldest backup is still there")
	}
	time.Sleep(1100 * time.Millisecond) // names have seconds
	if r := do(s, "POST", "/api/backups", "", ""); r.Code != 202 {
		t.Fatal(r.Code, r.Body)
	}
	wait("requested backup", func() bool { return good() == 2 && status()["running"] == false })
	for _, n := range mine {
		if _, err := os.Stat(filepath.Join(dir, n)); err != nil {
			t.Errorf("deleted a file that is not a backup of the server: %v", err)
		}
	}
	if files := status()["files"].([]any); len(files) != 2 {
		t.Error(files)
	}

	// A failure is visible and changes nothing else.
	os.Chmod(dir, 0500)
	defer os.Chmod(dir, 0700)
	if os.Geteuid() != 0 {
		do(s, "POST", "/api/backups", "", "")
		wait("failure", func() bool { return status()["last_error"] != nil })
		if out := do(s, "GET", "/metrics", "", "").Body.String(); !strings.Contains(out, "graphdb_backup_failures_total 1\n") || strings.Contains(out, "last_success_timestamp_seconds 0.0") {
			t.Error("metrics do not show the failure")
		}
		if b := decodeJSONBody(t, do(s, "GET", "/api/metrics", "", "").Body.Bytes())["backup"].(map[string]any); b["failing"] != true {
			t.Error(b)
		}
		if good() != 2 {
			t.Error("lost a good backup")
		}
	}
	if _, err := New(db, "").StartBackups(BackupSchedule{Dir: filepath.Join(dir, "sub")}); err == nil && os.Geteuid() != 0 {
		t.Error("a directory that cannot be written is accepted")
	}
}

func TestStopEndsBackup(t *testing.T) {
	s := New(newServerTestDB(t), "")
	stop, err := s.StartBackups(BackupSchedule{Dir: t.TempDir(), Every: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { stop(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("stop hangs")
	}
	if s.backups.ctx.Err() != context.Canceled {
		t.Error("not cancelled")
	}
}
