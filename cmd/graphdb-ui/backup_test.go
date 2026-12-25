package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// TestDisasterRecovery loses a whole cluster under load and builds a new one
// from a backup, with the commands the README gives.
func TestDisasterRecovery(t *testing.T) {
	if testing.Short() {
		t.Skip("starts processes")
	}
	t.Parallel()
	dir := t.TempDir()
	bin := filepath.Join(dir, "graphdb-ui")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("%v %s", err, out)
	}
	addr := map[string]string{}
	at := func(kind string, i int) string {
		k := fmt.Sprint(kind, i)
		if addr[k] == "" {
			addr[k] = freePort(t)
		}
		return addr[k]
	}
	var procs []*exec.Cmd
	start := func(args ...string) *exec.Cmd {
		p := exec.Command(bin, args...)
		log := &bytes.Buffer{}
		p.Stdout, p.Stderr = log, log
		if err := p.Start(); err != nil {
			t.Fatal(err)
		}
		procs = append(procs, p)
		t.Cleanup(func() {
			if p.ProcessState == nil {
				p.Process.Kill()
				p.Wait()
			}
			if t.Failed() {
				t.Logf("%v\n%s", args, log)
			}
		})
		return p
	}
	client := &http.Client{Timeout: 10 * time.Second}
	cypher := func(i int, q string) (int, string) {
		b, _ := json.Marshal(map[string]string{"query": q})
		resp, err := client.Post("http://"+at("http", i)+"/api/cypher", "application/json", bytes.NewReader(b))
		if err != nil {
			return 0, err.Error()
		}
		defer resp.Body.Close()
		out, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(out)
	}
	until := func(what string, f func() (bool, string)) {
		t.Helper()
		var last string
		for end := time.Now().Add(30 * time.Second); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
			ok, s := f()
			if ok {
				return
			}
			last = s
		}
		t.Fatalf("%s: %s", what, last)
	}

	var peers []string
	for i := range 3 {
		peers = append(peers, fmt.Sprintf("n%d@%s@-@http://%s", i, at("raft", i), at("http", i)))
	}
	for i := range 3 {
		start("-db", fmt.Sprintf("%s/n%d", dir, i), "-addr", at("http", i), "-node-id", fmt.Sprint("n", i), "-raft-addr", at("raft", i), "-bootstrap", "-peers", strings.Join(peers, ","))
	}
	for i := range 3 {
		until("write through a node", func() (bool, string) {
			code, s := cypher(i, fmt.Sprintf("CREATE (n:Start {v:%d}) RETURN n.v", i))
			return code == 200, fmt.Sprint(code, s)
		})
	}
	var acked atomic.Int64
	stop, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		for v := int64(1); ; v++ {
			select {
			case <-stop:
				return
			default:
			}
			if code, s := cypher(int(v)%3, fmt.Sprintf("CREATE (n:Seq {v:%d})-[:NEXT]->(m:Half {v:%d}) RETURN n.v", v, v)); code != 200 {
				t.Errorf("write %d: %d %s", v, code, s)
				return
			}
			acked.Store(v)
		}
	}()
	until("some writes", func() (bool, string) { return acked.Load() > 100, "" })

	// Through every node, so also through followers.
	file := filepath.Join(dir, "x.gdbackup")
	var before int64
	for i := range 3 {
		before = acked.Load()
		resp, err := client.Get("http://" + at("http", i) + "/api/backup")
		if err != nil {
			t.Fatal(err)
		}
		b, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil || resp.StatusCode != 200 {
			t.Fatal(resp.StatusCode, err, string(b[:min(len(b), 200)]))
		}
		os.WriteFile(file, b, 0600)
	}
	until("more writes", func() (bool, string) { return acked.Load() > before+20, "" })
	close(stop)
	<-stopped
	for _, p := range procs {
		p.Process.Kill()
		p.Wait()
	}

	run := func(args ...string) string {
		out, err := exec.Command(bin, args...).CombinedOutput()
		if err != nil {
			t.Fatalf("%v: %v %s", args, err, out)
		}
		return string(out)
	}
	if out := run("-verify-backup", file); !strings.Contains(out, "complete and undamaged") {
		t.Fatal(out)
	}
	run("-restore", file, "-db", dir+"/new0", "-node-id", "new0", "-raft-addr", at("nraft", 0), "-addr", at("http", 10))
	if out, err := exec.Command(bin, "-restore", file, "-db", dir+"/new0").CombinedOutput(); err == nil || !strings.Contains(string(out), "not empty") {
		t.Fatalf("restored over a database: %v %s", err, out)
	}
	start("-db", dir+"/new0", "-addr", at("http", 10), "-node-id", "new0", "-raft-addr", at("nraft", 0))
	for i := 1; i < 3; i++ {
		start("-db", fmt.Sprintf("%s/new%d", dir, i), "-addr", at("http", 10+i), "-node-id", fmt.Sprint("new", i), "-raft-addr", at("nraft", i), "-join", "http://"+at("http", 10))
	}
	count := func(i int, q string) (n float64, s string) {
		code, s := cypher(i, q)
		var r struct{ Rows []map[string]float64 }
		json.Unmarshal([]byte(s), &r)
		if code != 200 || len(r.Rows) != 1 {
			return -1, fmt.Sprint(code, s)
		}
		return r.Rows[0]["c"], s
	}
	until("the first write to the new cluster", func() (bool, string) {
		code, s := cypher(10, "CREATE (n:After {v:1}) RETURN n.v")
		return code == 200, fmt.Sprint(code, s)
	})
	seq, s := count(10, "MATCH (n:Seq) RETURN count(n) AS c")
	high, _ := count(10, "MATCH (n:Seq) RETURN max(n.v) AS c")
	whole, _ := count(10, "MATCH (n:Seq)-[:NEXT]->(m:Half) RETURN count(m) AS c")
	if int64(seq) < before || seq != high || seq != whole {
		t.Fatalf("%v writes (highest %v, whole %v), %d were acknowledged before the backup: %s", seq, high, whole, before, s)
	}
	// The other nodes have the same data, also as local files.
	sums := map[string]bool{}
	for i := range 3 {
		until("a joined node", func() (bool, string) {
			resp, err := client.Get("http://" + at("http", 10+i) + "/api/stats")
			if err != nil {
				return false, err.Error()
			}
			resp.Body.Close()
			resp, err = client.Get("http://" + at("http", 10+i) + "/api/cluster/checksum")
			if err != nil {
				return false, err.Error()
			}
			defer resp.Body.Close()
			var c map[string]any
			json.NewDecoder(resp.Body).Decode(&c)
			resp2, err := client.Get("http://" + at("http", 10+i) + "/api/cluster/members")
			if err != nil {
				return false, err.Error()
			}
			m, _ := io.ReadAll(resp2.Body)
			resp2.Body.Close()
			if strings.Count(string(m), "new") < 3 {
				return false, string(m)
			}
			resp3, err := client.Get("http://" + at("http", 10) + "/api/cluster/checksum")
			if err != nil {
				return false, err.Error()
			}
			defer resp3.Body.Close()
			var l map[string]any
			json.NewDecoder(resp3.Body).Decode(&l)
			if c["checksum"] == nil || c["checksum"] != l["checksum"] {
				return false, fmt.Sprint(c, l)
			}
			sums[fmt.Sprint(c["checksum"])] = true
			return true, ""
		})
	}
	if code, s := cypher(12, "MATCH (n:After) RETURN count(n) AS c"); code != 200 || !strings.Contains(s, `"c":1}`) {
		t.Fatal(code, s)
	}
}
