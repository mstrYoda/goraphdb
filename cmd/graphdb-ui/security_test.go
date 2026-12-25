package main

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

func TestLoopback(t *testing.T) {
	for a, want := range map[string]bool{"127.0.0.1:1": true, "[::1]:1": true, "localhost:1": true, "127.5.5.5:1": true,
		":7474": false, "0.0.0.0:1": false, "[::]:1": false, "10.0.0.1:1": false, "example.com:1": false, "junk": false} {
		if loopback(a) != want {
			t.Errorf("loopback(%q) = %v", a, !want)
		}
	}
}

func TestSecurityFlags(t *testing.T) {
	dir := t.TempDir()
	tokens, secret, short := dir+"/t.json", dir+"/s", dir+"/short"
	os.WriteFile(tokens, []byte(`{"tokens":[]}`), 0o600)
	os.WriteFile(secret, []byte(strings.Repeat("x", 40)+"\n"), 0o600)
	os.WriteFile(short, []byte("abc"), 0o600)
	raftPublic, raftLocal := []string{"10.0.0.1:7000"}, []string{"127.0.0.1:7000"}
	for _, c := range []struct {
		name    string
		f       securityFlags
		addr    string
		cluster []string
		ok      bool
	}{
		{"local, nothing set", securityFlags{}, "127.0.0.1:1", nil, true},
		{"public, nothing set", securityFlags{}, ":7474", nil, false},
		{"public, auth off", securityFlags{auth: "off"}, ":7474", nil, true},
		{"public, tokens", securityFlags{authFile: tokens}, ":7474", nil, true},
		{"missing token file", securityFlags{authFile: dir + "/none"}, "127.0.0.1:1", nil, false},
		{"off and tokens", securityFlags{auth: "off", authFile: tokens}, ":7474", nil, false},
		{"typo", securityFlags{auth: "of"}, ":7474", nil, false},
		{"cert without key", securityFlags{tlsCert: "x"}, "127.0.0.1:1", nil, false},
		{"local cluster", securityFlags{}, "127.0.0.1:1", raftLocal, true},
		{"public raft port", securityFlags{}, "127.0.0.1:1", raftPublic, false},
		{"public raft port, auth off", securityFlags{auth: "off"}, "127.0.0.1:1", raftPublic, true},
		{"public raft port, cluster tls off", securityFlags{clusterTLS: "off"}, "127.0.0.1:1", raftPublic, true},
		{"cluster with tokens, no secret", securityFlags{authFile: tokens}, "127.0.0.1:1", raftLocal, false},
		{"cluster with tokens and secret", securityFlags{authFile: tokens, clusterTokenFile: secret}, "127.0.0.1:1", raftLocal, true},
		{"short secret", securityFlags{authFile: tokens, clusterTokenFile: short}, "127.0.0.1:1", raftLocal, false},
		{"incomplete cluster certs", securityFlags{clusterCA: "x"}, "127.0.0.1:1", raftLocal, false},
	} {
		if _, err := c.f.load(c.addr, c.cluster); (err == nil) != c.ok {
			t.Errorf("%s: %v", c.name, err)
		}
	}
}

func freePort(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

// TestSecureClusterProcesses runs the real binary the way the README tells
// people to: generated tokens and certificates, HTTPS, three nodes, a killed
// leader.
func TestSecureClusterProcesses(t *testing.T) {
	if testing.Short() {
		t.Skip("starts processes")
	}
	dir := t.TempDir()
	bin := filepath.Join(dir, "graphdb-ui")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("%v %s", err, out)
	}
	run := func(args ...string) string {
		out, err := exec.Command(bin, args...).CombinedOutput()
		if err != nil {
			t.Fatalf("%v: %v %s", args, err, out)
		}
		return string(out)
	}
	if out, err := exec.Command(bin, "-db", dir+"/x", "-addr", ":0").CombinedOutput(); err == nil || !strings.Contains(string(out), "refusing to listen") {
		t.Fatalf("a public address without tokens: %v %s", err, out)
	}
	newToken := func(role string) (string, string) {
		out := run("-new-token", "test-"+role+":"+role)
		tok := regexp.MustCompile(`gdb_\S+`).FindString(out)
		entry := regexp.MustCompile(`(?m)^  (\{"name".*\})$`).FindStringSubmatch(out)
		if tok == "" || entry == nil {
			t.Fatalf("unexpected output %s", out)
		}
		return tok, entry[1]
	}
	writer, we := newToken("write")
	reader, re := newToken("read")
	tokens := dir + "/tokens.json"
	os.WriteFile(tokens, []byte(`{"tokens": [`+we+","+re+`]}`), 0o600)
	os.WriteFile(dir+"/secret", []byte(strings.Repeat("s3", 20)), 0o600)
	certs := dir + "/certs"
	run("-new-cluster-certs", certs, "-hosts", "127.0.0.1")
	crt, key := certs+"/127.0.0.1.crt", certs+"/127.0.0.1.key"

	ca, _ := os.ReadFile(certs + "/ca.crt")
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(ca)
	client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool}}}

	var http_, raft_, peers []string
	for i := 0; i < 3; i++ {
		http_, raft_ = append(http_, freePort(t)), append(raft_, freePort(t))
		peers = append(peers, fmt.Sprintf("n%d@%s@-@https://%s", i, raft_[i], http_[i]))
	}
	procs := make([]*exec.Cmd, 3)
	logs := make([]*bytes.Buffer, 3)
	for i := range procs {
		logs[i] = &bytes.Buffer{}
		procs[i] = exec.Command(bin, "-db", fmt.Sprintf("%s/n%d", dir, i), "-addr", http_[i], "-node-id", fmt.Sprintf("n%d", i),
			"-raft-addr", raft_[i], "-bootstrap", "-peers", strings.Join(peers, ","),
			"-auth-file", tokens, "-cluster-token-file", dir+"/secret",
			"-tls-cert", crt, "-tls-key", key, "-tls-ca", certs+"/ca.crt",
			"-cluster-ca", certs+"/ca.crt", "-cluster-cert", crt, "-cluster-key", key)
		procs[i].Stdout, procs[i].Stderr = logs[i], logs[i]
		if err := procs[i].Start(); err != nil {
			t.Fatal(err)
		}
	}
	defer func() {
		for i, p := range procs {
			if p.ProcessState == nil {
				p.Process.Kill()
				p.Wait()
			}
			if t.Failed() {
				t.Logf("node %d:\n%s", i, logs[i])
			}
		}
	}()

	call := func(i int, tok, query string) (int, string) {
		b, _ := json.Marshal(map[string]string{"query": query})
		req, _ := http.NewRequest("POST", "https://"+http_[i]+"/api/cypher", bytes.NewReader(b))
		req.Header.Set("Authorization", "Bearer "+tok)
		resp, err := client.Do(req)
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
		for end := time.Now().Add(30 * time.Second); time.Now().Before(end); time.Sleep(100 * time.Millisecond) {
			ok, s := f()
			if ok {
				return
			}
			last = s
		}
		t.Fatalf("%s: %s", what, last)
	}
	for i := range procs {
		until("write through a node", func() (bool, string) {
			code, s := call(i, writer, fmt.Sprintf("CREATE (n:P {v:%d}) RETURN n.v", i))
			return code == 200, fmt.Sprint(code, s)
		})
		if code, s := call(i, reader, "CREATE (n:P {v:9}) RETURN n.v"); code != 403 {
			t.Fatalf("read token: %d %s", code, s)
		}
	}
	leader := func() int {
		for i := range procs {
			resp, err := client.Get("https://" + http_[i] + "/api/health") // needs no token
			if err != nil {
				continue
			}
			var h struct{ Role string }
			json.NewDecoder(resp.Body).Decode(&h)
			resp.Body.Close()
			if h.Role == "leader" {
				return i
			}
		}
		return -1
	}
	l := leader()
	if l < 0 {
		t.Fatal("no leader")
	}
	procs[l].Process.Kill()
	procs[l].Wait()
	for i := range procs {
		if i == l {
			continue
		}
		until("read after failover", func() (bool, string) {
			code, s := call(i, reader, "MATCH (n:P) RETURN count(n) AS c")
			return code == 200 && strings.Contains(s, `"c":3}`), fmt.Sprint(code, s)
		})
	}
}
