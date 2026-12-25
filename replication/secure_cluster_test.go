package replication

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"testing"

	"github.com/hashicorp/raft"
	"github.com/mstrYoda/goraphdb/internal/tlsutil"
	"github.com/mstrYoda/goraphdb/server"
)

// clusterSecurity turns on mutual TLS and tokens in a raftTestCluster
// (nil = neither).
type clusterSecurity struct{ tls *tls.Config }

type mapAuth map[string]server.Principal

func (m mapAuth) Authenticate(t string) (server.Principal, bool) { p, ok := m[t]; return p, ok }

func (s *clusterSecurity) tlsConfig() *tls.Config {
	if s == nil {
		return nil
	}
	return s.tls
}

func (s *clusterSecurity) nodeToken() string {
	if s == nil {
		return ""
	}
	return "shared-node-secret"
}

func (s *clusterSecurity) apply(srv *server.Server) {
	if s == nil {
		return
	}
	srv.SetAuth(mapAuth{"r": {Name: "r", Role: server.RoleRead}, "w": {Name: "w", Role: server.RoleWrite}, "a": {Name: "a", Role: server.RoleAdmin}})
	srv.SetPeer(s.nodeToken(), nil)
}

func testCerts(t *testing.T) *tls.Config {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "c")
	if err := tlsutil.GenerateCluster(dir, []string{"127.0.0.1"}); err != nil {
		t.Fatal(err)
	}
	tc, err := tlsutil.Cluster(dir+"/ca.crt", dir+"/127.0.0.1.crt", dir+"/127.0.0.1.key")
	if err != nil {
		t.Fatal(err)
	}
	return tc
}

func (c *raftTestCluster) call(i int, method, path, token string, body any, headers ...string) (int, string) {
	c.t.Helper()
	b, _ := json.Marshal(body)
	req, _ := http.NewRequest(method, c.httpURL(i)+path, bytes.NewReader(b))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for h := 0; h+1 < len(headers); h += 2 {
		req.Header.Set(headers[h], headers[h+1])
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(out)
}

// allKnowLeader waits until every follower can forward to the leader. A follower
// learns of an election a moment after it; until then it answers 503.
func (c *raftTestCluster) allKnowLeader() {
	c.t.Helper()
	waitFor(c.t, func() bool {
		for _, cm := range c.cms {
			if cm != nil && !cm.IsLeader() && cm.Router().LeaderHTTPAddr() == "" {
				return false
			}
		}
		return true
	})
}

func TestSecureCluster(t *testing.T) {
	c := newRaftClusterSecure(t, 3, false, true, SnapshotConfig{}, &clusterSecurity{tls: testCerts(t)})
	l := c.leader()
	c.allKnowLeader()
	f := (l + 1) % 3
	q := func(s string) map[string]any { return map[string]any{"query": s} }

	// Every way a write travels from a follower to the leader.
	stale := []string{"X-Graphdb-Read-Consistency", "stale"} // no proxying: the router forwards
	for _, h := range [][]string{nil, stale} {
		if code, body := c.call(f, "POST", "/api/cypher", "w", q("CREATE (n:P {v:1}) RETURN n.v"), h...); code != 200 {
			t.Fatalf("write through a follower (%v): %d %s", h, code, body)
		}
		for _, node := range []int{l, f} {
			if code, body := c.call(node, "POST", "/api/cypher", "r", q("CREATE (n:P {v:2}) RETURN n.v"), h...); code != 403 {
				t.Fatalf("a read token wrote through node %d (%v): %d %s", node, h, code, body)
			}
			if code, _ := c.call(node, "POST", "/api/cypher", "", q("MATCH (n) RETURN n"), h...); code != 401 {
				t.Fatalf("no token on node %d: %d", node, code)
			}
		}
	}
	if code, body := c.call(f, "POST", "/api/nodes", "w", map[string]any{"props": map[string]any{"a": 1}}); code >= 300 {
		t.Fatalf("REST write through a follower: %d %s", code, body)
	}
	// Browsers send their Origin along; the leader's host name differs.
	if code, body := c.call(f, "POST", "/api/cypher", "r", q("MATCH (n:P) RETURN n.v"), "Origin", c.httpURL(f)); code != 200 {
		t.Fatalf("console on a follower: %d %s", code, body)
	}
	for _, tok := range []string{"", "r", "w", "a"} {
		if code, _ := c.call(l, "POST", "/api/write", tok, map[string]any{"op": "AddNode"}); code != 401 && code != 403 {
			t.Fatalf("/api/write accepted token %q: %d", tok, code)
		}
	}
	// The dashboard's aggregator logs in to its peers.
	_, body := c.call(f, "GET", "/api/cluster/nodes", "r", nil)
	var nodes struct {
		Nodes []struct {
			Reachable bool           `json:"reachable"`
			Stats     map[string]any `json:"stats"`
		} `json:"nodes"`
	}
	json.Unmarshal([]byte(body), &nodes)
	for _, n := range nodes.Nodes {
		if !n.Reachable || n.Stats == nil {
			t.Fatalf("aggregator could not read a peer: %s", body)
		}
	}
	if len(nodes.Nodes) != 3 {
		t.Fatalf("%d nodes", len(nodes.Nodes))
	}

	// A joining node gets the data over TLS.
	i := c.addNode("")
	join := map[string]any{"node_id": fmt.Sprintf("node%d", i+1), "raft_addr": c.addrs[i], "http_addr": c.httpURL(i)}
	if code, _ := c.call(f, "POST", "/api/cluster/join", "w", join); code != 403 {
		t.Fatalf("a write token changed the membership: %d", code)
	}
	if code, body := c.call(f, "POST", "/api/cluster/join", "shared-node-secret", join); code != 200 {
		t.Fatalf("join: %d %s", code, body)
	}
	c.converge()

	// Losing the leader loses nothing.
	c.stop(c.leader())
	c.leader()
	c.converge()
	if n := c.dbs[c.leader()].NodeCount(); n != 3 {
		t.Fatalf("%d nodes after failover, want 3", n)
	}
}

// Without a certificate of the cluster nobody can speak Raft to a node.
func TestSecureCluster_RaftPortRefusesStrangers(t *testing.T) {
	c := newRaftClusterSecure(t, 1, false, false, SnapshotConfig{}, &clusterSecurity{tls: testCerts(t)})
	c.leader()
	ask := func(tc *tls.Config) error {
		tr, err := newRaftTransport("127.0.0.1:0", "127.0.0.1:1", tc)
		if err != nil {
			t.Fatal(err)
		}
		defer tr.Close()
		tr.SetHeartbeatHandler(func(raft.RPC) {})
		var resp raft.RequestVoteResponse
		return tr.RequestVote("node1", raft.ServerAddress(c.addrs[0]), &raft.RequestVoteRequest{RPCHeader: raft.RPCHeader{ProtocolVersion: 3, ID: []byte("x"), Addr: []byte("127.0.0.1:1")}}, &resp)
	}
	if err := ask(c.secure.tls); err != nil {
		t.Fatalf("control: a cluster certificate must work: %v", err)
	}
	if ask(nil) == nil {
		t.Fatal("plaintext Raft was answered")
	}
	foreign := testCerts(t)
	foreign.RootCAs = c.secure.tls.RootCAs
	if ask(foreign) == nil {
		t.Fatal("a foreign certificate was accepted")
	}
	if !c.cms[0].IsLeader() {
		t.Fatal("the attempts disturbed the leader")
	}
}

func TestRaftAdvertise(t *testing.T) {
	if _, err := newRaftTransport("127.0.0.1:0", "0.0.0.0:7000", nil); err == nil {
		t.Fatal("0.0.0.0 cannot be reached by other nodes")
	}
	tr, err := newRaftTransport("0.0.0.0:0", "node1.example:7000", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tr.Close()
	if tr.LocalAddr() != "node1.example:7000" {
		t.Fatal(tr.LocalAddr())
	}
	if checkClusterTLS(&tls.Config{}) == nil {
		t.Fatal("a TLS config that does not verify clients was accepted")
	}
}

// Monitoring pages can ask any member through the one they are connected to.
func TestSecureCluster_AskAnotherNode(t *testing.T) {
	c := newRaftClusterSecure(t, 3, false, true, SnapshotConfig{}, &clusterSecurity{tls: testCerts(t)})
	l := c.leader()
	c.allKnowLeader()
	f := (l + 1) % 3
	c.call(l, "POST", "/api/cypher", "w", map[string]any{"query": "CREATE (n:P {v:1}) RETURN n.v"})
	c.converge()
	for i := range c.cms {
		id := fmt.Sprintf("node%d", i+1)
		code, body := c.call(f, "GET", "/api/metrics?node="+id, "r", nil)
		var m struct {
			NodeID string             `json:"node_id"`
			Raft   map[string]float64 `json:"raft"`
		}
		json.Unmarshal([]byte(body), &m)
		if code != 200 || m.NodeID != id || m.Raft["peers"] != 2 || m.Raft["has_leader"] != 1 || m.Raft["term"] < 1 || m.Raft["apply_lag"] != 0 {
			t.Fatalf("%s: %d %+v", id, code, m)
		}
		if (m.Raft["is_leader"] == 1) != (i == l) {
			t.Fatalf("%s: is_leader %v", id, m.Raft["is_leader"])
		}
	}
	if code, body := c.call(f, "GET", "/metrics", "r", nil); code != 200 || !bytes.Contains([]byte(body), []byte("graphdb_raft_apply_lag 0")) {
		t.Fatalf("no Raft series: %d", code)
	}
	if code, _ := c.call(f, "GET", "/api/metrics?node=nobody", "r", nil); code != 404 {
		t.Fatal(code)
	}
	leader := fmt.Sprintf("node%d", l+1)
	if code, _ := c.call(f, "GET", "/api/queries/stats?node="+leader, "r", nil); code != 403 {
		t.Fatalf("role check with ?node=: %d", code)
	}
	if code, body := c.call(f, "GET", "/api/queries/stats?node="+leader, "a", nil); code != 200 || !bytes.Contains([]byte(body), []byte("CREATE (n:P {v: ?})")) && !bytes.Contains([]byte(body), []byte("CREATE (n:P {v:?})")) {
		t.Fatalf("%d %s", code, body)
	}
}
