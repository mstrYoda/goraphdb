package replication

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"testing"
	"time"

	graphdb "github.com/mstrYoda/goraphdb"
)

func TestRaftRead_BarrierAndWaitApplied(t *testing.T) {
	c := newRaftTestCluster(t, 3)
	li := c.leader()
	fi := (li + 1) % 3
	if err := c.cms[fi].ReadBarrier(context.Background()); !errors.Is(err, graphdb.ErrReadOnlyReplica) {
		t.Fatalf("follower ReadBarrier: %v", err)
	}
	for i := 0; i < 20; i++ {
		wi := &graphdb.WriteIndex{}
		ctx := graphdb.WithWriteIndex(context.Background(), wi)
		id, err := c.dbs[li].Writer(ctx).AddNode(graphdb.Props{"i": i})
		if err != nil {
			t.Fatal(err)
		}
		if wi.Get() == 0 {
			t.Fatal("write returned no index")
		}
		// Read-your-writes on a follower: wait for the token, then read.
		if err := c.cms[fi].WaitApplied(context.Background(), wi.Get()); err != nil {
			t.Fatal(err)
		}
		if _, err := c.dbs[fi].GetNode(id); err != nil {
			t.Fatalf("follower missing node %d after WaitApplied: %v", id, err)
		}
		if err := c.cms[li].ReadBarrier(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	// An index that will never be reached times out.
	ctx, cancel := context.WithTimeout(context.Background(), 100e6)
	defer cancel()
	if err := c.cms[fi].WaitApplied(ctx, 1<<40); !errors.Is(err, ErrReadTimeout) {
		t.Fatalf("WaitApplied(future): %v", err)
	}
}

type httpResp struct {
	status int
	index  uint64
	body   map[string]any
}

func doHTTP(t *testing.T, method, url string, body any, hdr map[string]string) httpResp {
	t.Helper()
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(method, url, rd)
	req.Header.Set("Content-Type", "application/json")
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	out := httpResp{status: resp.StatusCode, body: map[string]any{}}
	_ = json.NewDecoder(resp.Body).Decode(&out.body)
	out.index, _ = strconv.ParseUint(resp.Header.Get("X-Graphdb-Index"), 10, 64)
	return out
}

func TestRaftRead_HTTPConsistencyModes(t *testing.T) {
	c := newRaftTestClusterHTTP(t, 3)
	li := c.leader()
	f1, f2 := (li+1)%3, (li+2)%3
	// Followers learn the leader's HTTP address from the election callback.
	waitFor(t, func() bool {
		return c.cms[f1].Router().LeaderHTTPAddr() != "" && c.cms[f2].Router().LeaderHTTPAddr() != ""
	})

	// Write through a follower: forwarded to the leader, index returned.
	w := doHTTP(t, "POST", c.httpURL(f1)+"/api/nodes", map[string]any{"props": map[string]any{"name": "x"}}, nil)
	if w.status != 201 || w.index == 0 {
		t.Fatalf("create via follower: status %d index %d body %v", w.status, w.index, w.body)
	}
	id := uint64(w.body["id"].(float64))
	path := fmt.Sprintf("/api/nodes/%d", id)

	// read-your-writes on the other follower with the token.
	r := doHTTP(t, "GET", c.httpURL(f2)+path, nil, map[string]string{
		"X-Graphdb-Read-Consistency": "read-your-writes",
		"X-Graphdb-Min-Index":        strconv.FormatUint(w.index, 10),
	})
	if r.status != 200 {
		t.Fatalf("RYW read on follower: %d %v", r.status, r.body)
	}
	// Default (leader): a follower proxies to the leader.
	if r := doHTTP(t, "GET", c.httpURL(f2)+path, nil, nil); r.status != 200 {
		t.Fatalf("leader read via follower: %d %v", r.status, r.body)
	}
	// Bad mode is rejected.
	if r := doHTTP(t, "GET", c.httpURL(f2)+path, nil, map[string]string{"X-Graphdb-Read-Consistency": "eventual"}); r.status != 400 {
		t.Fatalf("bad mode: %d", r.status)
	}

	// Atomic Cypher through a follower: the unique clash fails the whole
	// query; no node exists anywhere.
	if r := doHTTP(t, "POST", c.httpURL(li)+"/api/constraints", map[string]any{"label": "U", "property": "k"}, nil); r.status >= 300 {
		t.Fatalf("create constraint: %d %v", r.status, r.body)
	}
	q := map[string]any{"query": `CREATE (a:U {k: 1})`}
	if r := doHTTP(t, "POST", c.httpURL(f1)+"/api/cypher", q, nil); r.status != 200 || r.index == 0 {
		t.Fatalf("cypher create via follower: %d index %d %v", r.status, r.index, r.body)
	}
	q = map[string]any{"query": `CREATE (b:Person {n: 1})-[:R]->(c:U {k: 1})`}
	if r := doHTTP(t, "POST", c.httpURL(f1)+"/api/cypher", q, nil); r.status != 409 {
		t.Fatalf("conflicting cypher via follower: %d %v", r.status, r.body)
	}
	c.converge()
	for i, d := range c.dbs {
		if n, _ := d.FindByLabel("Person"); len(n) != 0 || d.EdgeCount() != 0 {
			t.Fatalf("node%d has data from a failed query", i+1)
		}
	}

	// A node added at runtime knows no peer list: it finds the leader's HTTP
	// address in the replicated member addresses.
	ni := c.addNode("")
	if r := doHTTP(t, "POST", c.httpURL(f1)+"/api/cluster/join", map[string]any{
		"node_id": "node4", "raft_addr": c.addrs[ni], "http_addr": c.httpURL(ni)}, nil); r.status != 200 {
		t.Fatalf("join via follower: %d %v", r.status, r.body)
	}
	c.converge()
	w = doHTTP(t, "POST", c.httpURL(ni)+"/api/nodes", map[string]any{"props": map[string]any{"via": "node4"}}, nil)
	if w.status != 201 || w.index == 0 {
		t.Fatalf("write via joined node: %d %v", w.status, w.body)
	}
	if r := doHTTP(t, "GET", fmt.Sprintf("%s/api/nodes/%d", c.httpURL(ni), uint64(w.body["id"].(float64))), nil, nil); r.status != 200 {
		t.Fatalf("leader read via joined node: %d %v", r.status, r.body)
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	for i := 0; i < 200; i++ {
		if cond() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatal("condition not met")
}
