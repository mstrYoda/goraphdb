package replication

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	graphdb "github.com/mstrYoda/goraphdb"
	"github.com/mstrYoda/goraphdb/server"
)

// TestRouter_LocalReads verifies that reads are served locally on any replica.
func TestRouter_LocalReads(t *testing.T) {
	dir := t.TempDir()
	db, _ := graphdb.Open(dir, graphdb.Options{
		ShardCount: 1, EnableWAL: true, WALNoSync: true, Role: "leader",
	})
	defer db.Close()

	id, _ := db.AddNode(graphdb.Props{"name": "Alice"})

	router := NewRouter(db)

	// GetNode should work locally.
	node, err := router.GetNode(id)
	if err != nil {
		t.Fatalf("GetNode: %v", err)
	}
	if node.Props["name"] != "Alice" {
		t.Errorf("expected name=Alice, got %v", node.Props["name"])
	}

	// Cypher MATCH should work locally.
	result, err := router.Query(context.Background(), `MATCH (n) RETURN n`)
	if err != nil {
		t.Fatalf("Query MATCH: %v", err)
	}
	if len(result.Rows) != 1 {
		t.Errorf("expected 1 row, got %d", len(result.Rows))
	}
}

// TestRouter_LeaderWritesLocally verifies that the leader executes writes locally.
func TestRouter_LeaderWritesLocally(t *testing.T) {
	dir := t.TempDir()
	db, _ := graphdb.Open(dir, graphdb.Options{
		ShardCount: 1, EnableWAL: true, WALNoSync: true, Role: "leader",
	})
	defer db.Close()

	router := NewRouter(db)

	id, err := router.AddNode(graphdb.Props{"name": "Bob"})
	if err != nil {
		t.Fatalf("AddNode: %v", err)
	}

	node, _ := router.GetNode(id)
	if node.Props["name"] != "Bob" {
		t.Errorf("expected name=Bob, got %v", node.Props["name"])
	}
}

// TestRouter_FollowerForwardsWrites verifies that a follower forwards writes
// to the leader via HTTP.
func TestRouter_FollowerForwardsWrites(t *testing.T) {
	leaderDir := t.TempDir()
	followerDir := t.TempDir()

	// Set up leader with HTTP server.
	leader, _ := graphdb.Open(leaderDir, graphdb.Options{
		ShardCount: 1, EnableWAL: true, WALNoSync: true, Role: "leader",
	})
	defer leader.Close()

	mux := http.NewServeMux()
	mux.HandleFunc("/api/write", WriteHandler(leader))
	leaderServer := httptest.NewServer(mux)
	defer leaderServer.Close()

	// Set up follower with router pointing to leader.
	follower, _ := graphdb.Open(followerDir, graphdb.Options{
		ShardCount: 1, Role: "follower",
	})
	defer follower.Close()

	router := NewRouter(follower, WithLeaderHTTPAddr(leaderServer.URL))

	// Write through the router — should be forwarded to leader.
	id, err := router.AddNode(graphdb.Props{"name": "Charlie"})
	if err != nil {
		t.Fatalf("AddNode via router: %v", err)
	}
	if id == 0 {
		t.Fatal("expected valid node ID from leader")
	}

	// Verify the node exists on the leader.
	node, err := leader.GetNode(id)
	if err != nil {
		t.Fatalf("leader GetNode: %v", err)
	}
	if node.Props["name"] != "Charlie" {
		t.Errorf("expected name=Charlie on leader, got %v", node.Props["name"])
	}
}

// TestRouter_ForwardAddEdge verifies edge creation forwarding.
func TestRouter_ForwardAddEdge(t *testing.T) {
	leaderDir := t.TempDir()
	followerDir := t.TempDir()

	leader, _ := graphdb.Open(leaderDir, graphdb.Options{
		ShardCount: 1, EnableWAL: true, WALNoSync: true, Role: "leader",
	})
	defer leader.Close()

	// Create nodes on leader first.
	id1, _ := leader.AddNode(graphdb.Props{"name": "A"})
	id2, _ := leader.AddNode(graphdb.Props{"name": "B"})

	mux := http.NewServeMux()
	mux.HandleFunc("/api/write", WriteHandler(leader))
	leaderServer := httptest.NewServer(mux)
	defer leaderServer.Close()

	follower, _ := graphdb.Open(followerDir, graphdb.Options{
		ShardCount: 1, Role: "follower",
	})
	defer follower.Close()

	router := NewRouter(follower, WithLeaderHTTPAddr(leaderServer.URL))

	// Forward edge creation.
	edgeID, err := router.AddEdge(id1, id2, "KNOWS", graphdb.Props{"weight": 1.0})
	if err != nil {
		t.Fatalf("AddEdge via router: %v", err)
	}

	// Verify on leader.
	edge, err := leader.GetEdge(edgeID)
	if err != nil {
		t.Fatalf("leader GetEdge: %v", err)
	}
	if edge.Label != "KNOWS" {
		t.Errorf("expected label KNOWS, got %s", edge.Label)
	}
}

// TestRouter_ForwardDeleteNode verifies delete forwarding.
func TestRouter_ForwardDeleteNode(t *testing.T) {
	leaderDir := t.TempDir()
	followerDir := t.TempDir()

	leader, _ := graphdb.Open(leaderDir, graphdb.Options{
		ShardCount: 1, EnableWAL: true, WALNoSync: true, Role: "leader",
	})
	defer leader.Close()

	id, _ := leader.AddNode(graphdb.Props{"name": "ToDelete"})

	mux := http.NewServeMux()
	mux.HandleFunc("/api/write", WriteHandler(leader))
	leaderServer := httptest.NewServer(mux)
	defer leaderServer.Close()

	follower, _ := graphdb.Open(followerDir, graphdb.Options{
		ShardCount: 1, Role: "follower",
	})
	defer follower.Close()

	router := NewRouter(follower, WithLeaderHTTPAddr(leaderServer.URL))

	// Forward delete.
	err := router.DeleteNode(id)
	if err != nil {
		t.Fatalf("DeleteNode via router: %v", err)
	}

	// Verify node is gone on leader.
	_, err = leader.GetNode(id)
	if err == nil {
		t.Fatal("expected node to be deleted on leader")
	}
}

// TestRouter_NoLeaderError verifies the error when no leader is configured.
func TestRouter_NoLeaderError(t *testing.T) {
	dir := t.TempDir()
	db, _ := graphdb.Open(dir, graphdb.Options{
		ShardCount: 1, Role: "follower",
	})
	defer db.Close()

	router := NewRouter(db) // no leader addr

	_, err := router.AddNode(graphdb.Props{"name": "fail"})
	if err != ErrNoLeader {
		t.Fatalf("expected ErrNoLeader, got: %v", err)
	}
}

// TestRouter_DynamicLeaderAddr verifies that the leader address can be updated.
func TestRouter_DynamicLeaderAddr(t *testing.T) {
	dir := t.TempDir()
	db, _ := graphdb.Open(dir, graphdb.Options{
		ShardCount: 1, Role: "follower",
	})
	defer db.Close()

	router := NewRouter(db)

	if router.LeaderHTTPAddr() != "" {
		t.Fatal("expected empty leader addr initially")
	}

	router.SetLeaderHTTPAddr("http://leader:8080")

	if router.LeaderHTTPAddr() != "http://leader:8080" {
		t.Fatalf("expected leader addr to be set, got %s", router.LeaderHTTPAddr())
	}
}

// A parameterized write on a follower must reach the leader with its
// parameters, keeping the integer/float distinction.
func TestRouter_ForwardsQueryParams(t *testing.T) {
	leader, err := graphdb.Open(t.TempDir(), graphdb.Options{ShardCount: 1, EnableWAL: true, WALNoSync: true, Role: "leader"})
	if err != nil {
		t.Fatal(err)
	}
	defer leader.Close()
	leaderServer := httptest.NewServer(server.New(leader, ""))
	defer leaderServer.Close()
	follower, err := graphdb.Open(t.TempDir(), graphdb.Options{ShardCount: 1, Role: "follower"})
	if err != nil {
		t.Fatal(err)
	}
	defer follower.Close()

	front := server.New(follower, "")
	front.SetRouter(NewRouter(follower, WithLeaderHTTPAddr(leaderServer.URL)))
	post := func(path, body string) string {
		t.Helper()
		rec := httptest.NewRecorder()
		front.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, path, strings.NewReader(body)))
		if rec.Code != 200 {
			t.Fatalf("%s: %d %s", path, rec.Code, rec.Body)
		}
		return rec.Body.String()
	}
	post("/api/cypher", `{"query":"CREATE (p:Person {name: $n, i: $i, f: $f}) RETURN p.name","params":{"n":"Eve","i":5,"f":5.0}}`)

	var stmt struct {
		ID string `json:"stmt_id"`
	}
	if err := json.Unmarshal([]byte(post("/api/cypher/prepare", `{"query":"MATCH (p:Person {name: $n}) SET p.g = $g RETURN p.g"}`)), &stmt); err != nil {
		t.Fatal(err)
	}
	post("/api/cypher/execute", `{"stmt_id":"`+stmt.ID+`","params":{"n":"Eve","g":7}}`)

	// Native Go floats take the other encoding path.
	if _, err := NewRouter(follower, WithLeaderHTTPAddr(leaderServer.URL)).QueryWithParams(context.Background(),
		`MATCH (p:Person {name: $n}) SET p.h = $h RETURN p.h`, map[string]any{"n": "Eve", "h": 5.0}); err != nil {
		t.Fatal(err)
	}

	res, err := leader.Cypher(context.Background(), `MATCH (p:Person {name: "Eve"}) RETURN p.i, p.f, p.g, p.h`)
	if err != nil || len(res.Rows) != 1 {
		t.Fatalf("leader: %v %v", res, err)
	}
	want := map[string]any{"p.i": int64(5), "p.f": 5.0, "p.g": int64(7), "p.h": 5.0}
	for k, v := range want {
		if got := res.Rows[0][k]; got != v {
			t.Errorf("%s = %v (%T), want %v (%T)", k, got, got, v, v)
		}
	}
}

// A write without RETURN on a follower must run on the leader, also when the
// follower's own data has no match for it.
func TestRouter_ForwardsWritesWithoutReturn(t *testing.T) {
	leader, err := graphdb.Open(t.TempDir(), graphdb.Options{ShardCount: 1, EnableWAL: true, WALNoSync: true, Role: "leader"})
	if err != nil {
		t.Fatal(err)
	}
	defer leader.Close()
	leaderServer := httptest.NewServer(server.New(leader, ""))
	defer leaderServer.Close()
	follower, err := graphdb.Open(t.TempDir(), graphdb.Options{ShardCount: 1, Role: "follower"}) // empty: nothing replicated
	if err != nil {
		t.Fatal(err)
	}
	defer follower.Close()
	router := NewRouter(follower, WithLeaderHTTPAddr(leaderServer.URL))
	ctx := context.Background()

	for _, c := range []struct{ query, check string }{
		{`CREATE (n:Person {name: "A"})`, `MATCH (n:Person {name: "A"}) RETURN n.name`},
		{`MATCH (n:Person {name: "A"}) SET n.age = 3`, `MATCH (n:Person) WHERE n.age = 3 RETURN n.name`},
		{`MERGE (n:Person {name: "A"}) ON MATCH SET n.age = 4`, `MATCH (n:Person) WHERE n.age = 4 RETURN n.name`},
		{`MATCH (a:Person) CREATE (a)-[:X]->(b:Person {name: "B"})`, `MATCH (a:Person {name: "A"})-[:X]->(b) RETURN b.name`},
		{`MATCH (a:Person {name: "A"}) MATCH (b:Person {name: "B"}) MERGE (b)-[:Y]->(a)`, `MATCH (b:Person {name: "B"})-[:Y]->(a) RETURN a.name`},
		{`MATCH (a:Person {name: "A"}) DETACH DELETE a`, `MATCH (n:Person {name: "B"}) RETURN count(n)`},
	} {
		res, err := router.Query(ctx, c.query)
		if err != nil {
			t.Fatalf("%s: %v", c.query, err)
		}
		if len(res.Rows) != 0 || len(res.Columns) != 0 {
			t.Errorf("%s: columns %v rows %v, want none", c.query, res.Columns, res.Rows)
		}
		if res, err = leader.Cypher(ctx, c.check); err != nil || len(res.Rows) != 1 {
			t.Errorf("after %s: leader has %v, %v", c.query, res, err)
		}
	}
	if n := leader.NodeCount(); n != 1 {
		t.Errorf("leader has %d nodes, want 1", n)
	}
	if n := follower.NodeCount(); n != 0 {
		t.Errorf("follower wrote %d nodes itself", n)
	}
}
