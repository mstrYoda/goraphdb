package server

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	graphdb "github.com/mstrYoda/goraphdb"
	"github.com/vmihailenco/msgpack/v5"
)

func newServerTestDB(t *testing.T) *graphdb.DB {
	t.Helper()
	db, err := graphdb.Open(filepath.Join(t.TempDir(), "db"), graphdb.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	alice, err := db.AddNodeWithLabels([]string{"Person"}, graphdb.Props{"name": "Alice"})
	if err != nil {
		t.Fatal(err)
	}
	bob, err := db.AddNodeWithLabels([]string{"Person"}, graphdb.Props{"name": "Bob"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.AddEdge(alice, bob, "FOLLOWS", nil); err != nil {
		t.Fatal(err)
	}
	return db
}

func postCypher(t *testing.T, srv *Server, path, body string, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, path, bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	return rec
}

func decodeJSONBody(t *testing.T, body []byte) map[string]any {
	t.Helper()
	var out map[string]any
	if err := json.Unmarshal(body, &out); err != nil {
		t.Fatalf("decode JSON: %v (%s)", err, body)
	}
	return out
}

func TestCypherGraphPayloadOptIn(t *testing.T) {
	srv := New(newServerTestDB(t), "")
	const query = `{"query":"MATCH (n:Person) RETURN n"}`

	// Default: graph payload is omitted and no edge lookups happen.
	rec := postCypher(t, srv, "/api/cypher", query, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d body=%s", rec.Code, rec.Body.String())
	}
	resp := decodeJSONBody(t, rec.Body.Bytes())
	if _, exists := resp["graph"]; exists {
		t.Fatalf("default response must omit graph payload, got %v", resp["graph"])
	}
	if resp["rowCount"].(float64) != 2 {
		t.Fatalf("rowCount = %v, want 2", resp["rowCount"])
	}

	// Query parameter opt-in.
	rec = postCypher(t, srv, "/api/cypher?graph=true", query, nil)
	resp = decodeJSONBody(t, rec.Body.Bytes())
	graph, ok := resp["graph"].(map[string]any)
	if !ok {
		t.Fatalf("graph=true response missing graph: %s", rec.Body.String())
	}
	nodes := graph["nodes"].([]any)
	edges := graph["edges"].([]any)
	if len(nodes) != 2 || len(edges) != 1 {
		t.Fatalf("graph = %d nodes / %d edges, want 2/1", len(nodes), len(edges))
	}

	// Header opt-in.
	rec = postCypher(t, srv, "/api/cypher", query, map[string]string{
		HeaderIncludeGraph: "true",
	})
	resp = decodeJSONBody(t, rec.Body.Bytes())
	if _, ok := resp["graph"].(map[string]any); !ok {
		t.Fatalf("header opt-in response missing graph: %s", rec.Body.String())
	}

	// Explicit opt-out via query parameter.
	rec = postCypher(t, srv, "/api/cypher?graph=false", query, map[string]string{
		HeaderIncludeGraph: "true",
	})
	resp = decodeJSONBody(t, rec.Body.Bytes())
	if _, exists := resp["graph"]; exists {
		t.Fatalf("graph=false should omit graph payload")
	}
}

func TestCypherPreparedGraphPayloadOptIn(t *testing.T) {
	srv := New(newServerTestDB(t), "")
	rec := postCypher(t, srv, "/api/cypher/prepare", `{"query":"MATCH (n:Person) RETURN n"}`, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("prepare status = %d body=%s", rec.Code, rec.Body.String())
	}
	prep := decodeJSONBody(t, rec.Body.Bytes())
	stmtID := prep["stmt_id"].(string)

	execBody := `{"stmt_id":"` + stmtID + `"}`

	rec = postCypher(t, srv, "/api/cypher/execute", execBody, nil)
	resp := decodeJSONBody(t, rec.Body.Bytes())
	if _, exists := resp["graph"]; exists {
		t.Fatalf("prepared default response must omit graph")
	}

	rec = postCypher(t, srv, "/api/cypher/execute", execBody, map[string]string{
		HeaderIncludeGraph: "true",
	})
	resp = decodeJSONBody(t, rec.Body.Bytes())
	if _, ok := resp["graph"].(map[string]any); !ok {
		t.Fatalf("prepared opt-in response missing graph: %s", rec.Body.String())
	}
}

func TestCypherBinaryResponse(t *testing.T) {
	srv := New(newServerTestDB(t), "")
	const body = `{"query":"MATCH (a:Person)-[:FOLLOWS]->(b:Person) RETURN a, b"}`

	// Explicit binary endpoint, includes columns/rows and omits graph by default.
	rec := postCypher(t, srv, "/api/cypher/binary", body, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("binary status = %d body=%s", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/x-msgpack" {
		t.Fatalf("binary Content-Type = %q", ct)
	}
	type binaryGraph struct {
		Nodes []map[string]any `msgpack:"nodes"`
		Edges []map[string]any `msgpack:"edges"`
	}
	type binaryResp struct {
		Columns    []string         `msgpack:"columns"`
		Rows       []map[string]any `msgpack:"rows"`
		Graph      *binaryGraph     `msgpack:"graph"`
		RowCount   int              `msgpack:"rowCount"`
		ExecTimeMs float64          `msgpack:"execTimeMs"`
	}
	var decoded binaryResp
	if err := msgpack.Unmarshal(rec.Body.Bytes(), &decoded); err != nil {
		t.Fatalf("decode msgpack: %v", err)
	}
	if decoded.Graph != nil {
		t.Fatalf("binary default response must omit graph, got %+v", decoded.Graph)
	}
	if decoded.RowCount != 1 || len(decoded.Rows) != 1 || len(decoded.Columns) != 2 {
		t.Fatalf("binary response = %+v", decoded)
	}

	// Binary endpoint with opt-in graph.
	rec = postCypher(t, srv, "/api/cypher/binary?graph=true", body, nil)
	decoded = binaryResp{}
	if err := msgpack.Unmarshal(rec.Body.Bytes(), &decoded); err != nil {
		t.Fatalf("decode msgpack with graph: %v", err)
	}
	if decoded.Graph == nil || len(decoded.Graph.Nodes) != 2 || len(decoded.Graph.Edges) != 1 {
		t.Fatalf("binary opt-in response graph = %+v", decoded.Graph)
	}

	// Accept negotiation on the normal endpoint yields msgpack too.
	rec = postCypher(t, srv, "/api/cypher", body, map[string]string{
		"Accept": "application/x-msgpack",
	})
	if ct := rec.Header().Get("Content-Type"); ct != "application/x-msgpack" {
		t.Fatalf("negotiated Content-Type = %q", ct)
	}
	decoded = binaryResp{}
	if err := msgpack.Unmarshal(rec.Body.Bytes(), &decoded); err != nil {
		t.Fatalf("decode negotiated msgpack: %v", err)
	}
	if decoded.Graph != nil || decoded.RowCount != 1 {
		t.Fatalf("negotiated response = %+v", decoded)
	}

	// JSON remains the default.
	rec = postCypher(t, srv, "/api/cypher", body, nil)
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Fatalf("default Content-Type = %q", ct)
	}
}
