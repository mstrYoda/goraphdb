package server

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	graphdb "github.com/mstrYoda/goraphdb"
	"github.com/vmihailenco/msgpack/v5"
)

func batchTestServer(t *testing.T) (*graphdb.DB, *Server) {
	t.Helper()
	db, err := graphdb.Open(filepath.Join(t.TempDir(), "db"), graphdb.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db, New(db, "")
}

func TestCypherBatchEndpointJSONAndMsgpack(t *testing.T) {
	db, srv := batchTestServer(t)
	body := []byte(`{"queries":["CREATE (a:Batch {name: \"A\"}) RETURN a.name","CREATE (b:Batch {name: \"B\"}) RETURN b.name"]}`)
	req := httptest.NewRequest(http.MethodPost, "/api/cypher/batch", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	var decoded struct {
		Results []struct {
			Columns  []string         `json:"columns"`
			Rows     []map[string]any `json:"rows"`
			RowCount int              `json:"rowCount"`
		} `json:"results"`
		RowCount int `json:"rowCount"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &decoded); err != nil {
		t.Fatalf("decode: %v (%s)", err, rec.Body.String())
	}
	if len(decoded.Results) != 2 || decoded.RowCount != 2 {
		t.Fatalf("response = %+v", decoded)
	}
	if decoded.Results[0].Rows[0]["a.name"] != "A" || decoded.Results[1].Rows[0]["b.name"] != "B" {
		t.Fatalf("rows = %+v", decoded.Results)
	}
	if db.NodeCount() != 2 {
		t.Fatalf("node count = %d, want 2", db.NodeCount())
	}

	// msgpack response
	req = httptest.NewRequest(http.MethodPost, "/api/cypher/batch", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/x-msgpack")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Header().Get("Content-Type") != "application/x-msgpack" {
		t.Fatalf("binary status=%d ct=%q body=%s", rec.Code, rec.Header().Get("Content-Type"), rec.Body.String())
	}
	var bm struct {
		Results []struct {
			Rows []map[string]any `msgpack:"rows"`
		} `msgpack:"results"`
	}
	if err := msgpack.NewDecoder(rec.Body).Decode(&bm); err != nil {
		t.Fatalf("decode msgpack: %v", err)
	}
	if len(bm.Results) != 2 || bm.Results[0].Rows[0]["a.name"] != "A" {
		t.Fatalf("msgpack results = %+v", bm)
	}
}

func TestCypherBatchEndpointAtomicError(t *testing.T) {
	db, srv := batchTestServer(t)
	if err := db.CreateUniqueConstraint("Person", "name"); err != nil {
		t.Fatal(err)
	}
	body := []byte(`{"queries":["CREATE (a:Person {name: \"Dup\"}) RETURN a.name","CREATE (b:Person {name: \"Dup\"}) RETURN b.name"]}`)
	req := httptest.NewRequest(http.MethodPost, "/api/cypher/batch", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusConflict {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	if db.NodeCount() != 0 {
		t.Fatalf("node count after failed batch = %d, want 0", db.NodeCount())
	}

	// Empty/malformed requests retain the standard error envelope.
	for _, raw := range []string{`{"queries":[]}`, `{"queries":["  "]}`, `not-json`} {
		req := httptest.NewRequest(http.MethodPost, "/api/cypher/batch", bytes.NewReader([]byte(raw)))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("%s: status=%d body=%s", raw, rec.Code, rec.Body.String())
		}
	}
}
