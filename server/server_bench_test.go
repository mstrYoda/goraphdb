package server

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	graphdb "github.com/mstrYoda/goraphdb"
)

// BenchmarkCypherReturnNode quantifies the cost of the opt-in visualization
// graph payload and the compact binary response for queries that return nodes.
func BenchmarkCypherReturnNode(b *testing.B) {
	db, err := graphdb.Open(filepath.Join(b.TempDir(), "db"), graphdb.DefaultOptions())
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	const n = 100
	ids := make([]graphdb.NodeID, n)
	for i := 0; i < n; i++ {
		id, err := db.AddNodeWithLabels([]string{"Person"}, graphdb.Props{
			"name": "Person_" + string(rune('A'+i%26)),
			"age":  int64(20 + i%40),
		})
		if err != nil {
			b.Fatal(err)
		}
		ids[i] = id
	}
	for i := 0; i+1 < n; i++ {
		if _, err := db.AddEdge(ids[i], ids[i+1], "FOLLOWS", nil); err != nil {
			b.Fatal(err)
		}
	}
	srv := New(db, "")
	body := []byte(`{"query":"MATCH (p:Person) RETURN p LIMIT 25"}`)

	cases := []struct {
		name   string
		path   string
		header map[string]string
	}{
		{"json_default_no_graph", "/api/cypher", nil},
		{"json_graph_opt_in", "/api/cypher?graph=true", nil},
		{"binary_msgpack", "/api/cypher/binary", nil},
		{"binary_msgpack_graph", "/api/cypher/binary?graph=true", nil},
		{"accept_msgpack", "/api/cypher", map[string]string{"Accept": "application/x-msgpack"}},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			req := httptest.NewRequest(http.MethodPost, tc.path, bytes.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			for k, v := range tc.header {
				req.Header.Set(k, v)
			}
			rec := httptest.NewRecorder()
			// Warm up once.
			srv.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				b.Fatalf("status = %d body=%s", rec.Code, rec.Body.String())
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				rec := httptest.NewRecorder()
				req := httptest.NewRequest(http.MethodPost, tc.path, bytes.NewReader(body))
				req.Header.Set("Content-Type", "application/json")
				for k, v := range tc.header {
					req.Header.Set(k, v)
				}
				srv.ServeHTTP(rec, req)
				if rec.Code != http.StatusOK {
					b.Fatalf("status = %d body=%s", rec.Code, rec.Body.String())
				}
			}
		})
	}
}
