package server

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"runtime"
	"testing"
)

type discardResponseWriter struct {
	header http.Header
}

func (w *discardResponseWriter) Header() http.Header         { return w.header }
func (w *discardResponseWriter) WriteHeader(int)             {}
func (w *discardResponseWriter) Write(p []byte) (int, error) { return len(p), nil }

type resettableBody struct {
	r *bytes.Reader
}

func (b *resettableBody) Read(p []byte) (int, error) { return b.r.Read(p) }
func (b *resettableBody) Close() error               { return nil }

func TestCORSHeadersRequireOrigin(t *testing.T) {
	srv := New(newServerTestDB(t), "")
	req := httptest.NewRequest(http.MethodGet, "/api/health", nil)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "" {
		t.Fatalf("no-Origin response has Access-Control-Allow-Origin=%q", got)
	}

	req = httptest.NewRequest(http.MethodGet, "/api/health", nil)
	req.Header.Set("Origin", "http://"+req.Host)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "http://"+req.Host {
		t.Fatalf("Origin response Access-Control-Allow-Origin=%q, want the server's own origin", got)
	}
}

func TestParseSimpleCypherQueryJSON(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
		ok   bool
	}{
		{"compact", `{"query":"MATCH (p:Person {name: \"Alice\"}) RETURN p.name"}`, `MATCH (p:Person {name: "Alice"}) RETURN p.name`, true},
		{"whitespace", " \n{ \"query\" : \"RETURN 1\" }\t", "RETURN 1", true},
		{"html escape", `{"query":"RETURN \"a\u003cb\""}`, `RETURN "a<b"`, true},
		{"surrogate pair", `{"query":"\ud83d\ude00"}`, "😀", true},
		{"extra field fallback", `{"query":"RETURN 1","extra":true}`, "", false},
		{"duplicate key fallback", `{"query":"a","query":"b"}`, "", false},
		{"invalid escape", `{"query":"\q"}`, "", false},
		{"lone surrogate fallback", `{"query":"\ud83d"}`, "", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := parseSimpleCypherQueryJSON([]byte(tc.in))
			if ok != tc.ok || got != tc.want {
				t.Fatalf("parseSimpleCypherQueryJSON(%q) = (%q, %v), want (%q, %v)", tc.in, got, ok, tc.want, tc.ok)
			}
		})
	}
}

func TestCypherRequestParsingFallbackAndErrors(t *testing.T) {
	srv := New(newServerTestDB(t), "")

	rec := postCypher(t, srv, "/api/cypher", `{"query":"MATCH (p:Person {name: \"Alice\"}) RETURN p.name","ignored":1}`, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("extra field status = %d body=%s", rec.Code, rec.Body.String())
	}
	rec = postCypher(t, srv, "/api/cypher", `{"query":123}`, nil)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("non-string query status = %d, want 400", rec.Code)
	}
	rec = postCypher(t, srv, "/api/cypher", `{"query":"   "}`, nil)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("empty query status = %d, want 400", rec.Code)
	}
	rec = postCypher(t, srv, "/api/cypher", `{bad`, nil)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid JSON status = %d, want 400", rec.Code)
	}
}

func TestCypherRequestAllocationBudget(t *testing.T) {
	if raceEnabled {
		t.Skip("allocation threshold not meaningful under -race")
	}
	db := newServerTestDB(t)
	if err := db.CreateUniqueConstraint("Person", "name"); err != nil {
		t.Fatal(err)
	}
	srv := New(db, "")
	body := []byte(`{"query":"MATCH (p:Person {name: \"Alice\"}) RETURN p.name"}`)
	req := httptest.NewRequest(http.MethodPost, "/api/cypher", nil)
	req.Header.Set("Content-Type", "application/json")
	bodyReader := &resettableBody{r: bytes.NewReader(body)}
	req.Body = bodyReader
	w := &discardResponseWriter{header: make(http.Header)}
	for i := 0; i < 10; i++ {
		bodyReader.r.Reset(body)
		clear(w.header)
		srv.ServeHTTP(w, req)
	}
	allocs := testing.AllocsPerRun(200, func() {
		bodyReader.r.Reset(body)
		clear(w.header)
		srv.ServeHTTP(w, req)
	})
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	const iterations = 1000
	for i := 0; i < iterations; i++ {
		bodyReader.r.Reset(body)
		clear(w.header)
		srv.ServeHTTP(w, req)
	}
	runtime.ReadMemStats(&after)
	bytesPer := (after.TotalAlloc - before.TotalAlloc) / iterations
	t.Logf("point Cypher HTTP request allocations = %.1f objects / %d bytes per request", allocs, bytesPer)
	if allocs > 9 || bytesPer > 700 {
		t.Fatalf("point Cypher HTTP request allocates %.1f objects / %d bytes per request, want <= 9 objects / 700 bytes", allocs, bytesPer)
	}
}
