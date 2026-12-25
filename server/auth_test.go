package server

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	graphdb "github.com/mstrYoda/goraphdb"
)

type fakeAuth map[string]Principal

func (f fakeAuth) Authenticate(t string) (Principal, bool) { p, ok := f[t]; return p, ok }

var testTokens = fakeAuth{
	"r": {Name: "reader", Role: RoleRead},
	"w": {Name: "writer", Role: RoleWrite},
	"a": {Name: "boss", Role: RoleAdmin},
}

func authServer(t *testing.T) *Server {
	s := New(newServerTestDB(t), t.TempDir())
	s.SetAuth(testTokens)
	s.SetPeer("node-secret", nil)
	return s
}

func do(s *Server, method, path, token, body string, headers ...string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, req)
	return rec
}

// The expected roles are written out here on purpose: a changed or new route
// must be a decision, not an accident.
var wantRoles = map[string]Role{
	"/":                                RolePublic,
	"GET /api/health":                  RolePublic,
	"GET /api/whoami":                  RoleRead,
	"GET /api/stats":                   RoleRead,
	"GET /api/backup":                  RoleAdmin,
	"GET /api/backups":                 RoleAdmin,
	"POST /api/backups":                RoleAdmin,
	"GET /api/indexes":                 RoleRead,
	"POST /api/indexes":                RoleWrite,
	"DELETE /api/indexes/{name}":       RoleWrite,
	"POST /api/indexes/{name}/reindex": RoleWrite,
	"POST /api/cypher":                 RoleRead,
	"POST /api/cypher/binary":          RoleRead,
	"POST /api/cypher/batch":           RoleRead,
	"POST /api/cypher/stream":          RoleRead,
	"POST /api/cypher/prepare":         RoleRead,
	"POST /api/cypher/execute":         RoleRead,
	"GET /api/cache/stats":             RoleRead,
	"POST /mcp":                        RoleRead,
	"GET /mcp":                         RoleRead,
	"DELETE /mcp":                      RoleRead,
	"GET /api/nodes":                   RoleRead,
	"GET /api/nodes/cursor":            RoleRead,
	"GET /api/nodes/{id}":              RoleRead,
	"GET /api/nodes/{id}/neighborhood": RoleRead,
	"POST /api/nodes":                  RoleWrite,
	"PUT /api/nodes/{id}":              RoleWrite,
	"DELETE /api/nodes/{id}":           RoleWrite,
	"POST /api/edges":                  RoleWrite,
	"GET /api/edges/cursor":            RoleRead,
	"DELETE /api/edges/{id}":           RoleWrite,
	"GET /api/constraints":             RoleRead,
	"POST /api/constraints":            RoleWrite,
	"DELETE /api/constraints":          RoleWrite,
	"POST /api/write":                  roleNode,
	"GET /api/cluster":                 RoleRead,
	"GET /api/cluster/nodes":           RoleRead,
	"GET /api/cluster/checksum":        RoleRead,
	"GET /api/cluster/members":         RoleRead,
	"POST /api/cluster/join":           RoleAdmin,
	"DELETE /api/cluster/members/{id}": RoleAdmin,
	"POST /api/cluster/snapshot":       RoleAdmin,
	"GET /metrics":                     RoleRead,
	"GET /api/metrics":                 RoleRead,
	"GET /api/metrics/history":         RoleRead,
	"GET /api/queries/stats":           RoleAdmin,
	"DELETE /api/queries/stats":        RoleAdmin,
	"GET /api/queries/running":         RoleAdmin,
	"DELETE /api/queries/running/{id}": RoleAdmin,
	"GET /api/schema":                  RoleRead,
	"POST /api/compact":                RoleAdmin,
	"GET /api/settings":                RoleRead,
	"PUT /api/settings":                RoleAdmin,
	"GET /api/slow-queries":            RoleAdmin,
}

func TestAuth_EveryRouteAndRole(t *testing.T) {
	s := authServer(t)
	for p, rt := range s.routeTable {
		r := rt.role
		if want, ok := wantRoles[p]; !ok || want != r {
			t.Errorf("route %q has role %s; decide its role and list it in wantRoles", p, r)
		}
	}
	callers := []struct {
		token string
		role  Role
		known bool
	}{{"", 0, false}, {"wrong", 0, false}, {"r", RoleRead, true}, {"w", RoleWrite, true}, {"a", RoleAdmin, true}, {"node-secret", roleNode, true}}
	for pattern, need := range wantRoles {
		if _, ok := s.routeTable[pattern]; !ok {
			t.Errorf("route %q is gone", pattern)
			continue
		}
		method, path := "GET", pattern
		if m, p, ok := strings.Cut(pattern, " "); ok {
			method, path = m, p
		}
		path = strings.NewReplacer("{id}", "999999", "{name}", "nope").Replace(path)
		for _, c := range callers {
			code := do(s, method, path, c.token, "{}").Code
			refused := code == 401 || code == 403
			switch {
			case need == RolePublic || (c.known && c.role >= need):
				if refused {
					t.Errorf("%s with token %q: got %d, want it allowed", pattern, c.token, code)
				}
			case !c.known && code != 401:
				t.Errorf("%s with token %q: got %d, want 401", pattern, c.token, code)
			case c.known && code != 403:
				t.Errorf("%s with token %q: got %d, want 403", pattern, c.token, code)
			}
		}
	}
	// Variants of a path must not slip past the check.
	for _, p := range []string{"/api/cypher/", "//api/cypher", "/api/./stats", "/api/nothing"} {
		if rec := do(s, "POST", p, "", `{"query":"MATCH (n) RETURN n"}`); strings.Contains(rec.Body.String(), "Alice") {
			t.Errorf("%s answered without a token: %s", p, rec.Body)
		}
	}
	for _, h := range []string{"Basic cjpy", "Bearer", "Bearer ", "r"} {
		if rec := do(s, "GET", "/api/stats", "", "", "Authorization", h); rec.Code != 401 {
			t.Errorf("Authorization %q: got %d", h, rec.Code)
		}
	}
}

func TestAuth_UnlistedRouteIsRefused(t *testing.T) {
	s := authServer(t)
	s.mux.HandleFunc("GET /api/forgotten", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(200) })
	if c := do(s, "GET", "/api/forgotten", "a", "").Code; c != 403 {
		t.Fatalf("a route without a role answered an admin with %d", c)
	}
}

func TestAuth_ReadTokenCannotWriteThroughCypher(t *testing.T) {
	s := authServer(t)
	writes := []string{
		"CREATE (n:X {a:1})",
		"CREATE (n:X {a:1}) RETURN n",
		"MERGE (n:X {a:1}) RETURN n",
		"MATCH (n:Person) SET n.a = 1",
		"MATCH (n:Person) REMOVE n.name",
		"MATCH (n:Person) DETACH DELETE n",
		"PROFILE CREATE (n:X {a:1}) RETURN n",
	}
	before := fmt.Sprint(s.db.NodeCount(), do(s, "POST", "/api/cypher", "r", `{"query":"MATCH (n:Person) RETURN n.name, n.a ORDER BY n.name"}`).Body.String()[:60])
	for _, q := range writes {
		for _, c := range []struct{ path, body string }{
			{"/api/cypher", fmt.Sprintf(`{"query":%q}`, q)},
			{"/api/cypher/binary", fmt.Sprintf(`{"query":%q}`, q)},
			{"/api/cypher/batch", fmt.Sprintf(`{"queries":["MATCH (n) RETURN n",%q]}`, q)},
		} {
			if rec := do(s, "POST", c.path, "r", c.body); rec.Code != 403 {
				t.Errorf("%s %q: got %d %s, want 403", c.path, q, rec.Code, rec.Body)
			}
		}
		if rec := do(s, "POST", "/api/cypher/stream", "r", fmt.Sprintf(`{"query":%q}`, q)); rec.Code == 200 {
			t.Errorf("stream %q: got 200", q)
		}
		// Prepared by a writer, executed by a reader.
		id, _ := decodeJSONBody(t, do(s, "POST", "/api/cypher/prepare", "w", fmt.Sprintf(`{"query":%q}`, q)).Body.Bytes())["stmt_id"].(string)
		if id == "" {
			t.Fatalf("prepare %q failed", q)
		}
		if rec := do(s, "POST", "/api/cypher/execute", "r", fmt.Sprintf(`{"stmt_id":%q}`, id)); rec.Code != 403 {
			t.Errorf("execute %q: got %d, want 403", q, rec.Code)
		}
	}
	after := fmt.Sprint(s.db.NodeCount(), do(s, "POST", "/api/cypher", "r", `{"query":"MATCH (n:Person) RETURN n.name, n.a ORDER BY n.name"}`).Body.String()[:60])
	if before != after {
		t.Errorf("data changed: %s -> %s", before, after)
	}
	if rec := do(s, "POST", "/api/cypher", "r", `{"query":"EXPLAIN CREATE (n:X {a:1}) RETURN n"}`); rec.Code != 200 {
		t.Errorf("EXPLAIN runs nothing and should be allowed: %d %s", rec.Code, rec.Body)
	}
	if rec := do(s, "POST", "/api/cypher", "w", `{"query":"CREATE (n:X {a:1}) RETURN n.a"}`); rec.Code != 200 {
		t.Errorf("write token: %d %s", rec.Code, rec.Body)
	}
}

func TestOrigin(t *testing.T) {
	s := New(newServerTestDB(t), "")
	if err := s.SetAllowedOrigins([]string{"https://App.example/"}); err != nil {
		t.Fatal(err)
	}
	const q = `{"query":"CREATE (n:Evil) RETURN 1"}`
	for _, c := range []struct {
		name    string
		headers []string
		ok      bool
	}{
		{"no origin (not a browser)", nil, true},
		{"own origin", []string{"Origin", "http://example.com"}, true}, // httptest's Host
		{"own origin behind a proxy", []string{"Origin", "https://db.corp", "Sec-Fetch-Site", "same-origin"}, true},
		{"listed", []string{"Origin", "https://app.example"}, true},
		{"foreign", []string{"Origin", "https://evil.example", "Content-Type", "text/plain"}, false},
		{"foreign, same site", []string{"Origin", "https://evil.example", "Sec-Fetch-Site", "same-site"}, false},
		{"null", []string{"Origin", "null"}, false},
		{"other port", []string{"Origin", "http://example.com:81"}, false},
		{"listed with other scheme", []string{"Origin", "http://app.example"}, false},
	} {
		before := s.db.NodeCount()
		rec := do(s, "POST", "/api/cypher", "", q, c.headers...)
		if (rec.Code == 200) != c.ok || (s.db.NodeCount() > before) != c.ok {
			t.Errorf("%s: got %d, nodes %d -> %d", c.name, rec.Code, before, s.db.NodeCount())
		}
		if acao := rec.Header().Get("Access-Control-Allow-Origin"); acao == "*" || (!c.ok && acao != "") {
			t.Errorf("%s: Access-Control-Allow-Origin %q", c.name, acao)
		}
		if len(c.headers) > 0 {
			if rec := do(s, "OPTIONS", "/api/cypher", "", "", c.headers...); (rec.Code == 200) != c.ok {
				t.Errorf("%s: preflight got %d", c.name, rec.Code)
			}
		}
	}
	for _, bad := range []string{"app.example", "https://a.example/path", ""} {
		if s.SetAllowedOrigins([]string{bad}) == nil {
			t.Errorf("origin %q accepted", bad)
		}
	}
}

func TestLocalOnly(t *testing.T) {
	s := New(newServerTestDB(t), "")
	s.SetLocalOnly(true)
	for host, ok := range map[string]bool{"localhost:7474": true, "127.0.0.1:7474": true, "[::1]:7474": true, "LOCALHOST": true,
		"evil.example": false, "evil.example:7474": false, "localhost.evil.example": false} {
		req := httptest.NewRequest("GET", "/api/stats", nil)
		req.Host = host
		rec := httptest.NewRecorder()
		s.ServeHTTP(rec, req)
		if (rec.Code == 200) != ok {
			t.Errorf("Host %s: got %d", host, rec.Code)
		}
	}
}

func TestTokenFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tokens.json")
	write := func(s string) {
		if err := os.WriteFile(path, []byte(s), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	tok1, e1, _ := NewToken("one", RoleRead)
	tok2, e2, _ := NewToken("two", RoleAdmin)
	if tok1 == tok2 || strings.Contains(e1, tok1) {
		t.Fatal("tokens must be unique and not in the file entry")
	}
	for _, bad := range []string{"", "{}", `{"tokens":[{"name":"a","role":"root","sha256":""}]}`, `{"tokens":[{"name":"a","role":"read","sha256":"ab"}]}`,
		`{"tokens":[` + e1 + "," + e1 + `]}`, `{"tokens":[{"name":"a","role":"node","sha256":"` + strings.Repeat("a", 64) + `"}]}`, `{"tokens":[],"x":1}`} {
		write(bad)
		if _, err := OpenTokenFile(path); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
	write(`{"tokens":[` + e1 + `]}`)
	f, err := OpenTokenFile(path)
	if err != nil {
		t.Fatal(err)
	}
	valid := func(tok string) bool { _, ok := f.Authenticate(tok); return ok }
	if p, ok := f.Authenticate(tok1); !ok || p != (Principal{"one", RoleRead}) {
		t.Fatalf("got %v %v", p, ok)
	}
	if valid("") || valid(tok2) {
		t.Fatal("accepted an unknown token")
	}
	step := func() { f.nextCheck.Store(time.Now().Add(-time.Second).UnixNano()) }

	write(`{"tokens":[` + e2 + `]}`) // replace: one is revoked
	step()
	if valid(tok1) || !valid(tok2) {
		t.Fatal("change not picked up")
	}
	write(`{"tokens":[`) // broken file keeps the old tokens
	step()
	if !valid(tok2) {
		t.Fatal("a broken file must not lock everyone out")
	}
	write(`{"tokens":[]}`) // an empty list revokes all
	step()
	if valid(tok2) {
		t.Fatal("an empty list must revoke everything")
	}
}

func TestPreparedStatementsAreBounded(t *testing.T) {
	s := New(newServerTestDB(t), "")
	for i := 0; i < maxPreparedStatements+50; i++ {
		s.stmts[fmt.Sprint(i)] = nil
		if len(s.stmts) == maxPreparedStatements {
			break
		}
	}
	do(s, "POST", "/api/cypher/prepare", "", `{"query":"MATCH (n) RETURN n"}`)
	if len(s.stmts) != maxPreparedStatements {
		t.Fatalf("%d statements", len(s.stmts))
	}
}

func BenchmarkPointReadAuth(b *testing.B) {
	for _, auth := range []bool{false, true} {
		b.Run(fmt.Sprint("auth=", auth), func(b *testing.B) {
			db, err := graphdb.Open(filepath.Join(b.TempDir(), "db"), graphdb.DefaultOptions())
			if err != nil {
				b.Fatal(err)
			}
			defer db.Close()
			db.AddNodeWithLabels([]string{"Person"}, graphdb.Props{"name": "Alice"})
			s := New(db, "")
			path := filepath.Join(b.TempDir(), "t.json")
			tok, e, _ := NewToken("x", RoleRead)
			os.WriteFile(path, []byte(`{"tokens":[`+e+`]}`), 0o600)
			if auth {
				f, err := OpenTokenFile(path)
				if err != nil {
					b.Fatal(err)
				}
				s.SetAuth(f)
			}
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if c := do(s, "POST", "/api/cypher", tok, `{"query":"MATCH (n:Person {name: 'Alice'}) RETURN n.name"}`).Code; c != 200 {
					b.Fatal(c)
				}
			}
		})
	}
}
