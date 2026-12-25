package server

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	graphdb "github.com/mstrYoda/goraphdb"
)

func TestHTTPMetrics(t *testing.T) {
	s := authServer(t)
	do(s, "POST", "/api/cypher", "r", `{"query":"MATCH (n) RETURN n"}`)
	do(s, "POST", "/api/cypher", "r", `{"query":"CREATE (n:X) RETURN n"}`) // 403
	do(s, "POST", "/api/cypher", "", `{}`)                                 // 401
	do(s, "GET", "/api/nodes/1", "r", "")
	do(s, "GET", "/api/none", "r", "")
	out := do(s, "GET", "/metrics", "r", "").Body.String()
	for _, want := range []string{
		`graphdb_http_requests_total{route="POST /api/cypher",code="2xx"} 1`,
		`graphdb_http_requests_total{route="POST /api/cypher",code="4xx"} 2`,
		`graphdb_http_requests_total{route="GET /api/nodes/{id}",code="2xx"} 1`,
		`graphdb_http_request_duration_seconds_count{route="POST /api/cypher"} 3`,
		"graphdb_auth_refused_total 1",
		"graphdb_running_queries 0",
		"graphdb_http_in_flight 1",
		"go_goroutines ",
		"process_cpu_seconds_total ",
		"graphdb_build_info{",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %s", want)
		}
	}
	seen := map[string]bool{}
	for _, l := range strings.Split(out, "\n") {
		if strings.HasPrefix(l, "# TYPE ") {
			if seen[l] {
				t.Errorf("twice: %s", l)
			}
			seen[l] = true
		}
	}
	m := decodeJSONBody(t, do(s, "GET", "/api/metrics", "r", "").Body.Bytes())
	if m["process"] == nil || m["latency"] == nil || m["storage"] == nil {
		t.Errorf("%v", m)
	}
}

func TestRunningQueriesCanBeStopped(t *testing.T) {
	db := newServerTestDB(t)
	var batch []graphdb.Props
	for i := 0; i < 5000; i++ {
		batch = append(batch, graphdb.Props{"v": i})
	}
	if _, err := db.AddNodeBatch(batch); err != nil {
		t.Fatal(err)
	}
	s := New(db, "")
	s.SetAuth(testTokens)
	res := make(chan *httptest.ResponseRecorder, 1)
	// 5000 × 5000 pairs that never match: runs for many seconds.
	go func() {
		res <- do(s, "POST", "/api/cypher", "r", `{"query":"MATCH (a), (b) WHERE a.v < b.w RETURN a.v"}`)
	}()
	var id float64
	for end := time.Now().Add(10 * time.Second); id == 0; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("never listed: %v", len(res))
		}
		b := decodeJSONBody(t, do(s, "GET", "/api/queries/running", "a", "").Body.Bytes())
		if q := b["queries"].([]any); len(q) == 1 {
			e := q[0].(map[string]any)
			if e["user"] != "reader" || !strings.HasPrefix(e["query"].(string), "MATCH (a)") {
				t.Fatalf("%v", e)
			}
			id = e["id"].(float64)
		}
	}
	if c := do(s, "DELETE", fmt.Sprintf("/api/queries/running/%d", int(id)), "a", "").Code; c != 200 {
		t.Fatal(c)
	}
	select {
	case rec := <-res:
		if rec.Code != 400 || !strings.Contains(rec.Body.String(), "stopped by an administrator") {
			t.Fatalf("%d %s", rec.Code, rec.Body)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the query kept running")
	}
	if n := s.running.len(); n != 0 {
		t.Fatalf("%d queries left in the list", n)
	}
	if c := do(s, "DELETE", "/api/queries/running/999", "a", "").Code; c != 404 {
		t.Fatal(c)
	}
}

func TestSettings(t *testing.T) {
	s := New(newServerTestDB(t), "")
	s.SetLogLevel(new(slog.LevelVar))
	if rec := do(s, "PUT", "/api/settings", "", `{"slow_query_ms": 0.000001, "log_level": "warn"}`); rec.Code != 200 {
		t.Fatal(rec.Body)
	}
	if s.logLevel.Level() != slog.LevelWarn {
		t.Error("log level not changed")
	}
	if b := do(s, "GET", "/api/settings", "", "").Body.String(); !strings.Contains(b, `"slow_query_ms":0.000001`) && !strings.Contains(b, `"slow_query_ms":1e-06`) && !strings.Contains(b, `"slow_query_ms":1e-6`) {
		t.Errorf("a small threshold must not look like off: %s", b)
	}
	for _, bad := range []string{`{"slow_query_ms": -1}`, `{"log_level": "loud"}`, `{"x": 1}`, `{`, `{"slow_query_ms": 1e9, "log_level": "debug"}`} {
		if c := do(s, "PUT", "/api/settings", "", bad).Code; c != 400 {
			t.Errorf("%s: %d", bad, c)
		}
	}
	if s.logLevel.Level() != slog.LevelWarn {
		t.Error("a refused change must change nothing")
	}
	do(s, "PUT", "/api/settings", "", `{"slow_query_ms": 0.001}`)
	do(s, "POST", "/api/cypher", "", `{"query":"MATCH (n) RETURN n"}`, "Traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")
	if b := do(s, "GET", "/api/slow-queries", "", "").Body.String(); !strings.Contains(b, "0af7651916cd43dd8448eb211c80319c") {
		t.Errorf("slow query without its trace id: %s", b)
	}
}

func TestQueryStatsEndpoint(t *testing.T) {
	s := New(newServerTestDB(t), "")
	for i := 0; i < 3; i++ {
		do(s, "POST", "/api/cypher", "", fmt.Sprintf(`{"query":"MATCH (n) WHERE n.x = %d RETURN n"}`, i))
	}
	var out struct {
		Queries []graphdb.QueryStat
		Total   int
	}
	json.Unmarshal(do(s, "GET", "/api/queries/stats", "", "").Body.Bytes(), &out)
	if out.Total != 1 || out.Queries[0].Calls != 3 || out.Queries[0].Query != "MATCH (n) WHERE n.x = ? RETURN n" {
		t.Fatalf("%+v", out)
	}
	do(s, "DELETE", "/api/queries/stats", "", "")
	if b := do(s, "GET", "/api/queries/stats", "", "").Body.String(); !strings.Contains(b, `"total":0`) {
		t.Fatal(b)
	}
}

func TestHistory(t *testing.T) {
	s := New(newServerTestDB(t), "")
	if c := do(s, "GET", "/api/metrics/history", "", "").Code; c != 404 {
		t.Fatalf("without a history: %d", c)
	}
	stop := s.StartHistory()
	stop()
	stop()
	base := s.history.rings[0].prev
	for i := 1; i <= 800; i++ { // more than an hour: the ring wraps
		for k := 0; k < 10; k++ {
			if i == 800 {
				s.db.Cypher(context.Background(), "MATCH (n) RETURN n")
			}
		}
		o := s.observe()
		o.at = base.at.Add(time.Duration(i) * 5 * time.Second)
		s.record(o)
	}
	type hist struct {
		T          []int64
		IntervalMs int64 `json:"interval_ms"`
		Series     map[string][]float64
	}
	get := func(q string) (h hist) {
		rec := do(s, "GET", "/api/metrics/history"+q, "", "")
		if err := json.Unmarshal(rec.Body.Bytes(), &h); err != nil {
			t.Fatal(err, rec.Body)
		}
		return h
	}
	h := get("")
	if len(h.T) != 720 || h.IntervalMs != 5000 || len(h.Series) != len(historySeries) {
		t.Fatalf("%d points, %d series", len(h.T), len(h.Series))
	}
	for i := 1; i < len(h.T); i++ {
		if h.T[i]-h.T[i-1] != 5000 {
			t.Fatalf("points out of order at %d", i)
		}
	}
	if r := h.Series["reads"]; r[719] != 2 || r[718] != 0 {
		t.Errorf("reads per second: %v, want 2 (10 in 5 s)", r[716:])
	}
	if h.Series["read_p99"][719] <= 0 || h.Series["nodes"][719] != 2 {
		t.Errorf("p99 %v nodes %v", h.Series["read_p99"][719], h.Series["nodes"][719])
	}
	if n := get(fmt.Sprintf("?since=%d", h.T[717])); len(n.T) != 2 || len(n.Series["reads"]) != 2 {
		t.Errorf("since: %d points", len(n.T))
	}
	if d := get("?range=day"); d.IntervalMs != 60000 || len(d.T) < 60 || len(d.T) > 67 {
		t.Errorf("day: %d points", len(d.T))
	}
}

func TestPanickingHandlerIsCounted(t *testing.T) {
	s := New(newServerTestDB(t), "")
	s.handle(RoleRead, "GET /api/boom", func(http.ResponseWriter, *http.Request) { panic("boom") })
	func() {
		defer func() { recover() }()
		do(s, "GET", "/api/boom", "", "")
	}()
	if s.inFlight.Load() != 0 || s.routeTable["GET /api/boom"].codes[5].Load() != 1 {
		t.Fatal("a panicking request must count as a 5xx")
	}
}

// Dashboards and alerts must only use series that the server exports.
func TestMonitoringFilesUseExistingMetrics(t *testing.T) {
	s := New(newServerTestDB(t), "")
	stop, err := s.StartBackups(BackupSchedule{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	do(s, "GET", "/api/stats", "", "")
	have := map[string]bool{"process_resident_memory_bytes": true} // Linux only
	for name := range raftHelp {                                   // cluster only
		have["graphdb_raft_"+name] = true
	}
	for _, l := range strings.Split(do(s, "GET", "/metrics", "", "").Body.String(), "\n") {
		if f := strings.Fields(l); len(f) == 4 && f[1] == "TYPE" {
			have[f[2]] = true
			if f[3] == "histogram" {
				have[f[2]+"_bucket"], have[f[2]+"_sum"], have[f[2]+"_count"] = true, true, true
			}
		}
	}
	series := regexp.MustCompile(`\b(graphdb|process|go)_[a-z0-9_]+`)
	for _, f := range []string{"../deployment/monitoring/alerts.yml", "../deployment/k8s/operator/config/monitoring/grafana-dashboard.json"} {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		found := series.FindAllString(string(b), -1)
		if len(found) < 8 {
			t.Errorf("%s: only %d series", f, len(found))
		}
		for _, name := range found {
			if !have[name] {
				t.Errorf("%s uses %s, which does not exist", f, name)
			}
		}
	}
}

func TestConsoleEndpoints(t *testing.T) {
	db := newServerTestDB(t)
	s := New(db, "")
	run := func(q string) map[string]any {
		b, _ := json.Marshal(map[string]string{"query": q})
		return decodeJSONBody(t, do(s, "POST", "/api/cypher?graph=true", "", string(b)).Body.Bytes())
	}
	g := run(`CREATE (a:Person {name: "Ann"})-[:KNOWS]->(b:Person {name: "Ben"}) RETURN a, b`)["graph"].(map[string]any)
	n := g["nodes"].([]any)[0].(map[string]any)
	if n["props"].(map[string]any)["name"] != "Ann" { // in any order
		n = g["nodes"].([]any)[1].(map[string]any)
	}
	if l, _ := n["labels"].([]any); len(l) != 1 || l[0] != "Person" {
		t.Errorf("graph nodes need labels: %v", n)
	}
	id := int(n["id"].(float64))

	if run("MATCH (n:Person) RETURN n")["plan"] != nil {
		t.Error("a plan without EXPLAIN")
	}
	for _, mode := range []string{"EXPLAIN", "PROFILE"} {
		p, _ := run(mode + " MATCH (n:Person) RETURN n.name")["plan"].(map[string]any)
		if p == nil || p["profile"] != (mode == "PROFILE") || p["root"].(map[string]any)["operator"] == "" {
			t.Errorf("%s: %v", mode, p)
		}
	}
	sc := decodeJSONBody(t, do(s, "GET", "/api/schema?fresh=1", "", "").Body.Bytes())
	if len(sc["labels"].([]any)) != 1 || len(sc["relationships"].([]any)) != 2 {
		t.Errorf("schema: %v", sc)
	}
	page := decodeJSONBody(t, do(s, "GET", "/api/nodes/cursor?label=Person&limit=1", "", "").Body.Bytes())
	if len(page["nodes"].([]any)) != 1 || page["has_more"] != true {
		t.Errorf("page: %v", page)
	}
	for i := 0; i < 5; i++ {
		run(fmt.Sprintf(`MATCH (n:Person {name: "Ann"}) CREATE (n)-[:HAS]->(m:Thing {i: %d})`, i))
	}
	hood := decodeJSONBody(t, do(s, "GET", fmt.Sprintf("/api/nodes/%d/neighborhood?limit=2", id), "", "").Body.Bytes())
	if hood["total_edges"].(float64) < 3 || len(hood["edges"].([]any)) != 2 {
		t.Errorf("neighborhood: %v", hood)
	}
	rec := do(s, "POST", "/api/compact", "", "")
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), "reclaimed_bytes") {
		t.Errorf("compact: %d %s", rec.Code, rec.Body)
	}
	if got := run("MATCH (n:Person) RETURN count(n) AS c")["rows"].([]any)[0].(map[string]any)["c"]; got != 4.0 {
		t.Errorf("after compaction: %v", got)
	}
}

func TestConsoleFilesHaveSecurityHeaders(t *testing.T) {
	dir := t.TempDir()
	os.WriteFile(dir+"/index.html", []byte("<html></html>"), 0o600)
	s := New(newServerTestDB(t), dir)
	s.SetAuth(testTokens)
	for _, p := range []string{"/", "/dashboard", "/index.html"} {
		h := do(s, "GET", p, "", "").Header()
		if !strings.Contains(h.Get("Content-Security-Policy"), "frame-ancestors 'none'") || h.Get("X-Frame-Options") != "DENY" {
			t.Errorf("%s: %v", p, h)
		}
	}
}
