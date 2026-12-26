package server

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	graphdb "github.com/mstrYoda/goraphdb"
)

// gateRouter runs queries when the test says so, and counts them.
type gateRouter struct {
	WriteForwarder
	open      chan struct{}
	now, most atomic.Int64
	started   chan string
	rows      int
}

func (g *gateRouter) Query(ctx context.Context, q string) (*graphdb.CypherResult, error) {
	n := g.now.Add(1)
	defer g.now.Add(-1)
	for m := g.most.Load(); n > m && !g.most.CompareAndSwap(m, n); m = g.most.Load() {
	}
	g.started <- q
	select {
	case <-g.open:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if strings.Contains(q, "panic") {
		panic("test")
	}
	res := &graphdb.CypherResult{Columns: []string{"x"}}
	for range g.rows {
		res.Rows = append(res.Rows, map[string]any{"x": strings.Repeat("x", 1000)})
	}
	return res, nil
}

func limitedServer(t *testing.T, n int, wait time.Duration) (*Server, *gateRouter) {
	t.Helper()
	s := New(newServerTestDB(t), "")
	if err := s.SetReadLimit(n, wait); err != nil {
		t.Fatal(err)
	}
	g := &gateRouter{open: make(chan struct{}), started: make(chan string, 1000)}
	s.SetRouter(g)
	return s, g
}

func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); !ok(); time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("timeout: " + what)
		}
	}
}

func cypherBody(q string) string { return fmt.Sprintf(`{"query":%q}`, q) }

func slotsFree(t *testing.T, s *Server) {
	t.Helper()
	waitFor(t, "all slots free", func() bool {
		return len(s.limit.slots)+len(s.limit.quick) == 0 && s.limit.waiting.Load() == 0 && s.running.len() == 0
	})
}

func TestReadLimitQueues(t *testing.T) {
	s, g := limitedServer(t, 3, time.Minute)
	var wg sync.WaitGroup
	for range 40 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if w := do(s, "POST", "/api/cypher", "", cypherBody("MATCH (n) RETURN n")); w.Code != 200 {
				t.Errorf("%d %s", w.Code, w.Body)
			}
		}()
	}
	waitFor(t, "37 waiting", func() bool { return s.limit.waiting.Load() == 37 && g.now.Load() == 3 })
	out := do(s, "GET", "/metrics", "", "").Body.String() // needs no slot
	for _, want := range []string{"graphdb_waiting_reads 37", "graphdb_max_reads 3", "graphdb_running_queries 40", "graphdb_reads_refused_total 0"} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %s", want)
		}
	}
	close(g.open)
	wg.Wait()
	if m := g.most.Load(); m != 3 {
		t.Errorf("%d queries ran at once, want 3", m)
	}
	slotsFree(t, s)
}

// Every way to run Cypher needs a slot, and a refused one has not run.
func TestReadLimitRefuses(t *testing.T) {
	s, g := limitedServer(t, 1, 20*time.Millisecond)
	prep := decodeJSONBody(t, do(s, "POST", "/api/cypher/prepare", "", cypherBody("MATCH (n) RETURN n")).Body.Bytes())
	first := make(chan int)
	go func() { first <- do(s, "POST", "/api/cypher", "", cypherBody("first")).Code }()
	<-g.started

	calls := [][2]string{
		{"/api/cypher", cypherBody("MATCH (n) RETURN n")},
		{"/api/cypher/binary", cypherBody("MATCH (n) RETURN n")},
		{"/api/cypher/stream", cypherBody("MATCH (n) RETURN n")},
		{"/api/cypher/batch", `{"queries":["MATCH (n) RETURN n"]}`},
		{"/api/cypher/execute", fmt.Sprintf(`{"stmt_id":%q}`, prep["stmt_id"])},
	}
	for _, c := range calls {
		w := do(s, "POST", c[0], "", c[1])
		if w.Code != 503 || w.Header().Get("Retry-After") == "" || !strings.Contains(w.Body.String(), "busy") {
			t.Errorf("%s: %d %s", c[0], w.Code, w.Body)
		}
	}
	r := httptest.NewRequest("POST", "/mcp", nil)
	if _, err := s.mcpRun(r.Context(), r, "MATCH (n) RETURN n", nil); err != errBusy {
		t.Errorf("mcp: %v", err)
	}
	if n := s.limit.refused.Load(); n != uint64(len(calls))+1 {
		t.Errorf("%d refused", n)
	}
	if len(g.started) != 0 {
		t.Error("a refused query ran")
	}
	close(g.open)
	if c := <-first; c != 200 {
		t.Errorf("first: %d", c)
	}
	slotsFree(t, s)
}

// Slots come back after errors, panics, cancelled and stopped queries.
func TestReadLimitGivesSlotsBack(t *testing.T) {
	s, g := limitedServer(t, 1, time.Minute)
	go do(s, "POST", "/api/cypher", "", cypherBody("first"))
	<-g.started

	// The client of a waiting query goes away.
	ctx, cancel := context.WithCancel(context.Background())
	gone := make(chan struct{})
	go func() {
		defer close(gone)
		r := httptest.NewRequest("POST", "/api/cypher", strings.NewReader(cypherBody("second"))).WithContext(ctx)
		s.ServeHTTP(httptest.NewRecorder(), r)
	}()
	waitFor(t, "one waiting", func() bool { return s.limit.waiting.Load() == 1 })
	cancel()
	<-gone

	// An administrator stops a waiting one; the list tells it apart.
	stopped := make(chan *httptest.ResponseRecorder)
	go func() { stopped <- do(s, "POST", "/api/cypher", "", cypherBody("third")) }()
	waitFor(t, "one waiting", func() bool { return s.limit.waiting.Load() == 1 })
	list := decodeJSONBody(t, do(s, "GET", "/api/queries/running", "", "").Body.Bytes())["queries"].([]any)
	if len(list) != 2 {
		t.Fatalf("%v", list)
	}
	one, two := list[0].(map[string]any), list[1].(map[string]any)
	if one["waiting"] != nil || two["waiting"] != true || two["query"] != "third" {
		t.Errorf("%v", list)
	}
	if w := do(s, "DELETE", fmt.Sprintf("/api/queries/running/%.0f", two["id"]), "", ""); w.Code != 200 {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
	if w := <-stopped; !strings.Contains(w.Body.String(), "stopped by an administrator") {
		t.Errorf("%d %s", w.Code, w.Body)
	}
	if len(g.started) != 0 {
		t.Error("a query ran without a slot")
	}

	close(g.open)
	slotsFree(t, s)
	func() {
		defer func() { _ = recover() }()
		do(s, "POST", "/api/cypher", "", cypherBody("panic"))
	}()
	slotsFree(t, s)
	s.SetRouter(nil)
	do(s, "POST", "/api/cypher", "", cypherBody("MATCH ("))
	do(s, "POST", "/api/cypher/stream", "", cypherBody("MATCH ("))
	do(s, "POST", "/api/cypher/stream", "", cypherBody("MATCH (n) RETURN n"))
	slotsFree(t, s)
}

// A client that does not read its answer holds no slot.
func TestSlowClientHoldsNoSlot(t *testing.T) {
	s, g := limitedServer(t, 1, 5*time.Second)
	close(g.open)
	g.rows = 20_000 // 20 MB, more than socket buffers hold
	ts := httptest.NewServer(s)
	defer ts.Close()
	slow, err := http.Post(ts.URL+"/api/cypher", "application/json", strings.NewReader(cypherBody("slow")))
	if err != nil {
		t.Fatal(err)
	}
	defer slow.Body.Close()
	if s.running.len() != 1 {
		t.Skip("the whole answer fit into the buffers")
	}
	resp, err := http.Post(ts.URL+"/api/cypher", "application/json", strings.NewReader(cypherBody("fast")))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("%d", resp.StatusCode)
	}
	if n, _ := io.Copy(io.Discard, slow.Body); n < 20_000_000 {
		t.Errorf("only %d bytes", n)
	}
}

// haltingWriter stops in the middle of an answer until the test goes on.
type haltingWriter struct {
	*httptest.ResponseRecorder
	writes       int
	halted, goOn chan struct{}
}

func (w *haltingWriter) Write(b []byte) (int, error) {
	if w.writes++; w.writes == 5 {
		close(w.halted)
		<-w.goOn
	}
	return w.ResponseRecorder.Write(b)
}

// A stream gives its slot back while it sends a row, and goes on without one if
// another query has taken it.
func TestStreamDoesNotWaitForASlot(t *testing.T) {
	s, g := limitedServer(t, 1, time.Minute)
	w := &haltingWriter{ResponseRecorder: httptest.NewRecorder(), halted: make(chan struct{}), goOn: make(chan struct{})}
	var batch []graphdb.Props
	for i := range 500 {
		batch = append(batch, graphdb.Props{"i": i})
	}
	if _, err := s.db.AddNodeBatch(batch); err != nil {
		t.Fatal(err)
	}
	streamed, other := make(chan struct{}), make(chan int, 1)
	go func() {
		defer close(streamed)
		s.ServeHTTP(w, httptest.NewRequest("POST", "/api/cypher/stream", strings.NewReader(cypherBody("MATCH (n) RETURN n.i"))))
	}()
	<-w.halted
	go func() { other <- do(s, "POST", "/api/cypher", "", cypherBody("other")).Code }()
	<-g.started // it got the only slot
	close(w.goOn)
	select {
	case <-streamed:
	case <-time.After(10 * time.Second):
		t.Error("the stream waits for the other query")
	}
	close(g.open)
	<-streamed
	if n := strings.Count(w.Body.String(), "\n"); n != 502 {
		t.Errorf("%d rows", n)
	}
	if c := <-other; c != 200 {
		t.Errorf("other: %d", c)
	}
	slotsFree(t, s)
}

// Writes go on while reads take every slot, and leave the slots alone.
func TestReadLimitDoesNotHoldWritesUp(t *testing.T) {
	s, g := limitedServer(t, 1, 20*time.Millisecond)
	go do(s, "POST", "/api/cypher", "", cypherBody("MATCH (n) RETURN n"))
	<-g.started
	codes := make(chan int, 10)
	for range 5 {
		go func() { codes <- do(s, "POST", "/api/cypher", "", cypherBody("CREATE (n:X)")).Code }()
		<-g.started // it runs although the read has the slot
	}
	batch := func(q string) int {
		return do(s, "POST", "/api/cypher/batch", "", fmt.Sprintf(`{"queries":["MATCH (n) RETURN n",%q]}`, q)).Code
	}
	if c := batch("MATCH (n) RETURN n"); c != 503 {
		t.Errorf("batch of reads: %d", c)
	}
	go func() { codes <- batch("CREATE (n:X)") }()
	<-g.started
	close(g.open)
	for range 6 {
		if c := <-codes; c != 200 {
			t.Errorf("write: %d", c)
		}
	}
	slotsFree(t, s)
}

// Statements known to be quick do not wait behind others, but are limited too.
func TestQuickReadsHaveTheirOwnSlots(t *testing.T) {
	s, g := limitedServer(t, 2, 20*time.Millisecond)
	quick := "MATCH (n:Person {name: 'Alice'}) RETURN n"
	run := func(q string) int { return do(s, "POST", "/api/cypher", "", cypherBody(q)).Code }
	first := make(chan int, 2)
	for range 2 {
		go func() { first <- run("long") }()
		<-g.started
	}
	if c := run(quick); c != 503 {
		t.Errorf("not known yet: %d", c)
	}
	for range 20 {
		if _, err := s.db.Cypher(context.Background(), "MATCH (n:Person {name: 'Bob'}) RETURN n"); err != nil {
			t.Fatal(err)
		}
	}
	codes := make(chan int, 2)
	for range 2 {
		go func() { codes <- run(quick) }() // same statement, other literal
		<-g.started
	}
	if c := run(quick); c != 503 {
		t.Errorf("a third quick one: %d", c)
	}
	if c := run("MATCH (n) RETURN n"); c != 503 {
		t.Errorf("an unknown one: %d", c)
	}
	close(g.open)
	for _, c := range []int{<-codes, <-codes, <-first, <-first} {
		if c != 200 {
			t.Errorf("%d", c)
		}
	}
	slotsFree(t, s)
}

func TestSetReadLimit(t *testing.T) {
	s := New(newServerTestDB(t), "")
	if s.SetReadLimit(-1, 0) == nil || s.SetReadLimit(1, -1) == nil {
		t.Error("negative values accepted")
	}
	if err := s.SetReadLimit(0, 0); err != nil {
		t.Fatal(err)
	}
	if w := do(s, "POST", "/api/cypher", "", cypherBody("MATCH (n) RETURN n")); w.Code != 200 {
		t.Errorf("no limit: %d %s", w.Code, w.Body)
	}
}
