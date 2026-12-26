package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	graphdb "github.com/mstrYoda/goraphdb"
)

// ---------------------------------------------------------------------------
// HTTP metrics (design 0003)
// ---------------------------------------------------------------------------

// route is a registered route with its role and metrics.
type route struct {
	pattern string
	role    Role
	audit   bool // changes schema, membership or settings: log who did it
	local   bool // describes one node: ?node=ID asks another one

	once    sync.Once
	latency *graphdb.Histogram
	codes   *[6]graphdb.Counter // by status class; [0] = everything else
}

func (rt *route) observe(d time.Duration, code int) {
	rt.once.Do(func() { rt.latency, rt.codes = new(graphdb.Histogram), new([6]graphdb.Counter) })
	class := code / 100
	if class < 1 || class > 5 {
		class = 0
	}
	rt.codes[class].Add(1)
	rt.latency.Observe(d)
}

// used reports whether the route has metrics. It must not race with observe.
func (rt *route) used() bool {
	rt.once.Do(func() { rt.latency, rt.codes = new(graphdb.Histogram), new([6]graphdb.Counter) })
	for i := range rt.codes {
		if rt.codes[i].Load() > 0 {
			return true
		}
	}
	return false
}

// statusWriter remembers the response status.
type statusWriter struct {
	http.ResponseWriter
	code int
}

var statusWriters = sync.Pool{New: func() any { return new(statusWriter) }}

func (w *statusWriter) WriteHeader(code int) {
	if w.code == 0 && code >= 200 {
		w.code = code
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(b []byte) (int, error) {
	if w.code == 0 {
		w.code = http.StatusOK
	}
	return w.ResponseWriter.Write(b)
}

func (w *statusWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// ServeHTTP implements http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	s.inFlight.Add(1)
	rt := s.routeOf(r)
	sw := statusWriters.Get().(*statusWriter)
	sw.ResponseWriter, sw.code = w, 0
	finished := false
	defer func() {
		s.inFlight.Add(-1)
		code := sw.code
		if code == 0 {
			code = http.StatusOK
		}
		if !finished {
			code = http.StatusInternalServerError // panicking; net/http logs it
		}
		d := time.Since(start)
		rt.observe(d, code)
		if slog.Default().Enabled(r.Context(), slog.LevelDebug) {
			slog.Debug("request", "method", r.Method, "path", r.URL.Path, "status", code, "duration_ms", float64(d.Microseconds())/1000, "remote", r.RemoteAddr)
		}
		sw.ResponseWriter = nil
		statusWriters.Put(sw)
	}()
	s.serve(sw, r, rt)
	finished = true
}

// routeOf returns the route that serves r.
func (s *Server) routeOf(r *http.Request) *route {
	if r.Method == http.MethodPost && r.URL.Path == "/api/cypher" {
		return s.cypherRoute
	}
	_, pattern := s.mux.Handler(r)
	if pattern == "" {
		return s.noRoute
	}
	if rt := s.routeTable[pattern]; rt != nil {
		return rt
	}
	return &route{pattern: pattern, role: roleNode} // registered without a role
}

// ---------------------------------------------------------------------------
// Running queries
// ---------------------------------------------------------------------------

var errStopped = errors.New("the query was stopped by an administrator")

// runningQuery is a listed query and also its context, which saves the
// allocations of a separate one on every request. It ends when the request
// ends or when an administrator stops the query.
type runningQuery struct {
	context.Context // the request's
	id              uint64
	query           string
	request         *http.Request
	start           time.Time
	owner           *runningQueries
	limit           *queryLimit
	slot            chan struct{} // it has one of these; only used by the request itself
	unlimited       bool          // needs none
	waiting         atomic.Bool   // for a slot
	out             answerWriter  // see answer

	stopped atomic.Bool
	mu      sync.Mutex
	derived context.Context // created when someone needs Done
	cancel  context.CancelFunc
}

// Err implements context.Context.
func (q *runningQuery) Err() error {
	if q.stopped.Load() {
		return context.Canceled
	}
	return q.Context.Err()
}

// Done implements context.Context.
func (q *runningQuery) Done() <-chan struct{} {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.derived == nil {
		q.derived, q.cancel = context.WithCancel(q.Context)
		if q.stopped.Load() {
			q.cancel()
		}
	}
	return q.derived.Done()
}

func (q *runningQuery) stop() {
	q.stopped.Store(true)
	q.release()
}

func (q *runningQuery) release() {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.cancel != nil {
		q.cancel()
	}
}

// explain replaces the error of a query that an administrator stopped.
func (q *runningQuery) explain(err error) error {
	if q.stopped.Load() {
		return errStopped
	}
	return err
}

// done removes the query from the list and gives its slot back.
func (q *runningQuery) done() {
	q.pause()
	q.owner.mu.Lock()
	delete(q.owner.m, q.id)
	q.owner.mu.Unlock()
	q.release()
}

type runningQueries struct {
	mu   sync.Mutex
	next uint64
	m    map[uint64]*runningQuery
}

// track registers a query so that it can be listed and stopped. Use it as the
// query's context, call begin before executing it, and done when it has
// finished.
func (s *Server) track(r *http.Request, query string) *runningQuery {
	rq := &s.running
	q := &runningQuery{Context: r.Context(), query: query, request: r, start: time.Now(), owner: rq, limit: &s.limit}
	rq.mu.Lock()
	rq.next++
	q.id = rq.next
	rq.m[q.id] = q
	rq.mu.Unlock()
	return q
}

func (rq *runningQueries) len() int {
	rq.mu.Lock()
	defer rq.mu.Unlock()
	return len(rq.m)
}

func (s *Server) handleRunning(w http.ResponseWriter, _ *http.Request) {
	type entry struct {
		ID        uint64    `json:"id"`
		Query     string    `json:"query"`
		User      string    `json:"user,omitempty"`
		Remote    string    `json:"remote"`
		Started   time.Time `json:"started"`
		ElapsedMs float64   `json:"elapsed_ms"`
		Waiting   bool      `json:"waiting,omitempty"` // for a slot, see query_limit.go
	}
	now := time.Now()
	out := []entry{}
	s.running.mu.Lock()
	for _, q := range s.running.m {
		p, _ := PrincipalFrom(q.Context)
		out = append(out, entry{q.id, clip(q.query, 2000), p.Name, q.request.RemoteAddr, q.start, float64(now.Sub(q.start).Microseconds()) / 1000, q.waiting.Load()})
	}
	s.running.mu.Unlock()
	slices.SortFunc(out, func(a, b entry) int { return a.Started.Compare(b.Started) })
	writeJSON(w, 200, map[string]any{"queries": out})
}

func clip(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return strings.ToValidUTF8(s[:n], "") + "…"
}

func (s *Server) handleStopQuery(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseUint(r.PathValue("id"), 10, 64)
	if err != nil {
		writeError(w, 400, "invalid query id")
		return
	}
	s.running.mu.Lock()
	q := s.running.m[id]
	s.running.mu.Unlock()
	if q == nil {
		writeError(w, 404, "no such query is running")
		return
	}
	q.stop()
	writeJSON(w, 200, map[string]any{"status": "stopping", "id": id})
}

// ---------------------------------------------------------------------------
// Query statistics and settings
// ---------------------------------------------------------------------------

func (s *Server) handleQueryStats(w http.ResponseWriter, r *http.Request) {
	stats, since := s.db.QueryStats()
	total := len(stats)
	if n := intQuery(r, "limit", 200); n > 0 && len(stats) > n {
		stats = stats[:n]
	}
	writeJSON(w, 200, map[string]any{"queries": stats, "total": total, "since": since})
}

func (s *Server) handleResetQueryStats(w http.ResponseWriter, _ *http.Request) {
	s.db.ResetQueryStats()
	writeJSON(w, 200, map[string]string{"status": "reset"})
}

// SetLogLevel lets administrators change the log level while the server runs.
func (s *Server) SetLogLevel(v *slog.LevelVar) { s.logLevel = v }

func (s *Server) handleSettings(w http.ResponseWriter, _ *http.Request) {
	out := map[string]any{"slow_query_ms": float64(s.db.SlowQueryThreshold()) / float64(time.Millisecond)}
	if s.logLevel != nil {
		out["log_level"] = strings.ToLower(s.logLevel.Level().String())
	}
	writeJSON(w, 200, out)
}

// handleChangeSettings changes settings of this node until it restarts.
func (s *Server) handleChangeSettings(w http.ResponseWriter, r *http.Request) {
	var req struct {
		SlowQueryMs *float64 `json:"slow_query_ms"`
		LogLevel    *string  `json:"log_level"`
	}
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeError(w, 400, "invalid settings: "+err.Error())
		return
	}
	var level slog.Level
	if req.LogLevel != nil {
		if s.logLevel == nil {
			writeError(w, 400, "the log level of this server cannot be changed")
			return
		}
		if err := level.UnmarshalText([]byte(*req.LogLevel)); err != nil {
			writeError(w, 400, "unknown log level (want debug, info, warn or error)")
			return
		}
	}
	if v := req.SlowQueryMs; v != nil && !(*v >= 0 && *v <= 3600_000) {
		writeError(w, 400, "slow_query_ms must be between 0 (off) and 3600000")
		return
	}
	if req.LogLevel != nil {
		s.logLevel.Set(level)
	}
	if req.SlowQueryMs != nil {
		s.db.SetSlowQueryThreshold(time.Duration(*req.SlowQueryMs * float64(time.Millisecond)))
	}
	s.handleSettings(w, r)
}

// ---------------------------------------------------------------------------
// Schema and maintenance
// ---------------------------------------------------------------------------

// schemaCache lets one request at a time inspect the graph.
type schemaCache struct {
	mu     sync.Mutex
	at     time.Time
	schema *graphdb.Schema
}

const schemaTTL = 5 * time.Second

// handleSchema returns labels, relationship types, properties, vectors,
// indexes and constraints. ?fresh=1 ignores the cached answer.
func (s *Server) handleSchema(w http.ResponseWriter, r *http.Request) {
	sc, err := s.cachedSchema(r.Context(), r.URL.Query().Get("fresh") != "")
	if err != nil {
		writeError(w, 500, err.Error())
		return
	}
	writeJSON(w, 200, sc)
}

func (s *Server) cachedSchema(ctx context.Context, fresh bool) (*graphdb.Schema, error) {
	asked := time.Now()
	c := &s.schema
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.schema == nil || (fresh && c.at.Before(asked)) || time.Since(c.at) > schemaTTL {
		at := time.Now()
		sc, err := s.db.Schema(ctx)
		if err != nil {
			return nil, err
		}
		c.schema, c.at = sc, at
	}
	return c.schema, nil
}

// handleCompact gives unused space in this node's files back. Writes wait
// meanwhile.
func (s *Server) handleCompact(w http.ResponseWriter, _ *http.Request) {
	if !s.compacting.CompareAndSwap(false, true) {
		writeError(w, 409, "a compaction is already running")
		return
	}
	defer s.compacting.Store(false)
	start := time.Now()
	saved, err := s.db.Compact()
	if err != nil {
		writeError(w, 500, err.Error())
		return
	}
	writeJSON(w, 200, map[string]any{"reclaimed_bytes": saved, "elapsed_ms": time.Since(start).Milliseconds()})
}

// ---------------------------------------------------------------------------
// Other nodes
// ---------------------------------------------------------------------------

// proxyToNode answers ?node=ID by asking that node. It returns false if this
// node is meant.
func (s *Server) proxyToNode(w http.ResponseWriter, r *http.Request) bool {
	if r.URL.RawQuery == "" {
		return false
	}
	id := r.URL.Query().Get("node")
	if id == "" || r.Header.Get(headerProxied) != "" || s.cluster == nil || id == s.cluster.NodeID() {
		return false
	}
	addr := s.cluster.PeerHTTPAddrs()[id]
	if addr == "" {
		writeError(w, 404, "no node "+strconv.Quote(id)+" with a known address")
		return true
	}
	s.proxyTo(w, r, addr, "node "+id)
	return true
}

func (s *Server) proxyTo(w http.ResponseWriter, r *http.Request, addr, what string) {
	if !strings.Contains(addr, "://") {
		addr = "http://" + addr
	}
	target, err := url.Parse(addr)
	if err != nil {
		writeError(w, 500, "bad address of "+what+": "+err.Error())
		return
	}
	p := httputil.NewSingleHostReverseProxy(target)
	p.Transport = s.peerTransport
	p.ErrorLog = slog.NewLogLogger(slog.Default().Handler(), slog.LevelWarn)
	p.ModifyResponse = func(resp *http.Response) error {
		// This node has set the headers for the browser already.
		for k := range resp.Header {
			if strings.HasPrefix(k, "Access-Control-") {
				resp.Header.Del(k)
			}
		}
		return nil
	}
	p.ErrorHandler = func(w http.ResponseWriter, _ *http.Request, err error) {
		writeError(w, 503, "proxy to "+what+" failed: "+err.Error())
	}
	r.Header.Set(headerProxied, "1")
	// Checked here already; the other node has another host name. The client's
	// token stays on the request, so that node checks the role again.
	r.Header.Del("Origin")
	r.Header.Del("Sec-Fetch-Site")
	p.ServeHTTP(w, r)
}

// ---------------------------------------------------------------------------
// Process
// ---------------------------------------------------------------------------

// processStats describes the Go process.
type processStats struct {
	CPUSeconds     float64 `json:"cpu_seconds"`
	CPUs           int     `json:"cpus"`
	HeapBytes      uint64  `json:"heap_bytes"`       // live and not yet collected objects
	GoBytes        uint64  `json:"go_bytes"`         // everything the Go runtime holds
	ResidentBytes  int64   `json:"resident_bytes"`   // 0 = unknown on this system
	Goroutines     uint64  `json:"goroutines"`       //
	GCCycles       uint64  `json:"gc_cycles"`        //
	GCPauseSeconds float64 `json:"gc_pause_seconds"` // total time the program stood still
	UptimeSeconds  float64 `json:"uptime_seconds"`
	Version        string  `json:"version"`
	GoVersion      string  `json:"go_version"`
}

var started = time.Now()

var buildVersion = sync.OnceValue(func() string {
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return "unknown"
	}
	for _, s := range bi.Settings {
		if s.Key == "vcs.revision" && len(s.Value) >= 7 {
			return s.Value[:7]
		}
	}
	if bi.Main.Version != "" && bi.Main.Version != "(devel)" {
		return bi.Main.Version
	}
	return "dev"
})

func readProcess() processStats {
	samples := []metrics.Sample{
		{Name: "/memory/classes/heap/objects:bytes"},
		{Name: "/memory/classes/total:bytes"},
		{Name: "/memory/classes/heap/released:bytes"},
		{Name: "/sched/goroutines:goroutines"},
		{Name: "/gc/cycles/total:gc-cycles"},
		{Name: "/sched/pauses/total/gc:seconds"},
	}
	metrics.Read(samples)
	u := func(i int) uint64 {
		if samples[i].Value.Kind() != metrics.KindUint64 {
			return 0
		}
		return samples[i].Value.Uint64()
	}
	p := processStats{
		CPUSeconds: cpuTime().Seconds(), CPUs: runtime.GOMAXPROCS(0), HeapBytes: u(0), GoBytes: u(1) - u(2), ResidentBytes: residentBytes(),
		Goroutines: u(3), GCCycles: u(4), UptimeSeconds: time.Since(started).Seconds(), Version: buildVersion(), GoVersion: runtime.Version(),
	}
	if samples[5].Value.Kind() == metrics.KindFloat64Histogram {
		h := samples[5].Value.Float64Histogram()
		for i, n := range h.Counts {
			if lo := h.Buckets[i]; n > 0 && lo > 0 {
				p.GCPauseSeconds += float64(n) * lo
			}
		}
	}
	return p
}

// raftObserver is implemented by the cluster manager in Raft mode.
type raftObserver interface {
	RaftGauges() map[string]float64
}

func (s *Server) raftGauges() map[string]float64 {
	if s.raftConsistency() == nil {
		return nil
	}
	if o, ok := s.cluster.(raftObserver); ok {
		return o.RaftGauges()
	}
	return nil
}

// ---------------------------------------------------------------------------
// Endpoints
// ---------------------------------------------------------------------------

func (s *Server) handleMetricsJSON(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, 200, s.metricsSnapshot())
}

func (s *Server) metricsSnapshot() map[string]any {
	snap := s.db.Metrics().Snapshot()
	snap["process"] = readProcess()
	snap["http_in_flight"] = s.inFlight.Load()
	snap["auth_refused_total"] = s.authRefused.Load()
	snap["running_queries"] = s.running.len()
	snap["waiting_reads"] = s.limit.waiting.Load()
	snap["max_reads"] = cap(s.limit.slots) // 0 = no limit
	snap["reads_refused_total"] = s.limit.refused.Load()
	if g := s.raftGauges(); g != nil {
		snap["raft"] = g
	}
	if s.cluster != nil {
		snap["node_id"] = s.cluster.NodeID()
	}
	if b := s.backups.summary(); b != nil {
		snap["backup"] = b
	}
	return snap
}

func (s *Server) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	s.db.Metrics().WritePrometheus(w)

	var used []*route
	for _, rt := range s.routeTable {
		if rt.used() {
			used = append(used, rt)
		}
	}
	if s.noRoute.used() {
		used = append(used, s.noRoute)
	}
	slices.SortFunc(used, func(a, b *route) int { return strings.Compare(a.pattern, b.pattern) })
	head(w, "graphdb_http_requests_total", "HTTP requests by route and status class", "counter")
	for _, rt := range used {
		for c := range rt.codes {
			if n := rt.codes[c].Load(); n > 0 {
				fmt.Fprintf(w, "graphdb_http_requests_total{route=%q,code=\"%dxx\"} %d\n", rt.pattern, c, n)
			}
		}
	}
	head(w, "graphdb_http_request_duration_seconds", "Duration of HTTP requests by route", "histogram")
	for _, rt := range used {
		rt.latency.Snapshot().WritePrometheus(w, "graphdb_http_request_duration_seconds", fmt.Sprintf("route=%q", rt.pattern))
	}
	s.backups.writeMetrics(w)
	gauge := func(name, help string, v float64) {
		head(w, name, help, "gauge")
		fmt.Fprintf(w, "%s %g\n", name, v)
	}
	counter := func(name, help string, v float64) {
		head(w, name, help, "counter")
		fmt.Fprintf(w, "%s %g\n", name, v)
	}
	gauge("graphdb_http_in_flight", "HTTP requests being served", float64(s.inFlight.Load()))
	gauge("graphdb_running_queries", "Cypher requests being executed, waiting to be, or being answered", float64(s.running.len()))
	gauge("graphdb_waiting_reads", "Cypher reads waiting for others to finish", float64(s.limit.waiting.Load()))
	gauge("graphdb_max_reads", "Cypher reads that may execute at once (0 = no limit)", float64(cap(s.limit.slots)))
	counter("graphdb_reads_refused_total", "Cypher reads refused because too many were running", float64(s.limit.refused.Load()))
	counter("graphdb_auth_refused_total", "Requests refused for a missing or unknown token or too low a role", float64(s.authRefused.Load()))

	p := readProcess()
	counter("process_cpu_seconds_total", "CPU time used", p.CPUSeconds)
	if p.ResidentBytes > 0 {
		gauge("process_resident_memory_bytes", "Resident memory, including cached parts of the database file", float64(p.ResidentBytes))
	}
	gauge("process_start_time_seconds", "Start time since the Unix epoch", float64(started.Unix()))
	gauge("go_goroutines", "Goroutines", float64(p.Goroutines))
	gauge("go_memstats_heap_alloc_bytes", "Heap in use", float64(p.HeapBytes))
	gauge("go_memory_total_bytes", "Memory held by the Go runtime", float64(p.GoBytes))
	counter("go_gc_cycles_total", "Garbage collections", float64(p.GCCycles))
	counter("go_gc_pause_seconds_total", "Approximate time the program stood still for garbage collection", p.GCPauseSeconds)
	head(w, "graphdb_build_info", "Version of the server", "gauge")
	fmt.Fprintf(w, "graphdb_build_info{version=%q,go=%q} 1\n", p.Version, p.GoVersion)

	g := s.raftGauges()
	names := make([]string, 0, len(g))
	for n := range g {
		names = append(names, n)
	}
	slices.Sort(names)
	for _, n := range names {
		gauge("graphdb_raft_"+n, raftHelp[n], g[n])
	}
}

var raftHelp = map[string]string{
	"is_leader":            "1 if this node is the leader",
	"has_leader":           "1 if this node knows a leader",
	"term":                 "Raft term",
	"commit_index":         "Last log index known to be committed",
	"applied_index":        "Last log index applied to the database",
	"apply_lag":            "Committed log entries not applied yet",
	"last_contact_seconds": "Time since the leader was heard from (0 on the leader)",
	"peers":                "Other members of the cluster",
	"role_changes":         "Times this node became leader or follower since it started",
}

func head(w io.Writer, name, help, typ string) {
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, typ)
}

// auditLog records who changed the schema, the membership or a setting.
func auditLog(r *http.Request, code int) {
	p, _ := PrincipalFrom(r.Context())
	slog.Info("audit", "user", p.Name, "method", r.Method, "path", r.URL.Path, "status", code, "remote", r.RemoteAddr)
}

// traceID returns the trace id of a W3C traceparent header.
func traceID(h string) string {
	if len(h) < 55 || h[2] != '-' || h[35] != '-' {
		return ""
	}
	id := h[3:35]
	for _, c := range id {
		if !strings.ContainsRune("0123456789abcdef", c) {
			return ""
		}
	}
	return id
}

// ---------------------------------------------------------------------------
// History
// ---------------------------------------------------------------------------

// historySeries are the values kept per point. Rates are per second,
// durations in milliseconds. -1 means that there was nothing to measure.
var historySeries = []string{
	"reads", "writes", "errors", "slow", "requests",
	"read_p50", "read_p95", "read_p99", "write_p50", "write_p95", "write_p99",
	"commits", "commit_p99", "sync_p99", "checkpoint_wait",
	"cpu", "heap", "go_memory", "resident", "goroutines", "gc_pause",
	"node_cache_hit", "plan_cache_hit", "running",
	"nodes", "edges", "disk", "raft_lag",
}

// ring holds the points of one resolution.
type ring struct {
	every  time.Duration
	points int
	prev   observation
	times  []int64
	values [][]float32
	next   int
}

// observation is what a point is computed from.
type observation struct {
	at                          time.Time
	h                           graphdb.Histograms
	errors, slow, requests      uint64
	nodeHit, nodeMiss           uint64
	planHit, planMiss           uint64
	proc                        processStats
	running, nodes, edges, disk float64
	lag                         float64
}

type history struct {
	mu    sync.Mutex
	rings []*ring
	stop  chan struct{}
	done  chan struct{}
}

// StartHistory records a point every 5 seconds for an hour and every minute
// for a day, in memory. It returns a function that stops it.
func (s *Server) StartHistory() (stop func()) {
	h := &s.history
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.stop != nil {
		return func() {}
	}
	first := s.observe()
	h.rings = []*ring{{every: 5 * time.Second, points: 720, prev: first}, {every: time.Minute, points: 1440, prev: first}}
	h.stop, h.done = make(chan struct{}), make(chan struct{})
	go func() {
		defer close(h.done)
		t := time.NewTicker(h.rings[0].every)
		defer t.Stop()
		for {
			select {
			case <-h.stop:
				return
			case <-t.C:
				s.record(s.observe())
			}
		}
	}()
	var once sync.Once
	return func() { once.Do(func() { close(h.stop); <-h.done }) }
}

func (s *Server) observe() observation {
	m := s.db.Metrics()
	o := observation{at: time.Now(), h: m.Histograms(), errors: m.QueryErrorTotal.Load() + m.ParseErrors.Load(), slow: m.SlowQueries.Load(), proc: readProcess(),
		running: float64(s.running.len()), nodes: float64(s.db.NodeCount()), edges: float64(s.db.EdgeCount())}
	for _, rt := range s.routeTable {
		if rt.used() {
			for c := range rt.codes {
				o.requests += rt.codes[c].Load()
			}
		}
	}
	o.nodeHit, o.nodeMiss = m.NodeCache()
	cs := s.db.QueryCacheStats()
	o.planHit, o.planMiss = cs.Hits, cs.Misses
	st := s.db.StorageStats()
	o.disk = float64(st.FileBytes + st.LogBytes)
	o.lag = s.raftGauges()["apply_lag"]
	return o
}

func (s *Server) record(o observation) {
	h := &s.history
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, r := range h.rings {
		// The ticker is not exact: allow half a tick less than the interval.
		if o.at.Sub(r.prev.at) < r.every-h.rings[0].every/2 {
			continue
		}
		v := point(r.prev, o)
		r.prev = o
		if len(r.times) < r.points {
			r.times, r.values = append(r.times, o.at.UnixMilli()), append(r.values, v)
			continue
		}
		r.times[r.next], r.values[r.next] = o.at.UnixMilli(), v
		r.next = (r.next + 1) % r.points
	}
}

// point computes the values between two observations, in the order of
// historySeries.
func point(a, b observation) []float32 {
	sec := b.at.Sub(a.at).Seconds()
	rate := func(x, y uint64) float32 { return float32(float64(y-x) / sec) }
	ratio := func(hitA, missA, hitB, missB uint64) float32 {
		hit, miss := hitB-hitA, missB-missA
		if hit+miss == 0 {
			return -1 // no lookups: no ratio
		}
		return float32(hit) / float32(hit+miss)
	}
	rd, wr := b.h.Reads.Sub(a.h.Reads), b.h.Writes.Sub(a.h.Writes)
	cm, sy, cw := b.h.Commit.Sub(a.h.Commit), b.h.LogSync.Sub(a.h.LogSync), b.h.CheckpointWait.Sub(a.h.CheckpointWait)
	per := func(h graphdb.HistogramSnapshot) float32 { return float32(float64(h.Count) / sec) }
	q := func(h graphdb.HistogramSnapshot, q float64) float32 {
		if h.Count == 0 {
			return -1
		}
		return float32(h.Quantile(q))
	}
	return []float32{
		per(rd), per(wr), rate(a.errors, b.errors), rate(a.slow, b.slow), rate(a.requests, b.requests),
		q(rd, .5), q(rd, .95), q(rd, .99), q(wr, .5), q(wr, .95), q(wr, .99),
		per(cm), q(cm, .99), q(sy, .99), float32(float64(cw.SumUs) / 1000 / sec),
		float32((b.proc.CPUSeconds - a.proc.CPUSeconds) / sec), float32(b.proc.HeapBytes), float32(b.proc.GoBytes), float32(b.proc.ResidentBytes),
		float32(b.proc.Goroutines), float32((b.proc.GCPauseSeconds - a.proc.GCPauseSeconds) * 1000 / sec),
		ratio(a.nodeHit, a.nodeMiss, b.nodeHit, b.nodeMiss), ratio(a.planHit, a.planMiss, b.planHit, b.planMiss), float32(b.running),
		float32(b.nodes), float32(b.edges), float32(b.disk), float32(b.lag),
	}
}

// handleHistory returns points newer than ?since= (Unix milliseconds) from
// the last hour, or from the last day with ?range=day.
func (s *Server) handleHistory(w http.ResponseWriter, r *http.Request) {
	since, _ := strconv.ParseInt(r.URL.Query().Get("since"), 10, 64)
	i := 0
	if r.URL.Query().Get("range") == "day" {
		i = 1
	}
	h := &s.history
	h.mu.Lock()
	if len(h.rings) == 0 {
		h.mu.Unlock()
		writeError(w, 404, "this server does not record a history")
		return
	}
	rg := h.rings[i]
	times := []int64{}
	rows := [][]float32{}
	for k := range rg.times {
		j := (rg.next + k) % len(rg.times)
		if rg.times[j] > since {
			times, rows = append(times, rg.times[j]), append(rows, rg.values[j]) // rows are never changed
		}
	}
	every := rg.every
	h.mu.Unlock()

	series := make(map[string][]float32, len(historySeries))
	for c, name := range historySeries {
		col := make([]float32, len(rows))
		for k, row := range rows {
			col[k] = row[c]
		}
		series[name] = col
	}
	writeJSON(w, 200, map[string]any{"interval_ms": every.Milliseconds(), "t": times, "series": series})
}
