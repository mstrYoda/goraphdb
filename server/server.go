// Package server provides an HTTP/JSON API for the graphdb management UI.
package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	graphdb "github.com/mstrYoda/goraphdb"
	"github.com/vmihailenco/msgpack/v5"
)

// ---------------------------------------------------------------------------
// Write Forwarding Interface
// ---------------------------------------------------------------------------

// WriteForwarder abstracts cluster-aware write operations.
// In cluster mode, *replication.Router implements this interface and
// transparently forwards writes to the leader when this node is a follower.
// In standalone mode, this field is nil and the server writes to the local DB.
type WriteForwarder interface {
	AddNode(props graphdb.Props) (graphdb.NodeID, error)
	AddEdge(from, to graphdb.NodeID, label string, props graphdb.Props) (graphdb.EdgeID, error)
	DeleteNode(id graphdb.NodeID) error
	DeleteEdge(id graphdb.EdgeID) error
	UpdateNode(id graphdb.NodeID, props graphdb.Props) error
	UpdateEdge(id graphdb.EdgeID, props graphdb.Props) error
	Query(ctx context.Context, query string) (*graphdb.CypherResult, error)
	CreateIndex(propName string) error
	DropIndex(propName string) error
	ReIndex(propName string) error
}

// ---------------------------------------------------------------------------
// Cluster Info Interface
// ---------------------------------------------------------------------------

// ClusterInfoProvider provides cluster state information for the status API.
// *replication.ClusterManager implements this interface.
type ClusterInfoProvider interface {
	NodeID() string
	IsLeader() bool
	LeaderID() string
	HTTPAddr() string
	GRPCAddr() string
	RaftAddr() string
	// PeerHTTPAddrs returns a map of nodeID → HTTP address for all known peers (including self).
	PeerHTTPAddrs() map[string]string
	// WALLastLSN returns the last WAL LSN on this node (meaningful for leaders).
	WALLastLSN() uint64
	// AppliedLSN returns the last applied LSN on this node (meaningful for followers).
	AppliedLSN() uint64
}

// ---------------------------------------------------------------------------
// Server
// ---------------------------------------------------------------------------

// Server wraps a graphdb.DB and exposes an HTTP/JSON API.
// It also serves the React SPA static files when uiDir is set.
//
// In cluster mode, a WriteForwarder (the Router) is set via SetRouter().
// Write operations are then transparently forwarded to the leader if this
// node is a follower. Read operations always execute locally.
type Server struct {
	db      *graphdb.DB
	router  WriteForwarder      // nil in standalone mode
	cluster ClusterInfoProvider // nil in standalone mode
	mux     *http.ServeMux
	uiDir   string // path to ui/dist (empty = API-only mode)

	memoryLocks [16]sync.Mutex // see mcpRemember

	// Prepared statement pool: stmtID → *graphdb.PreparedQuery
	stmts   map[string]*graphdb.PreparedQuery
	stmtsMu sync.RWMutex

	// readConsistency is the default read mode in Raft replication mode
	// ("" = leader). See consistency.go.
	readConsistency string

	// Authentication and origin checks, see auth.go.
	auth           Authenticator // nil = everyone may do everything
	nodeToken      string
	peerTransport  http.RoundTripper
	allowedOrigins []string
	localOnly      bool

	// Observability, see observe.go.
	routeTable  map[string]*route // by mux pattern
	cypherRoute *route
	noRoute     *route
	inFlight    atomic.Int64
	authRefused atomic.Uint64
	running     runningQueries
	limit       queryLimit
	schema      schemaCache
	compacting  atomic.Bool
	history     history
	logLevel    *slog.LevelVar
	backups     backupState
}

// New creates a ready-to-use Server.
func New(db *graphdb.DB, uiDir string) *Server {
	s := &Server{
		db:    db,
		uiDir: uiDir,
		stmts: make(map[string]*graphdb.PreparedQuery),

		routeTable:    make(map[string]*route),
		noRoute:       &route{pattern: "none", role: RoleRead},
		running:       runningQueries{m: make(map[uint64]*runningQuery)},
		peerTransport: http.DefaultTransport,
	}
	s.mux = http.NewServeMux()
	s.routes()
	return s
}

// SetRouter sets the cluster-aware write forwarder.
// When set, write operations on follower nodes are transparently forwarded
// to the leader. Call this after cluster initialization.
func (s *Server) SetRouter(r WriteForwarder) {
	s.router = r
}

// SetCluster sets the cluster info provider for the /api/cluster endpoint.
func (s *Server) SetCluster(c ClusterInfoProvider) {
	s.cluster = c
}

// serve checks and answers a request.
func (s *Server) serve(w http.ResponseWriter, r *http.Request, rt *route) {
	// Browsers send Origin on cross-origin requests; non-browser API clients
	// do not need the CORS response headers and benefit from the smaller
	// response/header allocation footprint.
	if s.localOnly && !localHost(r.Host) {
		writeError(w, http.StatusForbidden, "this server has no authentication and only answers on localhost")
		return
	}
	if origin := r.Header.Get("Origin"); origin != "" {
		if !s.originAllowed(r, origin) {
			writeError(w, http.StatusForbidden, "requests from this web origin are not allowed (see -cors-origins)")
			return
		}
		h := w.Header()
		h.Set("Access-Control-Allow-Origin", origin)
		h.Add("Vary", "Origin")
		h.Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
		h.Set("Access-Control-Allow-Headers", "Content-Type, Authorization, "+HeaderWriteDurability+", "+HeaderReadConsistency+", "+HeaderMinIndex+", "+HeaderIncludeGraph+", MCP-Protocol-Version, Mcp-Method, Mcp-Name")
		h.Set("Access-Control-Expose-Headers", HeaderIndex)
	}
	if r.Method == http.MethodOptions {
		return
	}
	r, ok := s.authorize(w, r, rt)
	if !ok {
		return
	}
	if rt.local && s.proxyToNode(w, r) {
		return
	}
	if rt.audit {
		sw, audited := w.(*statusWriter), r // both are replaced below
		defer func() { auditLog(audited, sw.code) }()
	}
	w, r, ok = s.withRequestOptions(w, r)
	if !ok {
		return
	}
	// Fast path for the hot Cypher endpoint: avoid ServeMux routing
	// allocations for the benchmark/API request shape.
	if r.Method == http.MethodPost {
		switch r.URL.Path {
		case "/api/cypher", "/api/cypher/binary":
			s.handleCypher(w, r)
			return
		}
	}
	s.mux.ServeHTTP(w, r)
}

// ---------------------------------------------------------------------------
// Routes
// ---------------------------------------------------------------------------

// handle registers a route together with the role it needs.
func (s *Server) handle(role Role, pattern string, h http.HandlerFunc) {
	s.route(role, pattern, h)
}

func (s *Server) route(role Role, pattern string, h http.HandlerFunc) *route {
	rt := &route{pattern: pattern, role: role}
	s.routeTable[pattern] = rt
	s.mux.HandleFunc(pattern, h)
	return rt
}

// handleLocal registers a route that describes one node: ?node=ID asks
// another member of the cluster.
func (s *Server) handleLocal(role Role, pattern string, h http.HandlerFunc) {
	s.route(role, pattern, h).local = true
}

// handleAudited registers a route whose use is logged with the caller's name.
func (s *Server) handleAudited(role Role, pattern string, h http.HandlerFunc) *route {
	rt := s.route(role, pattern, h)
	rt.audit = true
	return rt
}

func (s *Server) routes() {
	s.handle(RoleRead, "GET /api/whoami", s.handleWhoAmI)

	// Stats
	s.handle(RoleRead, "GET /api/stats", s.handleStats)

	// Indexes
	s.handle(RoleRead, "GET /api/schema", s.handleSchema)
	s.handle(RoleRead, "GET /api/indexes", s.handleListIndexes)
	s.handleAudited(RoleWrite, "POST /api/indexes", s.handleCreateIndex)
	s.handleAudited(RoleWrite, "DELETE /api/indexes/{name}", s.handleDropIndex)
	s.handleAudited(RoleWrite, "POST /api/indexes/{name}/reindex", s.handleReIndex)

	// Cypher
	s.cypherRoute = s.route(RoleRead, "POST /api/cypher", s.handleCypher)
	s.handle(RoleRead, "POST /api/cypher/binary", s.handleCypher)
	s.handle(RoleRead, "POST /api/cypher/batch", s.handleCypherBatch)
	s.handle(RoleRead, "POST /api/cypher/stream", s.handleCypherStream)
	s.handle(RoleRead, "POST /api/cypher/prepare", s.handleCypherPrepare)
	s.handle(RoleRead, "POST /api/cypher/execute", s.handleCypherExecute)
	s.handle(RoleRead, "GET /api/cache/stats", s.handleCacheStats)

	// Model Context Protocol: tools check the role themselves
	s.handle(RoleRead, "POST /mcp", s.handleMCP)
	s.handle(RoleRead, "GET /mcp", s.handleMCPOther)
	s.handle(RoleRead, "DELETE /mcp", s.handleMCPOther)

	// Nodes
	s.handle(RoleRead, "GET /api/nodes", s.handleListNodes)
	s.handle(RoleRead, "GET /api/nodes/cursor", s.handleListNodesCursor)
	s.handle(RoleRead, "GET /api/nodes/{id}", s.handleGetNode)
	s.handle(RoleRead, "GET /api/nodes/{id}/neighborhood", s.handleNodeNeighborhood)
	s.handle(RoleWrite, "POST /api/nodes", s.handleCreateNode)
	s.handle(RoleWrite, "PUT /api/nodes/{id}", s.handleUpdateNode)
	s.handle(RoleWrite, "DELETE /api/nodes/{id}", s.handleDeleteNode)

	// Edges
	s.handle(RoleWrite, "POST /api/edges", s.handleCreateEdge)
	s.handle(RoleRead, "GET /api/edges/cursor", s.handleListEdgesCursor)
	s.handle(RoleWrite, "DELETE /api/edges/{id}", s.handleDeleteEdge)

	// Unique Constraints
	s.handle(RoleRead, "GET /api/constraints", s.handleListConstraints)
	s.handleAudited(RoleWrite, "POST /api/constraints", s.handleCreateConstraint)
	s.handleAudited(RoleWrite, "DELETE /api/constraints", s.handleDropConstraint)

	// Cluster & Health
	s.handle(roleNode, "POST /api/write", s.handleForwardedWrite)
	s.handle(RoleRead, "GET /api/cluster", s.handleClusterStatus)
	s.handle(RoleRead, "GET /api/cluster/nodes", s.handleClusterNodes)
	s.handle(RoleRead, "GET /api/cluster/checksum", s.handleClusterChecksum)
	s.handle(RoleRead, "GET /api/cluster/members", s.handleClusterMembers)
	s.handleAudited(RoleAdmin, "POST /api/cluster/join", s.handleClusterJoin)
	s.handleAudited(RoleAdmin, "DELETE /api/cluster/members/{id}", s.handleClusterLeave)
	s.handleAudited(RoleAdmin, "POST /api/cluster/snapshot", s.handleClusterSnapshot)
	s.handle(RolePublic, "GET /api/health", s.handleHealth)

	// Metrics & Observability
	s.handleLocal(RoleRead, "GET /metrics", s.handleMetrics)
	s.handleLocal(RoleRead, "GET /api/metrics", s.handleMetricsJSON)
	s.handleLocal(RoleRead, "GET /api/metrics/history", s.handleHistory)
	// Query texts can contain data.
	s.handleLocal(RoleAdmin, "GET /api/slow-queries", s.handleSlowQueries)
	s.handleLocal(RoleAdmin, "GET /api/queries/stats", s.handleQueryStats)
	s.handleAudited(RoleAdmin, "DELETE /api/queries/stats", s.handleResetQueryStats).local = true
	s.handleLocal(RoleAdmin, "GET /api/queries/running", s.handleRunning)
	s.handleAudited(RoleAdmin, "DELETE /api/queries/running/{id}", s.handleStopQuery).local = true
	s.handleAudited(RoleAdmin, "POST /api/compact", s.handleCompact).local = true
	// A backup holds all data.
	s.handleAudited(RoleAdmin, "GET /api/backup", s.handleBackup).local = true
	s.handleLocal(RoleAdmin, "GET /api/backups", s.handleListBackups)
	s.handleAudited(RoleAdmin, "POST /api/backups", s.handleMakeBackup).local = true
	s.handleLocal(RoleRead, "GET /api/settings", s.handleSettings)
	s.handleAudited(RoleAdmin, "PUT /api/settings", s.handleChangeSettings).local = true

	// SPA fallback — must be last.
	if s.uiDir != "" {
		s.routeTable["/"] = &route{pattern: "/", role: RolePublic} // static files; the data behind them needs a token
		s.mux.Handle("/", s.spaHandler())
	}
}

// ---------------------------------------------------------------------------
// SPA static file handler
// ---------------------------------------------------------------------------

func (s *Server) spaHandler() http.Handler {
	fsys := http.Dir(s.uiDir)
	fileServer := http.FileServer(fsys)

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The console holds a token: load nothing from elsewhere, and do not
		// let other sites frame it.
		h := w.Header()
		h.Set("Content-Security-Policy", "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; font-src 'self' data:; object-src 'none'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'")
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("X-Frame-Options", "DENY")
		h.Set("Referrer-Policy", "no-referrer")

		// Try to open the requested path as a static file.
		p := r.URL.Path
		if p == "/" {
			http.ServeFile(w, r, filepath.Join(s.uiDir, "index.html"))
			return
		}
		f, err := fsys.Open(p)
		if err == nil {
			f.Close()
			fileServer.ServeHTTP(w, r)
			return
		}
		// Fallback: serve index.html so react-router can handle the route.
		http.ServeFile(w, r, filepath.Join(s.uiDir, "index.html"))
	})
}

// ---------------------------------------------------------------------------
// JSON helpers
// ---------------------------------------------------------------------------

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

// ---------------------------------------------------------------------------
// Stats
// ---------------------------------------------------------------------------

func (s *Server) handleStats(w http.ResponseWriter, r *http.Request) {
	stats, err := s.db.Stats()
	if err != nil {
		writeError(w, 500, err.Error())
		return
	}
	writeJSON(w, 200, stats)
}

// ---------------------------------------------------------------------------
// Indexes
// ---------------------------------------------------------------------------

func (s *Server) handleListIndexes(w http.ResponseWriter, _ *http.Request) {
	indexes := s.db.ListIndexes()
	writeJSON(w, 200, map[string]any{"indexes": indexes})
}

func (s *Server) handleCreateIndex(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Property string `json:"property"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, 400, "invalid JSON body")
		return
	}
	if req.Property == "" {
		writeError(w, 400, "property is required")
		return
	}
	var err error
	if s.router != nil {
		err = s.router.CreateIndex(req.Property)
	} else {
		err = s.db.CreateIndex(req.Property)
	}
	if err != nil {
		writeError(w, 500, err.Error())
		return
	}
	writeJSON(w, 201, map[string]string{"status": "created", "property": req.Property})
}

func (s *Server) handleDropIndex(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	var err error
	if s.router != nil {
		err = s.router.DropIndex(name)
	} else {
		err = s.db.DropIndex(name)
	}
	if err != nil {
		writeError(w, 500, err.Error())
		return
	}
	writeJSON(w, 200, map[string]string{"status": "dropped", "property": name})
}

func (s *Server) handleReIndex(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	var err error
	if s.router != nil {
		err = s.router.ReIndex(name)
	} else {
		err = s.db.ReIndex(name)
	}
	if err != nil {
		writeError(w, 500, err.Error())
		return
	}
	writeJSON(w, 200, map[string]string{"status": "reindexed", "property": name})
}

// ---------------------------------------------------------------------------
// Cypher
// ---------------------------------------------------------------------------

type cypherResponse struct {
	Columns    []string         `json:"columns" msgpack:"columns"`
	Rows       []map[string]any `json:"rows" msgpack:"rows"`
	Graph      *graphData       `json:"graph,omitempty" msgpack:"graph,omitempty"`
	RowCount   int              `json:"rowCount" msgpack:"rowCount"`
	ExecTimeMs float64          `json:"execTimeMs" msgpack:"execTimeMs"`
	Plan       *planJSON        `json:"plan,omitempty" msgpack:"plan,omitempty"` // EXPLAIN and PROFILE
}

// planJSON is a query plan in a response.
type planJSON struct {
	Profile bool      `json:"profile" msgpack:"profile"`
	Root    *planNode `json:"root" msgpack:"root"`
}

type planNode struct {
	Operator  string      `json:"operator" msgpack:"operator"`
	Details   string      `json:"details,omitempty" msgpack:"details,omitempty"`
	EstRows   int         `json:"est_rows" msgpack:"est_rows"`
	Rows      int         `json:"rows" msgpack:"rows"`
	ElapsedMs float64     `json:"elapsed_ms" msgpack:"elapsed_ms"`
	Children  []*planNode `json:"children,omitempty" msgpack:"children,omitempty"`
}

func planOf(p *graphdb.QueryPlan) *planJSON {
	if p == nil || p.Root == nil {
		return nil
	}
	var conv func(n *graphdb.PlanNode) *planNode
	conv = func(n *graphdb.PlanNode) *planNode {
		out := &planNode{Operator: string(n.Operator), Details: n.Details, EstRows: n.EstRows, Rows: n.ActualRows, ElapsedMs: float64(n.ElapsedTime.Microseconds()) / 1000}
		for _, c := range n.Children {
			out.Children = append(out.Children, conv(c))
		}
		return out
	}
	return &planJSON{Profile: p.Profile, Root: conv(p.Root)}
}

// shouldIncludeGraph reports whether the request opted into the visualization
// subgraph payload via ?graph=true or X-Graphdb-Include-Graph: true.
func shouldIncludeGraph(r *http.Request) bool {
	if r.URL.RawQuery != "" {
		if v := r.URL.Query().Get("graph"); v != "" {
			b, err := strconv.ParseBool(v)
			return err == nil && b
		}
	}
	if v := r.Header.Get(HeaderIncludeGraph); v != "" {
		b, err := strconv.ParseBool(v)
		return err == nil && b
	}
	return false
}

// wantsBinaryCypher reports whether the client requested a compact msgpack
// response via the binary endpoint, ?format=msgpack, or Accept negotiation.
func wantsBinaryCypher(r *http.Request) bool {
	if strings.HasSuffix(r.URL.Path, "/cypher/binary") {
		return true
	}
	if r.URL.RawQuery != "" && strings.EqualFold(r.URL.Query().Get("format"), "msgpack") {
		return true
	}
	accept := r.Header.Get("Accept")
	if accept == "" {
		return false
	}
	accept = strings.ToLower(accept)
	return strings.Contains(accept, "application/x-msgpack") || strings.Contains(accept, "application/msgpack")
}

// writeCypherResult writes a Cypher result as JSON (default) or msgpack
// (?format=msgpack / Accept: application/x-msgpack / /api/cypher/binary).
// The visualization graph is computed only when the client opts in.
func (s *Server) writeCypherResult(w http.ResponseWriter, r *http.Request, result *graphdb.CypherResult, elapsed time.Duration) {
	cols := result.Columns
	if cols == nil {
		cols = []string{}
	}
	rows := result.Rows
	if rows == nil {
		rows = []map[string]any{}
	}

	var graph *graphData
	if shouldIncludeGraph(r) {
		gd := s.extractGraphData(result)
		graph = &gd
	}

	execTimeMs := float64(elapsed.Microseconds()) / 1000.0
	if wantsBinaryCypher(r) {
		resp := cypherResponse{
			Columns:    cols,
			Rows:       rows,
			Graph:      graph,
			RowCount:   len(rows),
			ExecTimeMs: execTimeMs,
			Plan:       planOf(result.Plan),
		}
		w.Header().Set("Content-Type", "application/x-msgpack")
		w.WriteHeader(http.StatusOK)
		_ = msgpack.NewEncoder(w).Encode(resp)
		return
	}
	if result.Plan != nil {
		writeJSON(w, 200, cypherResponse{Columns: cols, Rows: rows, Graph: graph, RowCount: len(rows), ExecTimeMs: execTimeMs, Plan: planOf(result.Plan)})
		return
	}
	bufPtr := jsonBytesPool.Get().(*[]byte)
	buf := (*bufPtr)[:0]
	var err error
	buf, err = encodeCypherResponseJSON(buf, cols, rows, graph, execTimeMs)
	if err != nil {
		*bufPtr = buf[:0]
		jsonBytesPool.Put(bufPtr)
		resp := cypherResponse{
			Columns:    cols,
			Rows:       rows,
			Graph:      graph,
			RowCount:   len(rows),
			ExecTimeMs: execTimeMs,
			Plan:       planOf(result.Plan),
		}
		writeJSON(w, 200, resp)
		return
	}
	*bufPtr = buf
	writeCypherJSONResponse(w, bufPtr, buf)
}

type graphData struct {
	Nodes []graphNode `json:"nodes" msgpack:"nodes"`
	Edges []graphEdge `json:"edges" msgpack:"edges"`
}

type graphNode struct {
	ID    uint64         `json:"id" msgpack:"id"`
	Props map[string]any `json:"props" msgpack:"props"`
	Label string         `json:"label" msgpack:"label"` // display label derived from props

	Labels []string `json:"labels,omitempty" msgpack:"labels,omitempty"`
}

type graphEdge struct {
	ID    uint64 `json:"id" msgpack:"id"`
	From  uint64 `json:"from" msgpack:"from"`
	To    uint64 `json:"to" msgpack:"to"`
	Label string `json:"label" msgpack:"label"`
}

// paramQuerier is a WriteForwarder that can run parameterized queries.
type paramQuerier interface {
	QueryWithParams(ctx context.Context, query string, params map[string]any) (*graphdb.CypherResult, error)
}

// runCypher executes a query through the router if there is one (it forwards
// writes to the leader when this node is a follower), else on the local DB.
func (s *Server) runCypher(ctx context.Context, query string, params map[string]any) (*graphdb.CypherResult, error) {
	switch {
	case s.router == nil:
		return s.db.CypherWithParams(ctx, query, params)
	case len(params) == 0:
		return s.router.Query(ctx, query)
	}
	pq, ok := s.router.(paramQuerier)
	if !ok {
		return nil, errors.New("query parameters are not supported by this node's router")
	}
	return pq.QueryWithParams(ctx, query, params)
}

// writeQueryError reports a failed query. A panic is a server bug: its stack
// trace goes to the log, not to the client.
func writeQueryError(w http.ResponseWriter, err error) {
	if errors.Is(err, graphdb.ErrQueryPanic) {
		slog.Error("query panicked", "error", err)
		writeError(w, http.StatusInternalServerError, graphdb.ErrQueryPanic.Error())
		return
	}
	if errors.Is(err, errBusy) {
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	writeError(w, writeErrStatus(err, 400), err.Error())
}

func (s *Server) handleCypher(w http.ResponseWriter, r *http.Request) {
	query, params, err := decodeCypherQueryRequest(r)
	if err != nil {
		writeError(w, 400, "invalid JSON body")
		return
	}
	if strings.TrimSpace(query) == "" {
		writeError(w, 400, "query is required")
		return
	}

	start := time.Now()

	ctx := s.track(r, query)
	defer ctx.done()
	if err := ctx.begin(s.db, query); err != nil {
		writeQueryError(w, err)
		return
	}
	result, err := s.runCypher(ctx, query, params)
	elapsed := time.Since(start)

	if err != nil {
		writeQueryError(w, ctx.explain(err))
		return
	}

	s.writeCypherResult(ctx.answer(w), r, result, elapsed)
}

type cypherBatchResponse struct {
	Results    []cypherResponse `json:"results" msgpack:"results"`
	RowCount   int              `json:"rowCount" msgpack:"rowCount"`
	ExecTimeMs float64          `json:"execTimeMs" msgpack:"execTimeMs"`
}

func (s *Server) handleCypherBatch(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Queries []string      `json:"queries"`
		Params  []queryParams `json:"params"` // optional; params[i] belongs to queries[i]
	}
	if err := decodeJSONRequestBody(r, &req); err != nil {
		writeError(w, 400, "invalid JSON body")
		return
	}
	if len(req.Queries) == 0 {
		writeError(w, 400, "queries is required")
		return
	}
	for _, q := range req.Queries {
		if strings.TrimSpace(q) == "" {
			writeError(w, 400, "query is required")
			return
		}
	}
	params := make([]map[string]any, len(req.Queries))
	if req.Params != nil {
		if len(req.Params) != len(req.Queries) {
			writeError(w, 400, "params must have one entry per query")
			return
		}
		for i, p := range req.Params {
			params[i] = p
		}
	}

	start := time.Now()
	ctx := s.track(r, strings.Join(req.Queries, ";\n"))
	defer ctx.done()
	if err := ctx.begin(s.db, req.Queries...); err != nil {
		writeQueryError(w, err)
		return
	}
	var results []*graphdb.CypherResult
	var err error
	if s.router != nil {
		results = make([]*graphdb.CypherResult, 0, len(req.Queries))
		for i, q := range req.Queries {
			res, qerr := s.runCypher(ctx, q, params[i])
			if qerr != nil {
				err = qerr
				break
			}
			results = append(results, res)
		}
	} else {
		results, err = s.db.CypherBatchWithParams(ctx, req.Queries, params)
	}
	elapsed := time.Since(start)
	if err != nil {
		writeQueryError(w, ctx.explain(err))
		return
	}

	w = ctx.answer(w)
	execTimeMs := float64(elapsed.Microseconds()) / 1000.0
	includeGraph := shouldIncludeGraph(r)
	var graphs []*graphData
	if includeGraph {
		graphs = make([]*graphData, len(results))
		for i, res := range results {
			gd := s.extractGraphData(res)
			graphs[i] = &gd
		}
	}
	if wantsBinaryCypher(r) {
		resp := cypherBatchResponse{
			Results:    make([]cypherResponse, len(results)),
			ExecTimeMs: execTimeMs,
		}
		for i, res := range results {
			cols := res.Columns
			if cols == nil {
				cols = []string{}
			}
			rows := res.Rows
			if rows == nil {
				rows = []map[string]any{}
			}
			resp.Results[i] = cypherResponse{
				Columns:    cols,
				Rows:       rows,
				RowCount:   len(rows),
				ExecTimeMs: execTimeMs,
			}
			resp.RowCount += len(rows)
			if includeGraph {
				resp.Results[i].Graph = graphs[i]
			}
		}
		w.Header().Set("Content-Type", "application/x-msgpack")
		w.WriteHeader(http.StatusOK)
		_ = msgpack.NewEncoder(w).Encode(resp)
		return
	}
	bufPtr := jsonBytesPool.Get().(*[]byte)
	buf := (*bufPtr)[:0]
	var encErr error
	buf, encErr = encodeCypherBatchResponseJSON(buf, results, graphs, execTimeMs)
	if encErr != nil {
		*bufPtr = buf[:0]
		jsonBytesPool.Put(bufPtr)
		resp := cypherBatchResponse{Results: make([]cypherResponse, len(results)), ExecTimeMs: execTimeMs}
		for i, res := range results {
			cols := res.Columns
			if cols == nil {
				cols = []string{}
			}
			rows := res.Rows
			if rows == nil {
				rows = []map[string]any{}
			}
			resp.Results[i] = cypherResponse{Columns: cols, Rows: rows, Graph: nil, RowCount: len(rows), ExecTimeMs: execTimeMs}
			resp.RowCount += len(rows)
		}
		writeJSON(w, 200, resp)
		return
	}
	*bufPtr = buf
	writeCypherJSONResponse(w, bufPtr, buf)
}

// extractGraphData scans Cypher result rows for *Node values, then looks up
// the edges between discovered nodes to build a subgraph for visualization.
func (s *Server) extractGraphData(result *graphdb.CypherResult) graphData {
	gd := graphData{
		Nodes: []graphNode{},
		Edges: []graphEdge{},
	}
	nodeSet := make(map[uint64]bool)

	for _, row := range result.Rows {
		for _, val := range row {
			if n := extractNode(val); n != nil && !nodeSet[n.ID] {
				nodeSet[n.ID] = true
				if n.Labels == nil {
					n.Labels, _ = s.db.GetLabels(graphdb.NodeID(n.ID))
				}
				gd.Nodes = append(gd.Nodes, *n)
			}
		}
	}

	// Discover edges between the collected nodes.
	for nid := range nodeSet {
		edges, err := s.db.OutEdges(graphdb.NodeID(nid))
		if err != nil {
			continue
		}
		for _, e := range edges {
			if nodeSet[uint64(e.To)] {
				gd.Edges = append(gd.Edges, graphEdge{
					ID:    uint64(e.ID),
					From:  uint64(e.From),
					To:    uint64(e.To),
					Label: e.Label,
				})
			}
		}
	}

	return gd
}

// extractNode tries to interpret a Cypher result value as a graph node.
func extractNode(val any) *graphNode {
	switch v := val.(type) {
	case *graphdb.Node:
		return &graphNode{
			ID:    uint64(v.ID),
			Props: v.Props,
			Label: nodeLabel(v.Props),

			Labels: v.Labels,
		}
	case map[string]any:
		// Serialized node: {"id": N, "props": {...}}
		idRaw, ok1 := v["id"]
		propsRaw, ok2 := v["props"]
		if !ok1 || !ok2 {
			return nil
		}
		var id uint64
		switch nid := idRaw.(type) {
		case float64:
			id = uint64(nid)
		case json.Number:
			i, _ := nid.Int64()
			id = uint64(i)
		default:
			return nil
		}
		props, _ := propsRaw.(map[string]any)
		return &graphNode{ID: id, Props: props, Label: nodeLabel(props)}
	}
	return nil
}

func nodeLabel(props map[string]any) string {
	for _, key := range []string{"name", "title", "label", "username"} {
		if v, ok := props[key]; ok {
			return fmt.Sprintf("%v", v)
		}
	}
	return ""
}

// ---------------------------------------------------------------------------
// Streaming Cypher (NDJSON)
// ---------------------------------------------------------------------------

func (s *Server) handleCypherStream(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Query  string      `json:"query"`
		Params queryParams `json:"params"`
	}
	if err := decodeJSONRequestBody(r, &req); err != nil {
		writeError(w, 400, "invalid JSON body")
		return
	}
	if strings.TrimSpace(req.Query) == "" {
		writeError(w, 400, "query is required")
		return
	}

	ctx := s.track(r, req.Query)
	defer ctx.done()
	if err := ctx.begin(s.db, req.Query); err != nil {
		writeQueryError(w, err)
		return
	}
	iter, err := s.db.CypherStreamWithParams(ctx, req.Query, req.Params)
	if err != nil {
		writeQueryError(w, ctx.explain(err))
		return
	}
	defer iter.Close()

	// Stream as newline-delimited JSON (NDJSON).
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("X-Columns", strings.Join(iter.Columns(), ","))
	w.WriteHeader(200)

	flusher, canFlush := w.(http.Flusher)
	enc := json.NewEncoder(w)

	for iter.Next() {
		ctx.pause()
		if encErr := enc.Encode(iter.Row()); encErr != nil {
			return // client disconnected
		}
		if canFlush {
			flusher.Flush()
		}
		ctx.resume()
	}
	if iterErr := iter.Err(); iterErr != nil {
		// Best effort: write error as final NDJSON line.
		_ = enc.Encode(map[string]string{"error": ctx.explain(iterErr).Error()})
	}
}

// ---------------------------------------------------------------------------
// Prepared Statements
// ---------------------------------------------------------------------------

// maxPreparedStatements bounds the memory clients can take with statements.
const maxPreparedStatements = 10000

func (s *Server) handleCypherPrepare(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Query string `json:"query"`
	}
	if err := decodeJSONRequestBody(r, &req); err != nil {
		writeError(w, 400, "invalid JSON body")
		return
	}
	if strings.TrimSpace(req.Query) == "" {
		writeError(w, 400, "query is required")
		return
	}

	pq, err := s.db.PrepareCypher(req.Query)
	if err != nil {
		writeError(w, 400, err.Error())
		return
	}

	// Generate a deterministic statement ID from the query hash.
	h := sha256.Sum256([]byte(req.Query))
	stmtID := hex.EncodeToString(h[:8]) // 16-char hex

	s.stmtsMu.Lock()
	if _, known := s.stmts[stmtID]; !known && len(s.stmts) >= maxPreparedStatements {
		for id := range s.stmts { // drop any one; its client prepares it again after the 404
			delete(s.stmts, id)
			break
		}
	}
	s.stmts[stmtID] = pq
	s.stmtsMu.Unlock()

	writeJSON(w, 200, map[string]string{
		"stmt_id": stmtID,
		"query":   req.Query,
		"status":  "prepared",
	})
}

func (s *Server) handleCypherExecute(w http.ResponseWriter, r *http.Request) {
	var req struct {
		StmtID string      `json:"stmt_id"`
		Params queryParams `json:"params"`
	}
	if err := decodeJSONRequestBody(r, &req); err != nil {
		writeError(w, 400, "invalid JSON body")
		return
	}
	if req.StmtID == "" {
		writeError(w, 400, "stmt_id is required")
		return
	}

	s.stmtsMu.RLock()
	pq, ok := s.stmts[req.StmtID]
	s.stmtsMu.RUnlock()

	if !ok {
		writeError(w, 404, "statement not found — call /api/cypher/prepare first")
		return
	}

	start := time.Now()
	ctx := s.track(r, pq.String())
	defer ctx.done()
	if err := ctx.begin(s.db, pq.String()); err != nil {
		writeQueryError(w, err)
		return
	}
	var result *graphdb.CypherResult
	var err error
	if s.router != nil {
		// The text is already in the plan cache, so this does not re-parse.
		result, err = s.runCypher(ctx, pq.String(), req.Params)
	} else {
		result, err = s.db.ExecutePreparedWithParams(ctx, pq, req.Params)
	}
	elapsed := time.Since(start)

	if err != nil {
		writeQueryError(w, ctx.explain(err))
		return
	}

	s.writeCypherResult(ctx.answer(w), r, result, elapsed)
}

func (s *Server) handleCacheStats(w http.ResponseWriter, _ *http.Request) {
	cacheStats := s.db.QueryCacheStats()

	s.stmtsMu.RLock()
	stmtCount := len(s.stmts)
	s.stmtsMu.RUnlock()

	writeJSON(w, 200, map[string]any{
		"query_cache":         cacheStats,
		"prepared_statements": stmtCount,
	})
}

// ---------------------------------------------------------------------------
// Nodes
// ---------------------------------------------------------------------------

func (s *Server) handleListNodes(w http.ResponseWriter, r *http.Request) {
	limit := intQuery(r, "limit", 50)
	offset := intQuery(r, "offset", 0)

	type nodeJSON struct {
		ID    uint64         `json:"id"`
		Props map[string]any `json:"props"`
	}

	var nodes []nodeJSON
	idx := 0
	_ = s.db.ForEachNode(func(n *graphdb.Node) error {
		if len(nodes) >= limit {
			return fmt.Errorf("stop")
		}
		if idx >= offset {
			nodes = append(nodes, nodeJSON{ID: uint64(n.ID), Props: n.Props})
		}
		idx++
		return nil
	})
	if nodes == nil {
		nodes = []nodeJSON{}
	}

	writeJSON(w, 200, map[string]any{
		"nodes":  nodes,
		"total":  s.db.NodeCount(),
		"limit":  limit,
		"offset": offset,
	})
}

func (s *Server) handleGetNode(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseUint(r.PathValue("id"), 10, 64)
	if err != nil {
		writeError(w, 400, "invalid node id")
		return
	}
	node, err := s.db.GetNode(graphdb.NodeID(id))
	if err != nil {
		writeError(w, 404, err.Error())
		return
	}
	writeJSON(w, 200, node)
}

// handleNodeNeighborhood returns a node, its edges, and all neighbor nodes
// in a single response — ideal for graph visualization.
func (s *Server) handleNodeNeighborhood(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseUint(r.PathValue("id"), 10, 64)
	if err != nil {
		writeError(w, 400, "invalid node id")
		return
	}

	center, err := s.db.GetNode(graphdb.NodeID(id))
	if err != nil {
		writeError(w, 404, err.Error())
		return
	}

	allEdges, err := s.db.Edges(graphdb.NodeID(id))
	if err != nil {
		writeError(w, 500, err.Error())
		return
	}

	// ?limit=N keeps a node with very many edges displayable.
	total := len(allEdges)
	if n := intQuery(r, "limit", 0); n > 0 && total > n {
		allEdges = allEdges[:n]
	}
	edges := make([]graphEdge, 0, len(allEdges))
	neighborIDs := make(map[uint64]bool)
	for _, e := range allEdges {
		edges = append(edges, graphEdge{
			ID: uint64(e.ID), From: uint64(e.From), To: uint64(e.To), Label: e.Label,
		})
		if uint64(e.From) != id {
			neighborIDs[uint64(e.From)] = true
		}
		if uint64(e.To) != id {
			neighborIDs[uint64(e.To)] = true
		}
	}

	neighbors := make([]graphNode, 0, len(neighborIDs))
	for nid := range neighborIDs {
		n, err := s.db.GetNode(graphdb.NodeID(nid))
		if err != nil {
			neighbors = append(neighbors, graphNode{ID: nid, Props: map[string]any{}, Label: fmt.Sprintf("Node %d", nid)})
			continue
		}
		neighbors = append(neighbors, graphNode{
			ID: uint64(n.ID), Props: n.Props, Label: nodeLabel(n.Props), Labels: n.Labels,
		})
	}

	writeJSON(w, 200, map[string]any{
		"center": graphNode{
			ID: uint64(center.ID), Props: center.Props, Label: nodeLabel(center.Props), Labels: center.Labels,
		},
		"neighbors":   neighbors,
		"total_edges": total,
		"edges":       edges,
	})
}

func (s *Server) handleCreateNode(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Props map[string]any `json:"props"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, 400, "invalid JSON body")
		return
	}

	var id graphdb.NodeID
	var err error
	wr, werr := s.writer(r)
	if werr != nil {
		writeError(w, 400, werr.Error())
		return
	}
	id, err = wr.AddNode(req.Props)
	if err != nil {
		status := 500
		status = writeErrStatus(err, status)
		writeError(w, status, err.Error())
		return
	}
	writeJSON(w, 201, map[string]any{"id": id})
}

func (s *Server) handleDeleteNode(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseUint(r.PathValue("id"), 10, 64)
	if err != nil {
		writeError(w, 400, "invalid node id")
		return
	}
	var delErr error
	wr, werr := s.writer(r)
	if werr != nil {
		writeError(w, 400, werr.Error())
		return
	}
	delErr = wr.DeleteNode(graphdb.NodeID(id))
	if delErr != nil {
		status := 500
		status = writeErrStatus(delErr, status)
		writeError(w, status, delErr.Error())
		return
	}
	writeJSON(w, 200, map[string]string{"status": "deleted"})
}

func (s *Server) handleUpdateNode(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseUint(r.PathValue("id"), 10, 64)
	if err != nil {
		writeError(w, 400, "invalid node id")
		return
	}

	var req struct {
		Props map[string]any `json:"props"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, 400, "invalid JSON body")
		return
	}

	var updateErr error
	wr, werr := s.writer(r)
	if werr != nil {
		writeError(w, 400, werr.Error())
		return
	}
	updateErr = wr.UpdateNode(graphdb.NodeID(id), req.Props)
	if updateErr != nil {
		status := 500
		status = writeErrStatus(updateErr, status)
		writeError(w, status, updateErr.Error())
		return
	}
	writeJSON(w, 200, map[string]string{"status": "updated"})
}

// ---------------------------------------------------------------------------
// Edges
// ---------------------------------------------------------------------------

func (s *Server) handleCreateEdge(w http.ResponseWriter, r *http.Request) {
	var req struct {
		From  uint64         `json:"from"`
		To    uint64         `json:"to"`
		Label string         `json:"label"`
		Props map[string]any `json:"props"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, 400, "invalid JSON body")
		return
	}
	if req.Label == "" {
		writeError(w, 400, "label is required")
		return
	}

	var id graphdb.EdgeID
	var err error
	wr, werr := s.writer(r)
	if werr != nil {
		writeError(w, 400, werr.Error())
		return
	}
	id, err = wr.AddEdge(graphdb.NodeID(req.From), graphdb.NodeID(req.To), req.Label, req.Props)
	if err != nil {
		status := 500
		status = writeErrStatus(err, status)
		writeError(w, status, err.Error())
		return
	}
	writeJSON(w, 201, map[string]any{"id": id})
}

func (s *Server) handleDeleteEdge(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseUint(r.PathValue("id"), 10, 64)
	if err != nil {
		writeError(w, 400, "invalid edge id")
		return
	}
	var delErr error
	wr, werr := s.writer(r)
	if werr != nil {
		writeError(w, 400, werr.Error())
		return
	}
	delErr = wr.DeleteEdge(graphdb.EdgeID(id))
	if delErr != nil {
		status := 500
		status = writeErrStatus(delErr, status)
		writeError(w, status, delErr.Error())
		return
	}
	writeJSON(w, 200, map[string]string{"status": "deleted"})
}

// ---------------------------------------------------------------------------
// Cursor Pagination
// ---------------------------------------------------------------------------

func (s *Server) handleListNodesCursor(w http.ResponseWriter, r *http.Request) {
	cursor := uint64Query(r, "cursor", 0)
	limit := intQuery(r, "limit", 50)

	var page *graphdb.NodePage
	var err error
	if label := r.URL.Query().Get("label"); label != "" {
		page, err = s.db.ListNodesByLabel(label, graphdb.NodeID(cursor), limit)
	} else {
		page, err = s.db.ListNodes(graphdb.NodeID(cursor), limit)
	}
	if err != nil {
		writeError(w, 500, err.Error())
		return
	}

	type nodeJSON struct {
		ID     uint64         `json:"id"`
		Labels []string       `json:"labels,omitempty"`
		Props  map[string]any `json:"props"`
	}

	nodes := make([]nodeJSON, len(page.Nodes))
	for i, n := range page.Nodes {
		nodes[i] = nodeJSON{ID: uint64(n.ID), Labels: n.Labels, Props: n.Props}
	}

	writeJSON(w, 200, map[string]any{
		"nodes":       nodes,
		"next_cursor": page.NextCursor,
		"has_more":    page.HasMore,
		"limit":       limit,
	})
}

func (s *Server) handleListEdgesCursor(w http.ResponseWriter, r *http.Request) {
	cursor := uint64Query(r, "cursor", 0)
	limit := intQuery(r, "limit", 50)

	page, err := s.db.ListEdges(graphdb.EdgeID(cursor), limit)
	if err != nil {
		writeError(w, 500, err.Error())
		return
	}

	type edgeJSON struct {
		ID    uint64         `json:"id"`
		From  uint64         `json:"from"`
		To    uint64         `json:"to"`
		Label string         `json:"label"`
		Props map[string]any `json:"props,omitempty"`
	}

	edges := make([]edgeJSON, len(page.Edges))
	for i, e := range page.Edges {
		edges[i] = edgeJSON{ID: uint64(e.ID), From: uint64(e.From), To: uint64(e.To), Label: e.Label, Props: e.Props}
	}

	writeJSON(w, 200, map[string]any{
		"edges":       edges,
		"next_cursor": page.NextCursor,
		"has_more":    page.HasMore,
		"limit":       limit,
	})
}

// ---------------------------------------------------------------------------
// Prometheus Metrics
// ---------------------------------------------------------------------------

func (s *Server) handleSlowQueries(w http.ResponseWriter, r *http.Request) {
	limit := intQuery(r, "limit", 50)
	entries := s.db.SlowQueries(limit)
	if entries == nil {
		entries = []graphdb.SlowQueryEntry{}
	}
	writeJSON(w, 200, map[string]any{
		"queries": entries,
		"count":   len(entries),
	})
}

// ---------------------------------------------------------------------------
// Cluster Status
// ---------------------------------------------------------------------------

// handleClusterStatus returns the current cluster state of this node.
// In standalone mode (no cluster configured), returns mode=standalone.
// In cluster mode, returns the node ID, role, leader ID, replication state, and addresses.
func (s *Server) handleClusterStatus(w http.ResponseWriter, _ *http.Request) {
	if s.cluster == nil {
		writeJSON(w, 200, map[string]any{
			"mode": "standalone",
			"role": s.db.Role(),
		})
		return
	}

	role := "follower"
	if s.cluster.IsLeader() {
		role = "leader"
	}

	resp := map[string]any{
		"mode":         "cluster",
		"node_id":      s.cluster.NodeID(),
		"role":         role,
		"leader_id":    s.cluster.LeaderID(),
		"db_role":      s.db.Role(),
		"http_addr":    s.cluster.HTTPAddr(),
		"grpc_addr":    s.cluster.GRPCAddr(),
		"raft_addr":    s.cluster.RaftAddr(),
		"wal_last_lsn": s.cluster.WALLastLSN(),
		"applied_lsn":  s.cluster.AppliedLSN(),
	}
	if rc, ok := s.cluster.(raftClusterInfo); ok {
		resp["replication"] = rc.ReplicationMode()
		if rc.ReplicationMode() == "raft" {
			applied, commit := rc.RaftAppliedIndex()
			resp["raft_applied_index"] = applied
			resp["raft_commit_index"] = commit
		}
	}
	writeJSON(w, 200, resp)
}

// raftClusterInfo is implemented by cluster managers that support Raft
// replication.
type raftClusterInfo interface {
	ReplicationMode() string
	RaftAppliedIndex() (applied, commit uint64)
}

// handleClusterChecksum returns a hash of this node's replicated state and
// the Raft index it reflects. Nodes reporting the same applied index must
// report the same checksum.
func (s *Server) handleClusterChecksum(w http.ResponseWriter, _ *http.Request) {
	applied, sum, err := s.db.StateChecksum()
	if err != nil {
		writeError(w, 500, err.Error())
		return
	}
	writeJSON(w, 200, map[string]any{
		"applied_index": applied,
		"checksum":      sum,
		"nodes":         s.db.NodeCount(),
		"edges":         s.db.EdgeCount(),
	})
}

// writer returns the write API for a request: cluster-aware (forwarding to
// the leader) when a router is set, with the durability requested in the
// X-Graphdb-Write-Durability header ("majority" or "async").
func (s *Server) writer(r *http.Request) (graphdb.WriteAPI, error) {
	ctx := r.Context() // durability and write index set by withRequestOptions
	if cw, ok := s.router.(interface {
		WriterFor(context.Context) graphdb.WriteAPI
	}); ok {
		return cw.WriterFor(ctx), nil
	}
	return s.db.Writer(ctx), nil
}

// writeErrStatus maps write errors to HTTP status codes.
func writeErrStatus(err error, fallback int) int {
	switch {
	case errors.Is(err, graphdb.ErrReadOnlyReplica), errors.Is(err, graphdb.ErrWriteOutcomeUnknown):
		return 503
	case errors.Is(err, graphdb.ErrWriteNotAllowed):
		return 403
	case errors.Is(err, graphdb.ErrNotFound):
		return 404
	case errors.Is(err, graphdb.ErrUniqueConstraintViolation):
		return 409
	}
	return fallback
}

// ---------------------------------------------------------------------------
// Cluster Nodes Aggregator
// ---------------------------------------------------------------------------

// clusterNodeInfo is the per-node JSON returned by the aggregator endpoint.
type clusterNodeInfo struct {
	NodeID      string         `json:"node_id"`
	Role        string         `json:"role"`
	Status      string         `json:"status"`
	Readable    bool           `json:"readable"`
	Writable    bool           `json:"writable"`
	HTTPAddr    string         `json:"http_addr"`
	GRPCAddr    string         `json:"grpc_addr,omitempty"`
	RaftAddr    string         `json:"raft_addr,omitempty"`
	Stats       map[string]any `json:"stats,omitempty"`
	Replication map[string]any `json:"replication,omitempty"`
	Metrics     map[string]any `json:"metrics,omitempty"`
	Reachable   bool           `json:"reachable"`
	Error       string         `json:"error,omitempty"`
}

// handleClusterNodes aggregates health, stats, metrics, and replication info
// from all known cluster peers. It proxies HTTP calls to each peer's API and
// returns a combined response — so the UI only needs to talk to one node.
//
// In standalone mode, returns only this node's information.
func (s *Server) handleClusterNodes(w http.ResponseWriter, r *http.Request) {
	// Standalone mode — return just this node.
	if s.cluster == nil {
		stats, _ := s.db.Stats()
		var metricsData map[string]any
		if m := s.db.Metrics(); m != nil {
			metricsData = s.metricsSnapshot()
		}
		var statsData map[string]any
		if stats != nil {
			statsData = map[string]any{
				"node_count":      stats.NodeCount,
				"edge_count":      stats.EdgeCount,
				"shard_count":     stats.ShardCount,
				"disk_size_bytes": stats.DiskSizeBytes,
			}
		}
		node := clusterNodeInfo{
			NodeID:    "standalone",
			Role:      "standalone",
			Status:    "ok",
			Readable:  true,
			Writable:  true,
			Stats:     statsData,
			Metrics:   metricsData,
			Reachable: true,
		}
		writeJSON(w, 200, map[string]any{
			"mode":      "standalone",
			"self":      "standalone",
			"leader_id": "",
			"nodes":     []clusterNodeInfo{node},
		})
		return
	}

	// Cluster mode — aggregate from all peers.
	selfID := s.cluster.NodeID()
	leaderID := s.cluster.LeaderID()
	peerAddrs := s.cluster.PeerHTTPAddrs()

	// Use a short timeout for peer requests.
	httpClient := &http.Client{Timeout: 3 * time.Second, Transport: s.peerTransport}

	type result struct {
		nodeID string
		info   clusterNodeInfo
	}

	var wg sync.WaitGroup
	results := make(chan result, len(peerAddrs))

	for nodeID, httpAddr := range peerAddrs {
		wg.Add(1)
		go func(nid, addr string) {
			defer wg.Done()
			info := s.fetchPeerInfo(r.Context(), httpClient, nid, addr, leaderID)
			results <- result{nodeID: nid, info: info}
		}(nodeID, httpAddr)
	}

	wg.Wait()
	close(results)

	nodes := make([]clusterNodeInfo, 0, len(peerAddrs))
	for res := range results {
		nodes = append(nodes, res.info)
	}

	// Sort nodes: leader first, then by node ID.
	sortClusterNodes(nodes, leaderID)

	writeJSON(w, 200, map[string]any{
		"mode":      "cluster",
		"self":      selfID,
		"leader_id": leaderID,
		"nodes":     nodes,
	})
}

// fetchPeerInfo fetches health, stats, and metrics from a single peer node.
func (s *Server) fetchPeerInfo(ctx context.Context, client *http.Client, nodeID, httpAddr, leaderID string) clusterNodeInfo {
	info := clusterNodeInfo{
		NodeID:   nodeID,
		HTTPAddr: httpAddr,
	}

	if httpAddr == "" {
		info.Status = "unreachable"
		info.Error = "no HTTP address configured"
		return info
	}

	// Normalize HTTP address.
	base := httpAddr
	if !strings.HasPrefix(base, "http://") && !strings.HasPrefix(base, "https://") {
		base = "http://" + base
	}

	// Fetch health.
	healthData, err := s.fetchPeerJSON(ctx, client, base+"/api/health")
	if err != nil {
		info.Status = "unreachable"
		info.Reachable = false
		info.Error = err.Error()
		return info
	}
	info.Reachable = true

	// Parse health response.
	if status, ok := healthData["status"].(string); ok {
		info.Status = status
	}
	if role, ok := healthData["role"].(string); ok {
		info.Role = role
	}
	if readable, ok := healthData["readable"].(bool); ok {
		info.Readable = readable
	}
	if writable, ok := healthData["writable"].(bool); ok {
		info.Writable = writable
	}

	// Fetch cluster status (for replication info and addresses).
	clusterData, err := s.fetchPeerJSON(ctx, client, base+"/api/cluster")
	if err == nil {
		repl := make(map[string]any)
		if walLSN, ok := clusterData["wal_last_lsn"]; ok {
			repl["wal_last_lsn"] = walLSN
		}
		if appliedLSN, ok := clusterData["applied_lsn"]; ok {
			repl["applied_lsn"] = appliedLSN
		}
		info.Replication = repl

		if grpc, ok := clusterData["grpc_addr"].(string); ok {
			info.GRPCAddr = grpc
		}
		if raft, ok := clusterData["raft_addr"].(string); ok {
			info.RaftAddr = raft
		}
	}

	// Fetch stats.
	statsData, err := s.fetchPeerJSON(ctx, client, base+"/api/stats")
	if err == nil {
		info.Stats = statsData
	}

	// Fetch metrics.
	metricsData, err := s.fetchPeerJSON(ctx, client, base+"/api/metrics")
	if err == nil {
		info.Metrics = metricsData
	}

	return info
}

// fetchPeerJSON makes a GET request to a peer and returns the decoded JSON body.
func (s *Server) fetchPeerJSON(ctx context.Context, client *http.Client, url string) (map[string]any, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return nil, err
	}
	if s.nodeToken != "" {
		req.Header.Set("Authorization", "Bearer "+s.nodeToken)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return nil, fmt.Errorf("the node refused this node's credentials (HTTP %d)", resp.StatusCode)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20)) // 1MB limit
	if err != nil {
		return nil, err
	}

	var data map[string]any
	if err := json.Unmarshal(body, &data); err != nil {
		return nil, err
	}
	return data, nil
}

// sortClusterNodes sorts cluster nodes: leader first, then alphabetically by node ID.
func sortClusterNodes(nodes []clusterNodeInfo, leaderID string) {
	for i := 0; i < len(nodes); i++ {
		for j := i + 1; j < len(nodes); j++ {
			swap := false
			if nodes[j].NodeID == leaderID && nodes[i].NodeID != leaderID {
				swap = true
			} else if nodes[i].NodeID != leaderID && nodes[j].NodeID != leaderID && nodes[i].NodeID > nodes[j].NodeID {
				swap = true
			}
			if swap {
				nodes[i], nodes[j] = nodes[j], nodes[i]
			}
		}
	}
}

// ---------------------------------------------------------------------------
// Health / Readiness
// ---------------------------------------------------------------------------

// handleHealth returns a health check response suitable for load balancers.
//
// Response codes:
//   - 200 OK: node is healthy and ready to serve traffic
//   - 503 Service Unavailable: node is completely unavailable (DB closed)
//
// The response body includes the node status and role for intelligent routing:
//
//   - status="ok"       — fully operational (reads + writes)
//   - status="readonly" — reads work, writes unavailable (no leader / quorum lost)
//   - role="leader"     — accepts both reads and writes
//   - role="follower"   — accepts reads, forwards writes to leader
//   - role="standalone" — accepts both reads and writes (no cluster)
//
// Load balancer configuration examples (HAProxy):
//
//	# Route writes only to the leader:
//	backend graphdb_write
//	  option httpchk GET /api/health
//	  http-check expect string "leader"
//
//	# Route reads to any healthy node (including leaderless followers):
//	backend graphdb_read
//	  option httpchk GET /api/health
//	  http-check expect rstatus 200
//
//	# Route reads only to fully-operational nodes:
//	backend graphdb_read_strict
//	  option httpchk GET /api/health
//	  http-check expect string "\"status\":\"ok\""
func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	// Check if DB is open and operational.
	if s.db.IsClosed() {
		writeJSON(w, 503, map[string]any{
			"status": "unavailable",
			"reason": "database is closed",
		})
		return
	}

	role := "standalone"
	nodeID := ""
	leaderID := ""
	status := "ok"
	readable := true
	writable := true

	if s.cluster != nil {
		nodeID = s.cluster.NodeID()
		leaderID = s.cluster.LeaderID()
		if s.cluster.IsLeader() {
			role = "leader"
		} else {
			role = "follower"
		}

		// No leader means writes cannot be processed (no forwarding target),
		// but reads still work from local data.
		if leaderID == "" {
			status = "readonly"
			writable = false
		}
	}

	resp := map[string]any{
		"status":   status,
		"role":     role,
		"readable": readable,
		"writable": writable,
	}
	if nodeID != "" {
		resp["node_id"] = nodeID
	}
	if leaderID != "" {
		resp["leader_id"] = leaderID
	}

	writeJSON(w, 200, resp)
}

// ---------------------------------------------------------------------------
// Forwarded Write Operations (cluster mode)
// ---------------------------------------------------------------------------

// writeOpRequest is the JSON payload sent by a follower's Router when
// forwarding a write operation to the leader's HTTP API.
type writeOpRequest struct {
	Op       string         `json:"op"`
	ID       uint64         `json:"id,omitempty"`
	From     uint64         `json:"from,omitempty"`
	To       uint64         `json:"to,omitempty"`
	Label    string         `json:"label,omitempty"`
	Props    map[string]any `json:"props,omitempty"`
	PropName string         `json:"prop_name,omitempty"`
	// Durability requested by the client of the forwarding node.
	Durability string `json:"durability,omitempty"`
}

// writeOpResponse is the JSON response returned to the forwarding router.
type writeOpResponse struct {
	ID uint64 `json:"id,omitempty"`
	// Index is the Raft log index of the write (Raft mode), for
	// read-your-writes on the forwarding node's client.
	Index uint64 `json:"index,omitempty"`
	Error string `json:"error,omitempty"`
}

// handleForwardedWrite handles write operations forwarded from follower nodes.
// This endpoint ALWAYS executes against the local DB — it is the "landing zone"
// for writes that a follower's Router forwarded to the leader. This avoids
// any re-routing loops since we bypass the Router entirely.
func (s *Server) handleForwardedWrite(w http.ResponseWriter, r *http.Request) {
	var req writeOpRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, 400, writeOpResponse{Error: "invalid JSON body"})
		return
	}

	var respID uint64
	var opErr error

	d, err := graphdb.ParseWriteDurability(req.Durability)
	if err != nil {
		writeJSON(w, 400, writeOpResponse{Error: err.Error()})
		return
	}
	wr := s.db.Writer(graphdb.WithWriteDurability(r.Context(), d))

	switch req.Op {
	case "AddNode":
		var id graphdb.NodeID
		id, opErr = wr.AddNode(req.Props)
		respID = uint64(id)

	case "AddEdge":
		var id graphdb.EdgeID
		id, opErr = wr.AddEdge(graphdb.NodeID(req.From), graphdb.NodeID(req.To), req.Label, req.Props)
		respID = uint64(id)

	case "DeleteNode":
		opErr = wr.DeleteNode(graphdb.NodeID(req.ID))

	case "DeleteEdge":
		opErr = wr.DeleteEdge(graphdb.EdgeID(req.ID))

	case "UpdateNode":
		opErr = wr.UpdateNode(graphdb.NodeID(req.ID), req.Props)

	case "UpdateEdge":
		opErr = wr.UpdateEdge(graphdb.EdgeID(req.ID), req.Props)

	case "CreateIndex":
		opErr = s.db.CreateIndex(req.PropName)

	case "DropIndex":
		opErr = s.db.DropIndex(req.PropName)

	case "ReIndex":
		opErr = s.db.ReIndex(req.PropName)

	default:
		writeJSON(w, 400, writeOpResponse{Error: fmt.Sprintf("unknown write op: %s", req.Op)})
		return
	}

	if opErr != nil {
		writeJSON(w, writeErrStatus(opErr, 500), writeOpResponse{Error: opErr.Error()})
		return
	}

	var index uint64
	if wi := graphdb.WriteIndexFrom(r.Context()); wi != nil {
		index = wi.Get()
	}
	writeJSON(w, 200, writeOpResponse{ID: respID, Index: index})
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

func uint64Query(r *http.Request, key string, fallback uint64) uint64 {
	v := r.URL.Query().Get(key)
	if v == "" {
		return fallback
	}
	n, err := strconv.ParseUint(v, 10, 64)
	if err != nil {
		return fallback
	}
	return n
}

func intQuery(r *http.Request, key string, fallback int) int {
	v := r.URL.Query().Get(key)
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 0 {
		return fallback
	}
	return n
}

// ---------------------------------------------------------------------------
// Unique Constraints
// ---------------------------------------------------------------------------

// handleListConstraints returns all registered unique constraints.
func (s *Server) handleListConstraints(w http.ResponseWriter, _ *http.Request) {
	constraints := s.db.ListUniqueConstraints()
	writeJSON(w, 200, map[string]any{
		"constraints": constraints,
	})
}

// handleCreateConstraint creates a unique constraint on (label, property).
func (s *Server) handleCreateConstraint(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Label    string `json:"label"`
		Property string `json:"property"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSON(w, 400, map[string]string{"error": "invalid JSON body"})
		return
	}
	if body.Label == "" || body.Property == "" {
		writeJSON(w, 400, map[string]string{"error": "label and property are required"})
		return
	}

	if err := s.db.CreateUniqueConstraint(body.Label, body.Property); err != nil {
		writeJSON(w, 409, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, 200, map[string]string{"status": "created", "label": body.Label, "property": body.Property})
}

// handleDropConstraint drops a unique constraint on (label, property).
func (s *Server) handleDropConstraint(w http.ResponseWriter, r *http.Request) {
	label := r.URL.Query().Get("label")
	property := r.URL.Query().Get("property")
	if label == "" || property == "" {
		writeJSON(w, 400, map[string]string{"error": "label and property query params are required"})
		return
	}

	if err := s.db.DropUniqueConstraint(label, property); err != nil {
		writeJSON(w, 500, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, 200, map[string]string{"status": "dropped", "label": label, "property": property})
}

// FileSize returns the on-disk size of a file, or 0 on error.
func FileSize(path string) int64 {
	fi, err := os.Stat(path)
	if err != nil {
		return 0
	}
	return fi.Size()
}
