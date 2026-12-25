package replication

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	graphdb "github.com/mstrYoda/goraphdb"
)

// ---------------------------------------------------------------------------
// Query Router — read/write routing with write forwarding
//
// The router sits in front of the local DB and the cluster. It decides
// whether a query should be handled locally or forwarded to the leader.
//
// Routing rules:
//   - Read queries (MATCH, GetNode, GetEdge, etc.) → handled locally
//     on any node (leader or follower). For external clients, a load
//     balancer distributes reads across replicas.
//   - Write queries (CREATE, AddNode, AddEdge, etc.) →
//     if local node is leader: execute locally
//     if local node is follower: forward to leader via HTTP
//
// Architecture:
//
//	Client Request
//	     │
//	     ▼
//	┌──────────────────────────────┐
//	│  Router.Query(cypher)        │
//	│  Router.AddNode(props)       │
//	│  Router.AddEdge(...)         │
//	│    │                         │
//	│    ├─ read? → local DB       │
//	│    │                         │
//	│    └─ write?                 │
//	│         ├─ I'm leader → DB   │
//	│         └─ I'm follower      │
//	│              → forward to    │
//	│                leader HTTP   │
//	└──────────────────────────────┘
//
// Write forwarding uses a simple HTTP JSON API to the leader's server.
// This keeps the protocol simple and leverages the existing HTTP server.
// ---------------------------------------------------------------------------

var (
	// ErrNoLeader is returned when no leader is known for write forwarding.
	ErrNoLeader = fmt.Errorf("%w: router: no leader available for write forwarding", graphdb.ErrReadOnlyReplica)
	// ErrForwardFailed is returned when write forwarding to the leader fails.
	ErrForwardFailed = errors.New("router: write forwarding failed")
)

// Router routes queries to the appropriate node in the cluster.
type Router struct {
	db       *graphdb.DB
	log      *slog.Logger
	election *Election // nil if no election configured

	mu             sync.RWMutex
	leaderHTTPAddr string // HTTP address of the leader for write forwarding
	httpClient     *http.Client
	nodeToken      string // presented to other nodes ("" = none)
	// resolveLeader, if set, looks the leader's HTTP address up on demand
	// (Raft mode: members and their addresses can change at runtime).
	resolveLeader func() string

	// Round-robin counter for follower read distribution (future use).
	readCounter atomic.Uint64
}

// RouterOption configures the Router.
type RouterOption func(*Router)

// WithElection sets the election module for automatic leader discovery.
func WithElection(e *Election) RouterOption {
	return func(r *Router) { r.election = e }
}

// WithLeaderHTTPAddr sets the HTTP address of the leader for write forwarding.
// This can be set statically or updated dynamically via SetLeaderHTTPAddr.
func WithLeaderHTTPAddr(addr string) RouterOption {
	return func(r *Router) { r.leaderHTTPAddr = addr }
}

// WithRouterLogger sets the logger for the router.
func WithRouterLogger(l *slog.Logger) RouterOption {
	return func(r *Router) { r.log = l }
}

// WithPeerAuth sets the secret and the transport for requests to the leader.
func WithPeerAuth(nodeToken string, transport http.RoundTripper) RouterOption {
	return func(r *Router) {
		r.nodeToken = nodeToken
		r.httpClient.Transport = transport
	}
}

// NewRouter creates a query router for the given database.
func NewRouter(db *graphdb.DB, opts ...RouterOption) *Router {
	r := &Router{
		db:  db,
		log: slog.Default(),
		httpClient: &http.Client{
			Timeout: 30 * time.Second,
		},
	}
	for _, opt := range opts {
		opt(r)
	}
	return r
}

// SetLeaderHTTPAddr updates the leader's HTTP address for write forwarding.
// Called when the leader changes (e.g., from the election callback).
func (r *Router) SetLeaderHTTPAddr(addr string) {
	r.mu.Lock()
	r.leaderHTTPAddr = addr
	r.mu.Unlock()
}

// LeaderHTTPAddr returns the current leader's HTTP address.
func (r *Router) LeaderHTTPAddr() string {
	r.mu.RLock()
	addr, resolve := r.leaderHTTPAddr, r.resolveLeader
	r.mu.RUnlock()
	if resolve != nil {
		return resolve()
	}
	return addr
}

// setLeaderResolver makes the router look the leader up on every use.
func (r *Router) setLeaderResolver(fn func() string) {
	r.mu.Lock()
	r.resolveLeader = fn
	r.mu.Unlock()
}

// IsLocalLeader returns true if the local DB is the current leader.
func (r *Router) IsLocalLeader() bool {
	return r.db.Role() == "leader"
}

// ---------------------------------------------------------------------------
// Cypher query routing
// ---------------------------------------------------------------------------

// CypherQueryRequest is the JSON payload for forwarded Cypher queries.
type CypherQueryRequest struct {
	Query  string         `json:"query"`
	Params map[string]any `json:"params,omitempty"`
}

// CypherQueryResponse is the JSON response from forwarded Cypher queries.
type CypherQueryResponse struct {
	Columns []string         `json:"columns,omitempty"`
	Rows    []map[string]any `json:"rows,omitempty"`
	Error   string           `json:"error,omitempty"`
}

// Query executes a Cypher query, routing it appropriately.
// Read queries are always executed locally.
// Write queries are forwarded to the leader if this node is a follower.
func (r *Router) Query(ctx context.Context, query string) (*graphdb.CypherResult, error) {
	// Try local execution first.
	result, err := r.db.Cypher(ctx, query)
	if err == nil {
		return result, nil
	}

	// If the error is ErrReadOnlyReplica, forward to leader.
	if errors.Is(err, graphdb.ErrReadOnlyReplica) {
		return r.forwardCypherQuery(ctx, CypherQueryRequest{Query: query})
	}

	return nil, err
}

// QueryWithParams executes a parameterized Cypher query with routing.
func (r *Router) QueryWithParams(ctx context.Context, query string, params map[string]any) (*graphdb.CypherResult, error) {
	result, err := r.db.CypherWithParams(ctx, query, params)
	if err == nil {
		return result, nil
	}

	if errors.Is(err, graphdb.ErrReadOnlyReplica) {
		return r.forwardCypherQuery(ctx, CypherQueryRequest{Query: query, Params: forwardParams(params)})
	}

	return nil, err
}

// forwardParams prepares parameters for JSON: encoding/json writes the float
// 5.0 as "5", which the leader would then store as an integer.
func forwardParams(params map[string]any) map[string]any {
	out := make(map[string]any, len(params))
	for k, v := range params {
		out[k] = forwardParam(v)
	}
	return out
}

func forwardParam(v any) any {
	switch x := v.(type) {
	case float64:
		if x == math.Trunc(x) && !math.IsInf(x, 0) {
			s := strconv.FormatFloat(x, 'g', -1, 64)
			if !strings.ContainsAny(s, ".e") {
				s += ".0"
			}
			return json.Number(s)
		}
	case map[string]any:
		return forwardParams(x)
	case []any:
		out := make([]any, len(x))
		for i := range x {
			out[i] = forwardParam(x[i])
		}
		return out
	}
	return v
}

// ---------------------------------------------------------------------------
// Write operation routing
// ---------------------------------------------------------------------------

// writeOpRequest is the JSON payload for forwarded write operations.
type writeOpRequest struct {
	Op        string           `json:"op"`
	ID        uint64           `json:"id,omitempty"`
	From      uint64           `json:"from,omitempty"`
	To        uint64           `json:"to,omitempty"`
	Label     string           `json:"label,omitempty"`
	Labels    []string         `json:"labels,omitempty"`
	Props     map[string]any   `json:"props,omitempty"`
	Nodes     []map[string]any `json:"nodes,omitempty"`
	PropName  string           `json:"prop_name,omitempty"`
	PropNames []string         `json:"prop_names,omitempty"`
	// Durability is the client's requested write durability ("majority",
	// "async", "" = cluster default), carried to the leader.
	Durability string `json:"durability,omitempty"`
}

// writeOpResponse is the JSON response from forwarded write operations.
type writeOpResponse struct {
	ID    uint64   `json:"id,omitempty"`
	IDs   []uint64 `json:"ids,omitempty"`
	Index uint64   `json:"index,omitempty"` // Raft index of the write
	Error string   `json:"error,omitempty"`
}

// RouterWriter is a write API bound to a request context: writes run
// locally on the leader, or are forwarded (with the context's durability)
// when this node is a follower.
type RouterWriter struct {
	r   *Router
	ctx context.Context
}

var _ graphdb.WriteAPI = RouterWriter{}

// WriterFor returns a write API bound to ctx (see graphdb.WithWriteDurability).
func (r *Router) WriterFor(ctx context.Context) graphdb.WriteAPI {
	return RouterWriter{r: r, ctx: ctx}
}

func (w RouterWriter) local() graphdb.Writer { return w.r.db.Writer(w.ctx) }

func (w RouterWriter) forward(req writeOpRequest) (*writeOpResponse, error) {
	addr, err := w.r.leaderAddr()
	if err != nil {
		return nil, err
	}
	if d := durabilityName(w.ctx); d != "" {
		req.Durability = d
	}
	body, _ := json.Marshal(req)
	resp, err := w.r.postJSON(addr+"/api/write", body)
	if err == nil && resp.Index > 0 {
		if wi := graphdb.WriteIndexFrom(w.ctx); wi != nil {
			wi.Observe(resp.Index)
		}
	}
	return resp, err
}

func durabilityName(ctx context.Context) string {
	if d := graphdb.DurabilityFrom(ctx); d != graphdb.DurabilityDefault {
		return d.String()
	}
	return ""
}

func (w RouterWriter) AddNode(props graphdb.Props) (graphdb.NodeID, error) {
	id, err := w.local().AddNode(props)
	if errors.Is(err, graphdb.ErrReadOnlyReplica) {
		resp, err := w.forward(writeOpRequest{Op: "AddNode", Props: props})
		if err != nil {
			return 0, err
		}
		return graphdb.NodeID(resp.ID), nil
	}
	return id, err
}

func (w RouterWriter) AddEdge(from, to graphdb.NodeID, label string, props graphdb.Props) (graphdb.EdgeID, error) {
	id, err := w.local().AddEdge(from, to, label, props)
	if errors.Is(err, graphdb.ErrReadOnlyReplica) {
		resp, err := w.forward(writeOpRequest{Op: "AddEdge", From: uint64(from), To: uint64(to), Label: label, Props: props})
		if err != nil {
			return 0, err
		}
		return graphdb.EdgeID(resp.ID), nil
	}
	return id, err
}

func (w RouterWriter) DeleteNode(id graphdb.NodeID) error {
	err := w.local().DeleteNode(id)
	if errors.Is(err, graphdb.ErrReadOnlyReplica) {
		_, err = w.forward(writeOpRequest{Op: "DeleteNode", ID: uint64(id)})
	}
	return err
}

func (w RouterWriter) DeleteEdge(id graphdb.EdgeID) error {
	err := w.local().DeleteEdge(id)
	if errors.Is(err, graphdb.ErrReadOnlyReplica) {
		_, err = w.forward(writeOpRequest{Op: "DeleteEdge", ID: uint64(id)})
	}
	return err
}

func (w RouterWriter) UpdateNode(id graphdb.NodeID, props graphdb.Props) error {
	err := w.local().UpdateNode(id, props)
	if errors.Is(err, graphdb.ErrReadOnlyReplica) {
		_, err = w.forward(writeOpRequest{Op: "UpdateNode", ID: uint64(id), Props: props})
	}
	return err
}

func (w RouterWriter) UpdateEdge(id graphdb.EdgeID, props graphdb.Props) error {
	err := w.local().UpdateEdge(id, props)
	if errors.Is(err, graphdb.ErrReadOnlyReplica) {
		_, err = w.forward(writeOpRequest{Op: "UpdateEdge", ID: uint64(id), Props: props})
	}
	return err
}

// AddNode routes an AddNode operation (cluster default durability).
func (r *Router) AddNode(props graphdb.Props) (graphdb.NodeID, error) {
	return r.WriterFor(context.Background()).AddNode(props)
}

// AddEdge routes an AddEdge operation.
func (r *Router) AddEdge(from, to graphdb.NodeID, label string, props graphdb.Props) (graphdb.EdgeID, error) {
	return r.WriterFor(context.Background()).AddEdge(from, to, label, props)
}

// DeleteNode routes a DeleteNode operation.
func (r *Router) DeleteNode(id graphdb.NodeID) error {
	return r.WriterFor(context.Background()).DeleteNode(id)
}

// DeleteEdge routes a DeleteEdge operation.
func (r *Router) DeleteEdge(id graphdb.EdgeID) error {
	return r.WriterFor(context.Background()).DeleteEdge(id)
}

// UpdateNode routes an UpdateNode operation.
func (r *Router) UpdateNode(id graphdb.NodeID, props graphdb.Props) error {
	return r.WriterFor(context.Background()).UpdateNode(id, props)
}

// UpdateEdge routes an UpdateEdge operation.
func (r *Router) UpdateEdge(id graphdb.EdgeID, props graphdb.Props) error {
	return r.WriterFor(context.Background()).UpdateEdge(id, props)
}

// ---------------------------------------------------------------------------
// Index operations routing
// ---------------------------------------------------------------------------

// CreateIndex routes a CreateIndex operation.
func (r *Router) CreateIndex(propName string) error {
	err := r.db.CreateIndex(propName)
	if errors.Is(err, graphdb.ErrReadOnlyReplica) {
		return r.forwardIndexOp("CreateIndex", propName)
	}
	return err
}

// DropIndex routes a DropIndex operation.
func (r *Router) DropIndex(propName string) error {
	err := r.db.DropIndex(propName)
	if errors.Is(err, graphdb.ErrReadOnlyReplica) {
		return r.forwardIndexOp("DropIndex", propName)
	}
	return err
}

// ReIndex routes a ReIndex operation.
func (r *Router) ReIndex(propName string) error {
	err := r.db.ReIndex(propName)
	if errors.Is(err, graphdb.ErrReadOnlyReplica) {
		return r.forwardIndexOp("ReIndex", propName)
	}
	return err
}

// ---------------------------------------------------------------------------
// Read operations — always local
// ---------------------------------------------------------------------------

// GetNode reads a node locally (works on any replica).
func (r *Router) GetNode(id graphdb.NodeID) (*graphdb.Node, error) {
	return r.db.GetNode(id)
}

// GetEdge reads an edge locally (works on any replica).
func (r *Router) GetEdge(id graphdb.EdgeID) (*graphdb.Edge, error) {
	return r.db.GetEdge(id)
}

// OutEdges reads outgoing edges locally.
func (r *Router) OutEdges(id graphdb.NodeID) ([]*graphdb.Edge, error) {
	return r.db.OutEdges(id)
}

// InEdges reads incoming edges locally.
func (r *Router) InEdges(id graphdb.NodeID) ([]*graphdb.Edge, error) {
	return r.db.InEdges(id)
}

// ---------------------------------------------------------------------------
// Forwarding helpers
// ---------------------------------------------------------------------------

func (r *Router) leaderAddr() (string, error) {
	addr := r.LeaderHTTPAddr()
	if addr != "" {
		return addr, nil
	}
	return "", ErrNoLeader
}

func (r *Router) forwardCypherQuery(ctx context.Context, req CypherQueryRequest) (*graphdb.CypherResult, error) {
	addr, err := r.leaderAddr()
	if err != nil {
		return nil, err
	}

	body, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("router: marshal query: %w", err)
	}

	url := fmt.Sprintf("%s/api/cypher", addr)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("router: create request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("X-Forwarded-By", "graphdb-router")
	if d := durabilityName(ctx); d != "" {
		httpReq.Header.Set("X-Graphdb-Write-Durability", d)
	}
	// The leader executes it; it must not bounce the query back.
	httpReq.Header.Set("X-Graphdb-Read-Consistency", "stale")

	r.authorize(httpReq)
	resp, err := r.httpClient.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrForwardFailed, err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("router: read response: %w", err)
	}

	var cypherResp CypherQueryResponse
	if err := json.Unmarshal(respBody, &cypherResp); err != nil {
		return nil, fmt.Errorf("router: unmarshal response: %w", err)
	}

	if cypherResp.Error != "" {
		return nil, fmt.Errorf("router: leader error: %s", cypherResp.Error)
	}
	if v := resp.Header.Get("X-Graphdb-Index"); v != "" {
		if idx, err := strconv.ParseUint(v, 10, 64); err == nil {
			if wi := graphdb.WriteIndexFrom(ctx); wi != nil {
				wi.Observe(idx)
			}
		}
	}

	return &graphdb.CypherResult{
		Columns: cypherResp.Columns,
		Rows:    cypherResp.Rows,
	}, nil
}

func (r *Router) forwardIndexOp(op, propName string) error {
	addr, err := r.leaderAddr()
	if err != nil {
		return err
	}

	body, _ := json.Marshal(writeOpRequest{Op: op, PropName: propName})
	_, err = r.postJSON(addr+"/api/write", body)
	return err
}

func (r *Router) authorize(req *http.Request) {
	if r.nodeToken != "" {
		req.Header.Set("Authorization", "Bearer "+r.nodeToken)
	}
}

func (r *Router) postJSON(url string, body []byte) (*writeOpResponse, error) {
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("router: create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	r.authorize(req)
	resp, err := r.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrForwardFailed, err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("router: read response: %w", err)
	}

	var writeResp writeOpResponse
	if err := json.Unmarshal(respBody, &writeResp); err != nil {
		return nil, fmt.Errorf("router: unmarshal response: %w", err)
	}

	if writeResp.Error != "" {
		return nil, fmt.Errorf("router: leader error: %s", writeResp.Error)
	}

	return &writeResp, nil
}
