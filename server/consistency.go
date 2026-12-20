package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"

	graphdb "github.com/mstrYoda/goraphdb"
)

// ---------------------------------------------------------------------------
// Request options for Raft replication mode (design 0001 §6.1, §8)
//
// Headers understood on every request:
//
//	X-Graphdb-Write-Durability   majority | async        (writes)
//	X-Graphdb-Read-Consistency   leader | read-your-writes | stale (reads)
//	X-Graphdb-Min-Index          Raft index the read must reflect
//	                             (read-your-writes)
//
// Responses to writes carry X-Graphdb-Index: the Raft log index of the
// request's last write. A client in read-your-writes mode sends the highest
// index it has seen as X-Graphdb-Min-Index; the serving node waits until it
// has applied that index.
// ---------------------------------------------------------------------------

const (
	HeaderWriteDurability = "X-Graphdb-Write-Durability"
	HeaderReadConsistency = "X-Graphdb-Read-Consistency"
	HeaderMinIndex        = "X-Graphdb-Min-Index"
	HeaderIndex           = "X-Graphdb-Index"
	HeaderIncludeGraph    = "X-Graphdb-Include-Graph"
	headerProxied         = "X-Graphdb-Proxied"
)

// Read consistency modes.
const (
	ReadLeader         = "leader"
	ReadYourWrites     = "read-your-writes"
	ReadStale          = "stale"
	defaultConsistency = ReadLeader
)

// ParseReadConsistency validates a read consistency mode ("" = default).
func ParseReadConsistency(s string) (string, error) {
	switch s {
	case "":
		return "", nil
	case ReadLeader, ReadYourWrites, ReadStale:
		return s, nil
	}
	return "", fmt.Errorf("unknown read consistency %q (want leader, read-your-writes or stale)", s)
}

// readConsistencyProvider is implemented by the Raft-mode cluster manager.
type readConsistencyProvider interface {
	ReplicationMode() string
	ReadBarrier(ctx context.Context) error
	WaitApplied(ctx context.Context, index uint64) error
}

// leaderLocator is implemented by the cluster router.
type leaderLocator interface {
	LeaderHTTPAddr() string
}

// SetReadConsistency sets the default read consistency for requests that do
// not send X-Graphdb-Read-Consistency (Raft mode only; default "leader").
func (s *Server) SetReadConsistency(mode string) error {
	m, err := ParseReadConsistency(mode)
	if err != nil {
		return err
	}
	s.readConsistency = m
	return nil
}

func (s *Server) raftConsistency() readConsistencyProvider {
	if rc, ok := s.cluster.(readConsistencyProvider); ok && rc.ReplicationMode() == "raft" {
		return rc
	}
	return nil
}

// consistentRead reports whether a request reads replicated data and is
// therefore subject to the read consistency mode. Cypher requests may also
// write; they are routed like reads (to the leader in "leader" mode).
func consistentRead(r *http.Request) bool {
	p := r.URL.Path
	switch {
	case strings.HasPrefix(p, "/api/cypher"):
		return r.Method == http.MethodPost
	case r.Method != http.MethodGet:
		return false
	case p == "/api/stats", p == "/api/indexes", p == "/api/constraints",
		strings.HasPrefix(p, "/api/nodes"), strings.HasPrefix(p, "/api/edges"):
		return true
	}
	return false
}

// indexWriter adds X-Graphdb-Index to the response once the handler wrote.
type indexWriter struct {
	http.ResponseWriter
	wi          *graphdb.WriteIndex
	wroteHeader bool
}

func (w *indexWriter) WriteHeader(code int) {
	if !w.wroteHeader {
		w.wroteHeader = true
		if i := w.wi.Get(); i > 0 {
			w.Header().Set(HeaderIndex, strconv.FormatUint(i, 10))
		}
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *indexWriter) Write(b []byte) (int, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(b)
}

func (w *indexWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (w *indexWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// withRequestOptions attaches write durability and a write-index collector
// to the request context, and applies the read consistency mode. It returns
// false if it already answered the request (error or proxied to the leader).
func (s *Server) withRequestOptions(w http.ResponseWriter, r *http.Request) (http.ResponseWriter, *http.Request, bool) {
	rc := s.raftConsistency()
	// Standalone fast path: no routing/consistency context values or response
	// writer wrapper are needed when the request carries no Raft headers.
	if rc == nil && s.router == nil && s.cluster == nil &&
		r.Header.Get(HeaderWriteDurability) == "" &&
		r.Header.Get(HeaderReadConsistency) == "" &&
		r.Header.Get(HeaderMinIndex) == "" {
		return w, r, true
	}
	d, err := graphdb.ParseWriteDurability(r.Header.Get(HeaderWriteDurability))
	if err != nil {
		writeError(w, 400, err.Error())
		return w, r, false
	}
	wi := &graphdb.WriteIndex{}
	ctx := graphdb.WithWriteIndex(graphdb.WithWriteDurability(r.Context(), d), wi)
	r = r.WithContext(ctx)
	w = &indexWriter{ResponseWriter: w, wi: wi}

	if rc == nil || !consistentRead(r) {
		return w, r, true
	}
	mode, err := ParseReadConsistency(r.Header.Get(HeaderReadConsistency))
	if err != nil {
		writeError(w, 400, err.Error())
		return w, r, false
	}
	if mode == "" {
		mode = s.readConsistency
	}
	if mode == "" {
		mode = defaultConsistency
	}

	switch mode {
	case ReadLeader:
		err := rc.ReadBarrier(ctx)
		if errors.Is(err, graphdb.ErrReadOnlyReplica) && r.Header.Get(headerProxied) == "" {
			s.proxyToLeader(w, r)
			return w, r, false
		}
		if err != nil {
			writeError(w, 503, "linearizable read unavailable: "+err.Error())
			return w, r, false
		}
	case ReadYourWrites:
		if v := r.Header.Get(HeaderMinIndex); v != "" {
			idx, err := strconv.ParseUint(v, 10, 64)
			if err != nil {
				writeError(w, 400, "invalid "+HeaderMinIndex)
				return w, r, false
			}
			if err := rc.WaitApplied(ctx, idx); err != nil {
				writeError(w, 503, err.Error())
				return w, r, false
			}
		}
	}
	return w, r, true
}

// proxyToLeader forwards the whole request to the leader's HTTP API.
func (s *Server) proxyToLeader(w http.ResponseWriter, r *http.Request) {
	ll, ok := s.router.(leaderLocator)
	addr := ""
	if ok {
		addr = ll.LeaderHTTPAddr()
	}
	if addr == "" {
		writeError(w, 503, "no leader known for a linearizable read; retry, or use X-Graphdb-Read-Consistency: stale")
		return
	}
	target, err := url.Parse(addr)
	if err != nil {
		writeError(w, 500, "bad leader address: "+err.Error())
		return
	}
	p := httputil.NewSingleHostReverseProxy(target)
	p.ErrorHandler = func(w http.ResponseWriter, _ *http.Request, err error) {
		writeError(w, 503, "proxy to leader failed: "+err.Error())
	}
	r.Header.Set(headerProxied, "1")
	p.ServeHTTP(w, r)
}
