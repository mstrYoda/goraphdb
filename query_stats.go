package graphdb

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

// ---------------------------------------------------------------------------
// Query statistics
//
// Statements that differ only in their literals share one entry, their
// "shape": MATCH (n {id: 7}) and MATCH (n {id: 8}) are both
// MATCH (n {id: ?}). The entry hangs on the cached plan, so recording a query
// needs no lookup.
// ---------------------------------------------------------------------------

const (
	maxQueryShapes   = 1000
	maxShapeLen      = 1000
	statStripes      = 8 // power of two
	statTouchSeconds = 1
)

// QueryKind tells reads from writes.
type QueryKind string

const (
	QueryRead  QueryKind = "read"
	QueryWrite QueryKind = "write"
)

type queryStat struct {
	shape    string
	kind     QueryKind
	detached atomic.Bool  // evicted or reset; records go to a new entry
	lastSeen atomic.Int64 // unix seconds
	maxUs    atomic.Int64
	stripes  [statStripes]struct {
		sum, rows, errs atomic.Int64
		counts          [histBuckets]atomic.Uint32
		_               [64]byte
	}
}

// QueryStat is what the database knows about one query shape.
type QueryStat struct {
	Query    string    `json:"query"`
	Kind     QueryKind `json:"kind"`
	Calls    uint64    `json:"calls"`
	Errors   uint64    `json:"errors"`
	Rows     uint64    `json:"rows"`
	TotalMs  float64   `json:"total_ms"`
	MeanMs   float64   `json:"mean_ms"`
	P50Ms    float64   `json:"p50_ms"`
	P95Ms    float64   `json:"p95_ms"`
	P99Ms    float64   `json:"p99_ms"`
	MaxMs    float64   `json:"max_ms"`
	LastSeen time.Time `json:"last_seen"`
}

func (q *queryStat) export() QueryStat {
	var h HistogramSnapshot
	out := QueryStat{Query: q.shape, Kind: q.kind, LastSeen: time.Unix(q.lastSeen.Load(), 0)}
	for i := range q.stripes {
		s := &q.stripes[i]
		h.SumUs += s.sum.Load()
		out.Rows += uint64(s.rows.Load())
		out.Errors += uint64(s.errs.Load())
		for b := range s.counts {
			n := uint64(s.counts[b].Load())
			h.counts[b] += n
			h.Count += n
		}
	}
	out.Calls, out.TotalMs, out.MeanMs = h.Count, float64(h.SumUs)/1000, h.MeanMs()
	out.MaxMs = float64(q.maxUs.Load()) / 1000
	// Interpolation inside a bucket must not exceed what was measured.
	out.P50Ms, out.P95Ms, out.P99Ms = min(h.Quantile(.5), out.MaxMs), min(h.Quantile(.95), out.MaxMs), min(h.Quantile(.99), out.MaxMs)
	return out
}

type queryStats struct {
	mu    sync.RWMutex
	m     map[string]*queryStat
	since time.Time
}

func newQueryStats() *queryStats {
	return &queryStats{m: make(map[string]*queryStat), since: time.Now()}
}

func (qs *queryStats) entry(shape string, kind QueryKind) *queryStat {
	qs.mu.RLock()
	st := qs.m[shape]
	qs.mu.RUnlock()
	if st != nil {
		return st
	}
	qs.mu.Lock()
	defer qs.mu.Unlock()
	if st = qs.m[shape]; st != nil {
		return st
	}
	if len(qs.m) >= maxQueryShapes {
		qs.evict()
	}
	st = &queryStat{shape: shape, kind: kind}
	st.lastSeen.Store(time.Now().Unix())
	qs.m[shape] = st
	return st
}

// evict drops the tenth of the entries that was not used for longest.
func (qs *queryStats) evict() {
	all := make([]*queryStat, 0, len(qs.m))
	for _, st := range qs.m {
		all = append(all, st)
	}
	slices.SortFunc(all, func(a, b *queryStat) int { return int(a.lastSeen.Load() - b.lastSeen.Load()) })
	for _, st := range all[:len(all)/10] {
		st.detached.Store(true)
		delete(qs.m, st.shape)
	}
}

func (qs *queryStats) reset() {
	qs.mu.Lock()
	defer qs.mu.Unlock()
	for _, st := range qs.m {
		st.detached.Store(true)
	}
	qs.m = make(map[string]*queryStat)
	qs.since = time.Now()
}

func (qs *queryStats) record(st *queryStat, now time.Time, d time.Duration, rows int, failed bool) {
	if st == nil {
		return
	}
	if st.detached.Load() {
		st = qs.entry(st.shape, st.kind)
	}
	us := d.Microseconds()
	s := &st.stripes[stripe()&(statStripes-1)]
	s.sum.Add(us)
	s.counts[histBucket(us)].Add(1)
	if rows > 0 {
		s.rows.Add(int64(rows))
	}
	if failed {
		s.errs.Add(1)
	}
	if sec := now.Unix(); sec-st.lastSeen.Load() >= statTouchSeconds {
		st.lastSeen.Store(sec)
	}
	raiseMax(&st.maxUs, us)
}

func raiseMax(a *atomic.Int64, v int64) {
	for cur := a.Load(); v > cur; cur = a.Load() {
		if a.CompareAndSwap(cur, v) {
			return
		}
	}
}

// QueryStats returns the statistics per query shape, those that took the most
// time in total first, and since when they are collected.
func (db *DB) QueryStats() ([]QueryStat, time.Time) {
	db.qstats.mu.RLock()
	since := db.qstats.since
	all := make([]*queryStat, 0, len(db.qstats.m))
	for _, st := range db.qstats.m {
		all = append(all, st)
	}
	db.qstats.mu.RUnlock()
	out := make([]QueryStat, 0, len(all))
	for _, st := range all {
		if e := st.export(); e.Calls > 0 {
			out = append(out, e)
		}
	}
	slices.SortFunc(out, func(a, b QueryStat) int {
		switch {
		case a.TotalMs > b.TotalMs:
			return -1
		case a.TotalMs < b.TotalMs:
			return 1
		}
		return strings.Compare(a.Query, b.Query)
	})
	return out, since
}

// ResetQueryStats forgets the statistics per query shape.
func (db *DB) ResetQueryStats() { db.qstats.reset() }

// queryShape replaces literals with ? and collapses white space. A list of
// literals becomes [?], so vectors and IN lists of any length share a shape.
func queryShape(input string, tokens []Token) string {
	b := make([]byte, 0, min(len(input), maxShapeLen)+8)
	cut := false
	for i := 0; i < len(tokens); i++ {
		t := tokens[i]
		if cut = len(b) >= maxShapeLen && t.Kind != tokEOF; cut {
			break
		}
		if t.Kind == tokEOF {
			break
		}
		last := i
		if t.Kind == tokLBracket {
			if end := literalList(tokens, i); end > 0 {
				last = end
			}
		}
		end := len(input)
		if last+1 < len(tokens) && tokens[last+1].Kind != tokEOF {
			end = tokens[last+1].Pos
		}
		raw := input[t.Pos:end]
		text := strings.TrimRight(raw, " \t\r\n")
		switch {
		case last > i:
			b = append(b, "[?]"...)
		case literal(t.Kind):
			b = append(b, '?')
		default:
			b = append(b, text...)
		}
		if len(raw) > len(text) || t.Kind == tokComma {
			b = append(b, ' ')
		}
		i = last
	}
	s := strings.TrimSpace(string(b))
	if len(s) > maxShapeLen || cut {
		s = cutUTF8(s, maxShapeLen) + "…"
	}
	return s
}

func literal(k TokenKind) bool { return k == tokString || k == tokInt || k == tokFloat }

// literalList returns the index of the ] that closes the list opened by token
// i if the list holds only literals, else 0.
func literalList(tokens []Token, i int) int {
	some := false
	for i++; i < len(tokens); i++ {
		switch k := tokens[i].Kind; {
		case literal(k):
			some = true
		case k == tokComma, k == tokDash:
		case k == tokRBracket && some:
			return i
		default:
			return 0
		}
	}
	return 0
}

func cutUTF8(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// ---------------------------------------------------------------------------
// Recording
// ---------------------------------------------------------------------------

type callerKey struct{}

// Caller identifies who runs a query, for the slow query log.
type Caller struct {
	Name    string // user or token name
	TraceID string // W3C trace id of the request, if any
}

// WithCaller returns a context whose slow queries are logged with c.
func WithCaller(ctx context.Context, c Caller) context.Context {
	return context.WithValue(ctx, callerKey{}, c)
}

// observeQuery records one finished statement in all statistics.
func (db *DB) observeQuery(ctx context.Context, query string, parsed *parsedCypher, start time.Time, rows int, err error) {
	if errors.Is(err, ErrReadOnlyReplica) || errors.Is(err, ErrWriteNotAllowed) {
		return // did not run here
	}
	now := time.Now()
	d := now.Sub(start)
	kind := parsed.kind
	db.metrics.recordQuery(kind, d, err != nil)
	db.qstats.record(parsed.stat, now, d, rows, err != nil)
	if t := db.slowThreshold.Load(); t > 0 && int64(d) >= t {
		db.recordSlowQuery(ctx, query, kind, now, d, rows, err)
	}
}
