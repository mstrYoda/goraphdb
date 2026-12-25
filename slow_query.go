package graphdb

import (
	"context"
	"sync"
	"time"
)

// SlowQueryEntry records a single slow query event.
type SlowQueryEntry struct {
	Query      string        `json:"query"`
	Duration   time.Duration `json:"-"`
	DurationMs float64       `json:"duration_ms"`
	Rows       int           `json:"rows"`
	Timestamp  time.Time     `json:"timestamp"`
	Kind       QueryKind     `json:"kind"`
	User       string        `json:"user,omitempty"`     // see WithCaller
	TraceID    string        `json:"trace_id,omitempty"` // see WithCaller
	Error      string        `json:"error,omitempty"`
}

// slowQueryLog is a bounded ring buffer of recent slow queries.
type slowQueryLog struct {
	mu      sync.Mutex
	entries []SlowQueryEntry
	pos     int
	cap     int
	total   int
}

func newSlowQueryLog(capacity int) *slowQueryLog {
	if capacity <= 0 {
		capacity = 100
	}
	return &slowQueryLog{
		entries: make([]SlowQueryEntry, 0, capacity),
		cap:     capacity,
	}
}

func (l *slowQueryLog) add(e SlowQueryEntry) {
	l.mu.Lock()
	if len(l.entries) < l.cap {
		l.entries = append(l.entries, e)
	} else {
		l.entries[l.pos] = e
	}
	l.pos = (l.pos + 1) % l.cap
	l.total++
	l.mu.Unlock()
}

// Recent returns up to the last N slow queries in reverse chronological order.
func (l *slowQueryLog) Recent(n int) []SlowQueryEntry {
	l.mu.Lock()
	defer l.mu.Unlock()

	size := len(l.entries)
	if n <= 0 || n > size {
		n = size
	}
	result := make([]SlowQueryEntry, n)
	for i := 0; i < n; i++ {
		idx := (l.pos - 1 - i + size) % size
		result[i] = l.entries[idx]
	}
	return result
}

// SetSlowQueryThreshold changes Options.SlowQueryThreshold while the database
// is running. 0 turns the slow query log off.
func (db *DB) SetSlowQueryThreshold(d time.Duration) { db.slowThreshold.Store(int64(max(d, 0))) }

// SlowQueryThreshold returns the current threshold (0 = off).
func (db *DB) SlowQueryThreshold() time.Duration { return time.Duration(db.slowThreshold.Load()) }

// recordSlowQuery adds a query to the slow query log.
func (db *DB) recordSlowQuery(ctx context.Context, query string, kind QueryKind, now time.Time, d time.Duration, rows int, err error) {
	db.metrics.SlowQueries.Add(1)
	e := SlowQueryEntry{
		Query:      truncateQuery(query, 500),
		Duration:   d,
		DurationMs: float64(d.Microseconds()) / 1000.0,
		Rows:       rows,
		Timestamp:  now,
		Kind:       kind,
	}
	if c, ok := ctx.Value(callerKey{}).(Caller); ok {
		e.User, e.TraceID = c.Name, c.TraceID
	}
	if err != nil {
		e.Error = truncateQuery(err.Error(), 300)
	}
	db.slowLog.add(e)

	attrs := []any{
		"query", truncateQuery(query, 200),
		"kind", string(kind),
		"duration_ms", e.DurationMs,
		"rows", rows,
	}
	if e.User != "" {
		attrs = append(attrs, "user", e.User)
	}
	if e.TraceID != "" {
		attrs = append(attrs, "trace_id", e.TraceID)
	}
	if e.Error != "" {
		attrs = append(attrs, "error", e.Error)
	}
	db.log.Warn("slow query detected", attrs...)
}

// SlowQueries returns the most recent slow queries (up to n).
func (db *DB) SlowQueries(n int) []SlowQueryEntry {
	if db.slowLog == nil {
		return nil
	}
	return db.slowLog.Recent(n)
}

// truncateQuery truncates a query string to maxLen for logging.
func truncateQuery(q string, maxLen int) string {
	if len(q) <= maxLen {
		return q
	}
	return cutUTF8(q, maxLen) + "..."
}
