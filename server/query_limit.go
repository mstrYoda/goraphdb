package server

import (
	"errors"
	"net/http"
	"runtime"
	"slices"
	"sync/atomic"
	"time"

	graphdb "github.com/mstrYoda/goraphdb"
)

// Read limit
//
// Each running read needs memory and CPU, a large search up to eight cores.
// Beyond a few per core, more reads at once do not finish more work; they only
// take more memory. Further ones therefore wait for a slot, first come first
// served, and are refused with 503 if none gets free in time. A refused query
// has not started, so it is safe to send it again.
//
// Reads that are usually quick have a second set of slots, for when others take
// all of the first. Without it a lookup would wait behind long searches.
//
// Writes need no slot. They mostly wait for the disk, and many that wait
// together share one sync, so a limit here would slow them down. The write
// queue of the database limits them (Options.WriteQueueSize).
//
// A slot is needed to execute, not to send the answer: a slow client does not
// hold one. Requests other than queries need none, so that a busy server can
// still be observed and queries on it stopped.

// errBusy is the answer to a read that waited too long for a slot.
var errBusy = errors.New("the server is busy: too many queries are running, try again later")

// quickRead is the median duration up to which a statement counts as quick.
const quickRead = 10 * time.Millisecond

type queryLimit struct {
	slots   chan struct{} // nil = no limit
	quick   chan struct{} // for reads that are usually quick
	wait    time.Duration
	waiting atomic.Int64
	refused atomic.Uint64
}

// DefaultMaxReads returns the default for SetReadLimit.
func DefaultMaxReads() int { return max(16, 2*runtime.GOMAXPROCS(0)) }

// SetReadLimit lets at most n Cypher reads execute at once, and n more that are
// usually quick (0 = no limit). Others wait up to wait for their turn. Call it before serving requests.
func (s *Server) SetReadLimit(n int, wait time.Duration) error {
	if n < 0 || wait < 0 {
		return errors.New("the read limit and the time to wait must not be negative")
	}
	s.limit.slots, s.limit.quick, s.limit.wait = nil, nil, wait
	if n > 0 {
		s.limit.slots, s.limit.quick = make(chan struct{}, n), make(chan struct{}, n)
	}
	return nil
}

// begin waits for a slot to execute the queries, unless one of them writes. It
// fails if none gets free in time, or if the request ends or an administrator
// stops the query meanwhile.
func (q *runningQuery) begin(db *graphdb.DB, queries ...string) error {
	l := q.limit
	if q.unlimited = l.slots == nil || slices.ContainsFunc(queries, db.IsWriteQuery); q.unlimited {
		return nil
	}
	select {
	case l.slots <- struct{}{}:
		q.slot = l.slots
		return nil
	default:
	}
	var quick chan struct{} // nil: never ready
	if len(queries) == 1 {
		if d, ok := db.TypicalQueryTime(queries[0]); ok && d <= quickRead {
			quick = l.quick
		}
	}
	select {
	case quick <- struct{}{}:
		q.slot = quick
		return nil
	default:
	}
	q.waiting.Store(true)
	l.waiting.Add(1)
	defer func() {
		l.waiting.Add(-1)
		q.waiting.Store(false)
	}()
	t := time.NewTimer(l.wait)
	defer t.Stop()
	select {
	case l.slots <- struct{}{}:
		q.slot = l.slots
		return nil
	case quick <- struct{}{}:
		q.slot = quick
		return nil
	case <-q.Done():
		return q.explain(q.Err())
	case <-t.C:
		l.refused.Add(1)
		return errBusy
	}
}

// pause gives the slot back while the answer is sent.
func (q *runningQuery) pause() {
	if q.slot != nil {
		<-q.slot
		q.slot = nil
	}
}

// resume takes a slot again if one is free. It never waits: part of the answer
// is sent, so the query can no longer be refused, and a stream holds a read
// transaction, which keeps the file from reusing its old pages.
func (q *runningQuery) resume() {
	if q.slot != nil || q.unlimited {
		return
	}
	select {
	case q.limit.slots <- struct{}{}:
		q.slot = q.limit.slots
	default:
	}
}

// answer returns w for the answer of q: the first write gives the slot back.
func (q *runningQuery) answer(w http.ResponseWriter) http.ResponseWriter {
	q.out = answerWriter{w, q}
	return &q.out
}

type answerWriter struct {
	http.ResponseWriter
	q *runningQuery
}

func (w *answerWriter) WriteHeader(code int) {
	w.q.pause()
	w.ResponseWriter.WriteHeader(code)
}

func (w *answerWriter) Write(b []byte) (int, error) {
	w.q.pause()
	return w.ResponseWriter.Write(b)
}

func (w *answerWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
