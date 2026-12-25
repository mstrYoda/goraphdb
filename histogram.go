package graphdb

import (
	"fmt"
	"io"
	"math/bits"
	"math/rand/v2"
	"sync/atomic"
	"time"
)

// ---------------------------------------------------------------------------
// Latency histogram
//
// Recording must cost next to nothing: every query does it. A sample is two
// atomic additions, on one of several copies ("stripes") so that cores rarely
// share a cache line. Buckets grow by a quarter of a power of two, so a
// quantile read from them is off by at most about 12%.
// ---------------------------------------------------------------------------

const (
	histStripes  = 16 // power of two
	histMaxExp   = 27
	histBuckets  = (histMaxExp - 1) * 4 // up to 2^27 µs (134 s); longer ones count in the last
	histPromFrom = 4                    // first exported bound: 2^4 µs
)

type histogram struct {
	stripes [histStripes]struct {
		sum    atomic.Int64 // µs
		counts [histBuckets]atomic.Uint64
		_      [64]byte
	}
}

func histBucket(us int64) int {
	if us < 4 {
		return int(max(us, 0))
	}
	exp := bits.Len64(uint64(us)) - 1
	if exp >= histMaxExp {
		return histBuckets - 1
	}
	return (exp-1)*4 + int(us>>(exp-2))&3
}

// histLower returns the lowest value (µs) of bucket i.
func histLower(i int) float64 {
	if i < 4 {
		return float64(i)
	}
	return float64((4 + int64(i&3)) << (i/4 - 1))
}

func stripe() uint32 { return rand.Uint32() & (histStripes - 1) }

// Counter is a counter that many goroutines increase at once.
type Counter struct {
	stripes [histStripes]struct {
		n atomic.Uint64
		_ [56]byte
	}
}

// Add increases the counter.
func (c *Counter) Add(n uint64) { c.stripes[stripe()].n.Add(n) }

// Load returns the current value.
func (c *Counter) Load() (n uint64) {
	for i := range c.stripes {
		n += c.stripes[i].n.Load()
	}
	return n
}

func (h *histogram) observe(d time.Duration) {
	us := d.Microseconds()
	s := &h.stripes[stripe()]
	s.sum.Add(us)
	s.counts[histBucket(us)].Add(1)
}

// HistogramSnapshot is a copy of a latency histogram. Subtract an older copy
// to get the samples in between.
type HistogramSnapshot struct {
	Count  uint64
	SumUs  int64
	counts [histBuckets]uint64
}

func (h *histogram) snapshot() HistogramSnapshot {
	var out HistogramSnapshot
	for i := range h.stripes {
		s := &h.stripes[i]
		out.SumUs += s.sum.Load()
		for b := range s.counts {
			n := s.counts[b].Load()
			out.counts[b] += n
			out.Count += n
		}
	}
	return out
}

// Sub returns the samples recorded after old was taken.
func (s HistogramSnapshot) Sub(old HistogramSnapshot) HistogramSnapshot {
	s.Count -= old.Count
	s.SumUs -= old.SumUs
	for i := range s.counts {
		s.counts[i] -= old.counts[i]
	}
	return s
}

// Quantile returns the q-quantile (0..1) in milliseconds, 0 without samples.
func (s HistogramSnapshot) Quantile(q float64) float64 {
	if s.Count == 0 {
		return 0
	}
	rank := q * float64(s.Count)
	var seen float64
	for i, n := range s.counts {
		if n == 0 {
			continue
		}
		if seen+float64(n) >= rank {
			lo, hi := histLower(i), histLower(i+1)
			return (lo + (hi-lo)*(rank-seen)/float64(n)) / 1000
		}
		seen += float64(n)
	}
	return histLower(histBuckets) / 1000
}

// MeanMs returns the average in milliseconds.
func (s HistogramSnapshot) MeanMs() float64 {
	if s.Count == 0 {
		return 0
	}
	return float64(s.SumUs) / float64(s.Count) / 1000
}

// WritePrometheus writes the samples as one series of a histogram in seconds.
// labels is empty or like `kind="read"`. Write the HELP and TYPE lines first.
func (s HistogramSnapshot) WritePrometheus(w io.Writer, name, labels string) {
	sep, braces := "", ""
	if labels != "" {
		sep, braces = ",", "{"+labels+"}"
	}
	var cum uint64
	next := 0
	for exp := histPromFrom; exp < histMaxExp; exp++ {
		for ; next < (exp-1)*4; next++ {
			cum += s.counts[next]
		}
		fmt.Fprintf(w, "%s_bucket{%s%sle=\"%g\"} %d\n", name, labels, sep, float64(uint64(1)<<exp)/1e6, cum)
	}
	fmt.Fprintf(w, "%s_bucket{%s%sle=\"+Inf\"} %d\n", name, labels, sep, s.Count)
	fmt.Fprintf(w, "%s_sum%s %g\n%s_count%s %d\n", name, braces, float64(s.SumUs)/1e6, name, braces, s.Count)
}

// Histogram counts durations, cheaply and safely for concurrent use. The zero
// value is ready.
type Histogram = histogram

// Observe records one duration.
func (h *histogram) Observe(d time.Duration) { h.observe(d) }

// Snapshot returns a copy.
func (h *histogram) Snapshot() HistogramSnapshot { return h.snapshot() }
