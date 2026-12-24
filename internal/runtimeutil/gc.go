package runtimeutil

import (
	"runtime"
	"runtime/debug"
	"runtime/metrics"
)

// LimitGCHeadroom sets the GC target like debug.SetGCPercent(percent), but
// lets the heap grow by at most headroom bytes before the next collection
// (never less than by 100%, the Go default).
//
// A high percentage makes collections rare, which is good for tail latency.
// Alone it also multiplies memory use: with 800% a live heap of 70 MB grows to
// 630 MB. A fixed headroom keeps collections rare for small heaps without that.
//
// The percentage is adjusted after every collection. The returned function
// stops that.
func LimitGCHeadroom(percent int, headroom uint64) (stop func()) {
	debug.SetGCPercent(headroomPercent(percent, headroom, liveHeap()))

	cycle := make(chan struct{}, 1)
	done := make(chan struct{})
	watchGC(cycle, done)
	go func() {
		current := 0
		for {
			select {
			case <-done:
				return
			case <-cycle:
			}
			// SetGCPercent stops the world for a moment: skip small changes.
			next := headroomPercent(percent, headroom, liveHeap())
			if diff := next - current; diff > current/10 || -diff > current/10 {
				debug.SetGCPercent(next)
				current = next
			}
		}
	}()
	return func() { close(done) }
}

// headroomPercent returns the GC percentage that allows headroom bytes on top
// of live, between 100 and percent.
func headroomPercent(percent int, headroom, live uint64) int {
	if percent <= 100 || live == 0 || headroom/live >= uint64(percent) {
		return percent
	}
	return min(percent, max(100, int(headroom*100/live)))
}

func liveHeap() uint64 {
	s := []metrics.Sample{{Name: "/gc/heap/live:bytes"}}
	metrics.Read(s)
	if s[0].Value.Kind() != metrics.KindUint64 {
		return 0
	}
	return s[0].Value.Uint64()
}

type gcSentinel struct{ _ [16]byte }

// watchGC sends on cycle after every collection: the finalizer of an
// unreachable object runs then, and arms the next one.
func watchGC(cycle chan<- struct{}, done <-chan struct{}) {
	runtime.SetFinalizer(&gcSentinel{}, func(*gcSentinel) {
		select {
		case <-done:
			return
		default:
		}
		select {
		case cycle <- struct{}{}:
		default:
		}
		watchGC(cycle, done)
	})
}
