package runtimeutil

import (
	"runtime"
	"runtime/debug"
	"testing"
	"time"
)

func TestHeadroomPercent(t *testing.T) {
	const mb = 1 << 20
	for _, c := range []struct {
		percent        int
		headroom, live uint64
		want           int
	}{
		{800, 256 * mb, 0, 800},
		{800, 256 * mb, 10 * mb, 800},   // small heap: the percentage decides
		{800, 256 * mb, 64 * mb, 400},   // the headroom decides
		{800, 256 * mb, 4000 * mb, 100}, // never below the Go default
		{50, 256 * mb, 4000 * mb, 50},   // an explicit low value is kept
	} {
		if got := headroomPercent(c.percent, c.headroom, c.live); got != c.want {
			t.Errorf("headroomPercent(%d, %d, %d) = %d, want %d", c.percent, c.headroom, c.live, got, c.want)
		}
	}
}

var ballast []byte

func TestLimitGCHeadroom(t *testing.T) {
	before := debug.SetGCPercent(100)
	defer debug.SetGCPercent(before)
	stop := LimitGCHeadroom(800, 64<<20)
	defer stop()
	ballast = make([]byte, 64<<20)
	defer func() { ballast = nil }()

	deadline := time.Now().Add(5 * time.Second)
	for {
		runtime.GC()
		time.Sleep(10 * time.Millisecond)
		got := debug.SetGCPercent(100)
		debug.SetGCPercent(got)
		if got < 150 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("GC percentage is still %d with a 64 MB live heap and 64 MB headroom", got)
		}
	}
}
