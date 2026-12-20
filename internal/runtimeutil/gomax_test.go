package runtimeutil

import (
	"errors"
	"testing"
)

func TestParseCPUQuotaV2(t *testing.T) {
	tests := []struct {
		name    string
		content string
		want    int
		ok      bool
	}{
		{name: "integer quota", content: "400000 100000\n", want: 4, ok: true},
		{name: "single cpu", content: "100000 100000", want: 1, ok: true},
		{name: "fractional rounds up", content: "150000 100000", want: 2, ok: true},
		{name: "unlimited", content: "max 100000\n", want: 0, ok: false},
		{name: "zero quota", content: "0 100000", want: 0, ok: false},
		{name: "garbage", content: "not-a-cgroup-file", want: 0, ok: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := parseCPUQuota([]byte(tc.content))
			if ok != tc.ok || got != tc.want {
				t.Fatalf("parseCPUQuota(%q) = (%d, %v), want (%d, %v)", tc.content, got, ok, tc.want, tc.ok)
			}
		})
	}
}

func TestConfigureContainerCPU(t *testing.T) {
	files := map[string]string{
		"/sys/fs/cgroup/cpu.max": "400000 100000\n",
	}
	newEnv := func(envGOMAX string, envSet bool) *runtimeEnv {
		return &runtimeEnv{
			readFile: func(path string) ([]byte, error) {
				if v, ok := files[path]; ok {
					return []byte(v), nil
				}
				return nil, errors.New("not found")
			},
			lookupEnv: func(key string) (string, bool) {
				if key == "GOMAXPROCS" {
					return envGOMAX, envSet
				}
				return "", false
			},
			numCPU:        func() int { return 12 },
			getGOMAXPROCS: func() int { return 12 },
			// runtime.GOMAXPROCS(n) returns the previous setting.
			setGOMAXPROCS: func(n int) int { return 12 },
		}
	}

	// 4 CPU quota and 12 host CPUs -> lower GOMAXPROCS to 4.
	env := newEnv("", false)
	got, changed := applyContainerGOMAXPROCS(env)
	if !changed || got != 4 {
		t.Fatalf("applyContainerGOMAXPROCS = (%d, %v), want (4, true)", got, changed)
	}

	// Explicit GOMAXPROCS env wins.
	var calls int
	env = newEnv("6", true)
	env.setGOMAXPROCS = func(n int) int { calls++; return n }
	got, changed = applyContainerGOMAXPROCS(env)
	if changed || calls != 0 || got != 12 {
		t.Fatalf("explicit env: got (%d, %v) calls=%d, want (12, false, 0)", got, changed, calls)
	}

	// No cgroup quota -> no change.
	env = newEnv("", false)
	env.readFile = func(string) ([]byte, error) { return nil, errors.New("no cgroup") }
	env.setGOMAXPROCS = func(n int) int { calls++; return n }
	calls = 0
	got, changed = applyContainerGOMAXPROCS(env)
	if changed || calls != 0 || got != 12 {
		t.Fatalf("no quota: got (%d, %v) calls=%d, want (12, false, 0)", got, changed, calls)
	}

	// Quota larger than NumCPU -> no change.
	files["/sys/fs/cgroup/cpu.max"] = "1600000 100000\n"
	env = newEnv("", false)
	env.setGOMAXPROCS = func(n int) int { calls++; return n }
	calls = 0
	got, changed = applyContainerGOMAXPROCS(env)
	if changed || calls != 0 || got != 12 {
		t.Fatalf("large quota: got (%d, %v) calls=%d, want (12, false, 0)", got, changed, calls)
	}
}

func TestConfigureContainerCPUFallsBackToV1(t *testing.T) {
	files := map[string]string{
		"/sys/fs/cgroup/cpu/cpu.cfs_quota_us":  "200000\n",
		"/sys/fs/cgroup/cpu/cpu.cfs_period_us": "100000\n",
	}
	env := &runtimeEnv{
		readFile: func(path string) ([]byte, error) {
			if v, ok := files[path]; ok {
				return []byte(v), nil
			}
			return nil, errors.New("not found")
		},
		lookupEnv:     func(string) (string, bool) { return "", false },
		numCPU:        func() int { return 8 },
		getGOMAXPROCS: func() int { return 8 },
		setGOMAXPROCS: func(n int) int { return n },
	}
	got, changed := applyContainerGOMAXPROCS(env)
	if !changed || got != 2 {
		t.Fatalf("v1 fallback = (%d, %v), want (2, true)", got, changed)
	}
}
