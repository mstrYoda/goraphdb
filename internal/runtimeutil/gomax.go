// Package runtimeutil contains process runtime helpers shared by the server
// entry points.
package runtimeutil

import (
	"os"
	"runtime"
	"strconv"
	"strings"
)

type runtimeEnv struct {
	readFile      func(string) ([]byte, error)
	lookupEnv     func(string) (string, bool)
	numCPU        func() int
	getGOMAXPROCS func() int
	setGOMAXPROCS func(int) int
}

func defaultRuntimeEnv() *runtimeEnv {
	return &runtimeEnv{
		readFile:      os.ReadFile,
		lookupEnv:     os.LookupEnv,
		numCPU:        runtime.NumCPU,
		getGOMAXPROCS: func() int { return runtime.GOMAXPROCS(0) },
		setGOMAXPROCS: runtime.GOMAXPROCS,
	}
}

// ConfigureContainerCPU aligns Go's scheduler parallelism with a Linux cgroup
// CPU quota when the process is running in a container whose quota is lower
// than the visible host CPU count. Go 1.24 uses sched_getaffinity/NumCPU and
// does not apply the CFS quota automatically, so a 4-CPU container on a
// 12-CPU host would otherwise run 12 scheduler threads and hit quota
// throttling. An explicit GOMAXPROCS environment variable is left untouched.
//
// It returns the effective GOMAXPROCS and whether a change was applied.
func ConfigureContainerCPU() (int, bool) {
	return applyContainerGOMAXPROCS(defaultRuntimeEnv())
}

func applyContainerGOMAXPROCS(env *runtimeEnv) (int, bool) {
	current := env.getGOMAXPROCS()
	if v, ok := env.lookupEnv("GOMAXPROCS"); ok && strings.TrimSpace(v) != "" {
		return current, false
	}
	quota, ok := containerCPUQuota(env.readFile)
	if !ok || quota <= 0 || quota >= env.numCPU() {
		return current, false
	}
	env.setGOMAXPROCS(quota)
	return quota, true
}

func containerCPUQuota(readFile func(string) ([]byte, error)) (int, bool) {
	if data, err := readFile("/sys/fs/cgroup/cpu.max"); err == nil {
		if n, ok := parseCPUQuota(data); ok {
			return n, true
		}
		// A v2 cpu.max of "max 100000" means no quota; don't fall through to
		// stale v1 files on hybrid systems.
		if strings.HasPrefix(strings.TrimSpace(string(data)), "max") {
			return 0, false
		}
	}
	quotaData, err := readFile("/sys/fs/cgroup/cpu/cpu.cfs_quota_us")
	if err != nil {
		return 0, false
	}
	periodData, err := readFile("/sys/fs/cgroup/cpu/cpu.cfs_period_us")
	if err != nil {
		return 0, false
	}
	quota, err := strconv.ParseInt(strings.TrimSpace(string(quotaData)), 10, 64)
	if err != nil || quota <= 0 {
		return 0, false
	}
	period, err := strconv.ParseInt(strings.TrimSpace(string(periodData)), 10, 64)
	if err != nil || period <= 0 {
		return 0, false
	}
	return int((quota + period - 1) / period), true
}

// parseCPUQuota parses a cgroup v2 cpu.max line: "<quota> <period>".
func parseCPUQuota(data []byte) (int, bool) {
	fields := strings.Fields(string(data))
	if len(fields) != 2 {
		return 0, false
	}
	if fields[0] == "max" {
		return 0, false
	}
	quota, err := strconv.ParseInt(fields[0], 10, 64)
	if err != nil || quota <= 0 {
		return 0, false
	}
	period, err := strconv.ParseInt(fields[1], 10, 64)
	if err != nil || period <= 0 {
		return 0, false
	}
	return int((quota + period - 1) / period), true
}
