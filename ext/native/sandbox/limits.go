package sandbox

import (
	"fmt"
	"math"
	"strconv"
	"strings"
)

const cpuPeriodUsec = 100000

// cpuMaxValue renders Limits.CPU as a cgroup cpu.max line. A non-positive CPU
// means unlimited. The quota is floored at 1ms, the kernel minimum.
func cpuMaxValue(cpu float64) string {
	if cpu <= 0 {
		return fmt.Sprintf("max %d", cpuPeriodUsec)
	}
	q := int64(math.Round(cpu * cpuPeriodUsec))
	if q < 1000 {
		q = 1000
	}
	return fmt.Sprintf("%d %d", q, cpuPeriodUsec)
}

// limitOrMax renders a cgroup limit file value; non-positive means "max".
func limitOrMax(n int64) string {
	if n <= 0 {
		return "max"
	}
	return strconv.FormatInt(n, 10)
}

// cgroupFiles returns the cgroup control file writes for one run, in order.
func cgroupFiles(l Limits) [][2]string {
	return [][2]string{
		{"cpu.max", cpuMaxValue(l.CPU)},
		{"memory.max", limitOrMax(l.MemoryBytes)},
		{"memory.swap.max", "0"},
		{"pids.max", limitOrMax(l.Pids)},
	}
}

// flatKeyed finds key in a "key value" per-line cgroup file (cpu.stat,
// memory.events).
func flatKeyed(data, key string) (int64, bool) {
	for _, line := range strings.Split(data, "\n") {
		f := strings.Fields(line)
		if len(f) == 2 && f[0] == key {
			n, err := strconv.ParseInt(f[1], 10, 64)
			return n, err == nil
		}
	}
	return 0, false
}
