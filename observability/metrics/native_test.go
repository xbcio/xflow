package metrics

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestNativeMetricsRecordsSeries(t *testing.T) {
	m := New()
	nm := NewNativeMetrics(m)
	nm.OnNativeInvocation(context.Background(), "command", "ok", 2*time.Second, 3*time.Second, 300<<20, false)
	nm.OnNativeInvocation(context.Background(), "command", "oom", time.Second, time.Second, 1<<30, true)
	nm.OnNativeInvocation(context.Background(), "unknown", "invalid", time.Millisecond, 0, 0, false)

	mfs, err := m.Gatherer().Gather()
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]int{}
	for _, mf := range mfs {
		if strings.HasPrefix(mf.GetName(), "xflow_native_") {
			got[mf.GetName()] = len(mf.GetMetric())
			if mf.GetHelp() == "" || strings.HasPrefix(mf.GetHelp(), "xflow metric ") {
				t.Errorf("%s has no help text", mf.GetName())
			}
		}
	}
	want := map[string]int{
		metricNativeInvocations: 3, // ok, oom, invalid
		metricNativeDuration:    3,
		metricNativeCPU:         1, // mode=command; the zero-usage sample is skipped
		metricNativeMemoryPeak:  1,
		metricNativeOOMKills:    1,
	}
	for name, n := range want {
		if got[name] != n {
			t.Errorf("%s series = %d, want %d (all: %v)", name, got[name], n, got)
		}
	}
}
