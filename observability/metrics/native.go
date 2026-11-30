package metrics

import (
	"context"
	"time"
)

// Native metric names.
const (
	metricNativeInvocations = "xflow_native_invocations_total"
	metricNativeDuration    = "xflow_native_duration_seconds"
	metricNativeCPU         = "xflow_native_cpu_seconds"
	metricNativeMemoryPeak  = "xflow_native_memory_peak_bytes"
	metricNativeOOMKills    = "xflow_native_oom_kills_total"
)

// NativeMetrics observes xflow.native invocations. It satisfies ext/native's
// Observer structurally (primitive arguments only), so neither package imports
// the other.
type NativeMetrics struct {
	Metrics *Metrics
}

// NewNativeMetrics creates an xflow.native observer backed by Metrics.
func NewNativeMetrics(metrics *Metrics) NativeMetrics {
	return NativeMetrics{Metrics: metrics}
}

// OnNativeInvocation records one invocation. cpu, memoryPeak and oomKilled are
// recorded only when a guest actually ran (non-zero usage or an OOM kill), so
// invocations rejected before the sandbox do not add zero samples.
func (n NativeMetrics) OnNativeInvocation(ctx context.Context, mode, outcome string, duration, cpu time.Duration, memoryPeak int64, oomKilled bool) {
	labels := withNamespace(ctx, map[string]string{"mode": mode, "outcome": outcome})
	n.Metrics.Inc(metricNativeInvocations, labels)
	n.Metrics.Observe(metricNativeDuration, labels, duration)

	modeOnly := withNamespace(ctx, map[string]string{"mode": mode})
	if cpu > 0 {
		n.Metrics.Observe(metricNativeCPU, modeOnly, cpu)
	}
	if memoryPeak > 0 {
		n.Metrics.ObserveMemoryBytes(metricNativeMemoryPeak, modeOnly, memoryPeak)
	}
	if oomKilled {
		n.Metrics.Inc(metricNativeOOMKills, modeOnly)
	}
}
