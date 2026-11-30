package metrics

import (
	"context"
	"log"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/xbcio/xflow/namespace"
)

// CounterSink is the narrow metrics boundary shared by concrete exporters.
type CounterSink interface {
	Inc(name string, labels map[string]string)
}

// DurationSink records duration observations for concrete exporters.
type DurationSink interface {
	Observe(name string, labels map[string]string, value time.Duration)
}

// GaugeSink records the latest numeric value for concrete exporters.
type GaugeSink interface {
	Set(name string, labels map[string]string, value float64)
}

// Metrics records xflow observations in a Prometheus registry.
//
// registerer and gatherer need not be the same value: a host can own
// registration and exposition separately (for example xbc's private registry,
// which registers through an adapter and gathers through its own contract).
type Metrics struct {
	mu              sync.Mutex
	registerer      prometheus.Registerer
	gatherer        prometheus.Gatherer
	local           *prometheus.Registry
	counters        map[metricVecKey]*prometheus.CounterVec
	histograms      map[metricVecKey]*prometheus.HistogramVec
	bytesHistograms map[metricVecKey]*prometheus.HistogramVec
	memHistograms   map[metricVecKey]*prometheus.HistogramVec
	countHistograms map[metricVecKey]*prometheus.HistogramVec
	lagHistograms   map[metricVecKey]*prometheus.HistogramVec
	gauges          map[metricVecKey]*prometheus.GaugeVec
}

type metricVecKey struct {
	name      string
	labelKeys string
}

// New creates an isolated Prometheus registry for xflow metrics.
func New() *Metrics {
	return NewWithRegistry(prometheus.NewRegistry())
}

// NewWithRegistry creates xflow metrics backed by registry. A nil registry
// creates a fresh isolated registry.
func NewWithRegistry(registry *prometheus.Registry) *Metrics {
	if registry == nil {
		registry = prometheus.NewRegistry()
	}
	return newMetrics(registry, registry, registry)
}

// NewWithRegisterer creates xflow metrics backed by a caller-owned registration
// and gathering pair. It is the seam for a host registry that does not expose a
// *prometheus.Registry: registerer receives every collector xflow creates, and
// gatherer serves them through Handler and through the control plane's metrics
// merging.
//
// A nil registerer creates a fresh isolated registry, matching NewWithRegistry.
// A nil gatherer falls back to registerer when it also implements
// prometheus.Gatherer; otherwise the metrics can be recorded but Handler
// returns an empty body, because there is nothing to gather from.
func NewWithRegisterer(registerer prometheus.Registerer, gatherer prometheus.Gatherer) *Metrics {
	var local *prometheus.Registry
	if registerer == nil {
		local = prometheus.NewRegistry()
		registerer = local
		gatherer = local
	} else if gatherer == nil {
		if candidate, ok := registerer.(prometheus.Gatherer); ok {
			gatherer = candidate
		}
	}
	return newMetrics(registerer, gatherer, local)
}

func newMetrics(registerer prometheus.Registerer, gatherer prometheus.Gatherer, local *prometheus.Registry) *Metrics {
	return &Metrics{
		registerer:      registerer,
		gatherer:        gatherer,
		local:           local,
		counters:        make(map[metricVecKey]*prometheus.CounterVec),
		histograms:      make(map[metricVecKey]*prometheus.HistogramVec),
		bytesHistograms: make(map[metricVecKey]*prometheus.HistogramVec),
		memHistograms:   make(map[metricVecKey]*prometheus.HistogramVec),
		countHistograms: make(map[metricVecKey]*prometheus.HistogramVec),
		lagHistograms:   make(map[metricVecKey]*prometheus.HistogramVec),
		gauges:          make(map[metricVecKey]*prometheus.GaugeVec),
	}
}

// Registry returns the Prometheus registry backing this metrics collector, or
// nil when it was constructed with NewWithRegisterer over a host registry. Use
// Gatherer for exposition in that case.
func (m *Metrics) Registry() *prometheus.Registry {
	if m == nil {
		return nil
	}
	return m.local
}

// Gatherer returns the gatherer this metrics collector was constructed with.
// It is nil only when NewWithRegisterer was given a registerer that cannot
// gather; callers that only need exposition should treat nil as "no metrics
// endpoint" rather than substituting a process-wide default.
func (m *Metrics) Gatherer() prometheus.Gatherer {
	if m == nil {
		return nil
	}
	return m.gatherer
}

// Inc increments a counter by one.
func (m *Metrics) Inc(name string, labels map[string]string) {
	if m == nil || name == "" {
		return
	}
	counter := m.counter(name, labelNames(labels))
	if counter == nil {
		return
	}
	metric, err := counter.GetMetricWith(prometheus.Labels(labels))
	if err != nil {
		return
	}
	metric.Inc()
}

// Add increments a counter by delta. Use it when the caller already knows how
// many events happened — a batch reporting three failed items at once — rather
// than calling Inc in a loop, which pays the label lookup per event for the same
// result. delta must be non-negative: a counter that goes down is a broken
// counter, and Prometheus panics on it, so a negative delta is dropped.
func (m *Metrics) Add(name string, labels map[string]string, delta float64) {
	if m == nil || name == "" || delta < 0 {
		return
	}
	counter := m.counter(name, labelNames(labels))
	if counter == nil {
		return
	}
	metric, err := counter.GetMetricWith(prometheus.Labels(labels))
	if err != nil {
		return
	}
	metric.Add(delta)
}

// Observe records a duration in seconds as a Prometheus histogram.
func (m *Metrics) Observe(name string, labels map[string]string, value time.Duration) {
	if m == nil || name == "" {
		return
	}
	histogram := m.histogram(name, labelNames(labels))
	if histogram == nil {
		return
	}
	metric, err := histogram.GetMetricWith(prometheus.Labels(labels))
	if err != nil {
		return
	}
	metric.Observe(value.Seconds())
}

// ObserveLag records a queue/residency latency observation (seconds) using
// buckets that span the retention scales this system actually operates at:
// from a second to an hour, with twice the default observer's top end.
//
// The default Observe buckets stop at 10 seconds, which is far below the
// deliverable→consumed latencies that matter here: every sample past ten
// seconds would land in +Inf, so a histogram built to show queue residency
// approaching an execution TTL could not distinguish 30s from 600s. Alerting
// on "lag is within X of the retention TTL" needs the tail resolved.
func (m *Metrics) ObserveLag(name string, labels map[string]string, value time.Duration) {
	if m == nil || name == "" || value < 0 {
		return
	}
	histogram := m.lagHistogram(name, labelNames(labels))
	if histogram == nil {
		return
	}
	metric, err := histogram.GetMetricWith(prometheus.Labels(labels))
	if err != nil {
		return
	}
	metric.Observe(value.Seconds())
}

// ObserveBytes records a byte-size observation in a Prometheus histogram using
// buckets tailored to script output sizes.
func (m *Metrics) ObserveBytes(name string, labels map[string]string, size int) {
	if m == nil || name == "" || size < 0 {
		return
	}
	histogram := m.bytesHistogram(name, labelNames(labels))
	if histogram == nil {
		return
	}
	metric, err := histogram.GetMetricWith(prometheus.Labels(labels))
	if err != nil {
		return
	}
	metric.Observe(float64(size))
}

// ObserveMemoryBytes records a process memory size (peak RSS-like values) in a
// histogram whose buckets run from 1 MiB to 64 GiB. ObserveBytes stops at 2 MiB,
// which would put every sandboxed process in +Inf.
func (m *Metrics) ObserveMemoryBytes(name string, labels map[string]string, size int64) {
	if m == nil || name == "" || size < 0 {
		return
	}
	histogram := m.memoryHistogram(name, labelNames(labels))
	if histogram == nil {
		return
	}
	metric, err := histogram.GetMetricWith(prometheus.Labels(labels))
	if err != nil {
		return
	}
	metric.Observe(float64(size))
}

// ObserveCount records an item-count observation (records per batch, entries per
// page — anything counted in small integers rather than bytes or seconds).
//
// It exists because ObserveBytes' buckets start at 1 KiB: a count bounded by a
// two-digit maximum lands entirely in the first bucket, which makes the
// histogram indistinguishable from a plain counter and destroys the very
// distribution it was added to show.
func (m *Metrics) ObserveCount(name string, labels map[string]string, count int) {
	if m == nil || name == "" || count < 0 {
		return
	}
	histogram := m.countHistogram(name, labelNames(labels))
	if histogram == nil {
		return
	}
	metric, err := histogram.GetMetricWith(prometheus.Labels(labels))
	if err != nil {
		return
	}
	metric.Observe(float64(count))
}

// Set records a gauge value.
func (m *Metrics) Set(name string, labels map[string]string, value float64) {
	if m == nil || name == "" {
		return
	}
	gauge := m.gauge(name, labelNames(labels))
	if gauge == nil {
		return
	}
	metric, err := gauge.GetMetricWith(prometheus.Labels(labels))
	if err != nil {
		return
	}
	metric.Set(value)
}

// Handler serves metrics using Prometheus' text exposition format.
func (m *Metrics) Handler() http.Handler {
	if m == nil || m.gatherer == nil {
		return http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})
	}
	return promhttp.HandlerFor(m.gatherer, promhttp.HandlerOpts{})
}

func (m *Metrics) counter(name string, labels []string) *prometheus.CounterVec {
	key := newMetricVecKey(name, labels)
	m.mu.Lock()
	if counter := m.counters[key]; counter != nil {
		m.mu.Unlock()
		return counter
	}
	counter := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: name,
		Help: helpText(name),
	}, labels)
	if err := m.registerer.Register(counter); err != nil {
		m.mu.Unlock()
		log.Printf("xflow metrics: register counter %q failed: %v", name, err)
		return nil
	}
	m.counters[key] = counter
	m.mu.Unlock()
	return counter
}

func (m *Metrics) histogram(name string, labels []string) *prometheus.HistogramVec {
	key := newMetricVecKey(name, labels)
	m.mu.Lock()
	if histogram := m.histograms[key]; histogram != nil {
		m.mu.Unlock()
		return histogram
	}
	histogram := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: name,
		Help: helpText(name),
	}, labels)
	if err := m.registerer.Register(histogram); err != nil {
		m.mu.Unlock()
		log.Printf("xflow metrics: register histogram %q failed: %v", name, err)
		return nil
	}
	m.histograms[key] = histogram
	m.mu.Unlock()
	return histogram
}

// byteBuckets spans 1 KiB to 2 MiB, comfortably covering the 1 MiB result cap.
var byteBuckets = []float64{1024, 4096, 16384, 65536, 262144, 524288, 1048576, 2097152}

func (m *Metrics) bytesHistogram(name string, labels []string) *prometheus.HistogramVec {
	key := newMetricVecKey(name, labels)
	m.mu.Lock()
	if histogram := m.bytesHistograms[key]; histogram != nil {
		m.mu.Unlock()
		return histogram
	}
	histogram := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    name,
		Help:    helpText(name),
		Buckets: byteBuckets,
	}, labels)
	if err := m.registerer.Register(histogram); err != nil {
		m.mu.Unlock()
		log.Printf("xflow metrics: register bytes histogram %q failed: %v", name, err)
		return nil
	}
	m.bytesHistograms[key] = histogram
	m.mu.Unlock()
	return histogram
}

// memoryBuckets spans 1 MiB to 64 GiB in powers of two-ish steps.
var memoryBuckets = []float64{
	1 << 20, 4 << 20, 16 << 20, 64 << 20, 128 << 20, 256 << 20, 512 << 20,
	1 << 30, 2 << 30, 4 << 30, 8 << 30, 16 << 30, 32 << 30, 64 << 30,
}

func (m *Metrics) memoryHistogram(name string, labels []string) *prometheus.HistogramVec {
	key := newMetricVecKey(name, labels)
	m.mu.Lock()
	if histogram := m.memHistograms[key]; histogram != nil {
		m.mu.Unlock()
		return histogram
	}
	histogram := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    name,
		Help:    helpText(name),
		Buckets: memoryBuckets,
	}, labels)
	if err := m.registerer.Register(histogram); err != nil {
		m.mu.Unlock()
		log.Printf("xflow metrics: register memory histogram %q failed: %v", name, err)
		return nil
	}
	m.memHistograms[key] = histogram
	m.mu.Unlock()
	return histogram
}

// lagBuckets spans seconds to an hour. The top end deliberately reaches past
// any plausible execution TTL so a sample that HAS outlived the retention is
// still resolved (the +Inf bucket would answer "more than an hour" for both a
// two-minute and a two-hour wait). The low end keeps sub-10s residency
// resolvable, which is what a healthy queue looks like.
var lagBuckets = []float64{1, 5, 15, 30, 60, 120, 300, 600, 1200, 1800, 3600}

func (m *Metrics) lagHistogram(name string, labels []string) *prometheus.HistogramVec {
	key := newMetricVecKey(name, labels)
	m.mu.Lock()
	if histogram := m.lagHistograms[key]; histogram != nil {
		m.mu.Unlock()
		return histogram
	}
	histogram := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    name,
		Help:    helpText(name),
		Buckets: lagBuckets,
	}, labels)
	if err := m.registerer.Register(histogram); err != nil {
		m.mu.Unlock()
		log.Printf("xflow metrics: register lag histogram %q failed: %v", name, err)
		return nil
	}
	m.lagHistograms[key] = histogram
	m.mu.Unlock()
	return histogram
}

// countBuckets spans single-record batches to the default aggregate max_size
// (100), with headroom above it so a raised max_size still lands in a real
// bucket rather than +Inf.
var countBuckets = []float64{1, 2, 5, 10, 25, 50, 75, 100, 250, 500}

func (m *Metrics) countHistogram(name string, labels []string) *prometheus.HistogramVec {
	key := newMetricVecKey(name, labels)
	m.mu.Lock()
	if histogram := m.countHistograms[key]; histogram != nil {
		m.mu.Unlock()
		return histogram
	}
	histogram := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    name,
		Help:    helpText(name),
		Buckets: countBuckets,
	}, labels)
	if err := m.registerer.Register(histogram); err != nil {
		m.mu.Unlock()
		log.Printf("xflow metrics: register count histogram %q failed: %v", name, err)
		return nil
	}
	m.countHistograms[key] = histogram
	m.mu.Unlock()
	return histogram
}

func (m *Metrics) gauge(name string, labels []string) *prometheus.GaugeVec {
	key := newMetricVecKey(name, labels)
	m.mu.Lock()
	if gauge := m.gauges[key]; gauge != nil {
		m.mu.Unlock()
		return gauge
	}
	gauge := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: name,
		Help: helpText(name),
	}, labels)
	if err := m.registerer.Register(gauge); err != nil {
		m.mu.Unlock()
		log.Printf("xflow metrics: register gauge %q failed: %v", name, err)
		return nil
	}
	m.gauges[key] = gauge
	m.mu.Unlock()
	return gauge
}

func newMetricVecKey(name string, labels []string) metricVecKey {
	copied := append([]string(nil), labels...)
	sort.Strings(copied)
	return metricVecKey{name: name, labelKeys: strings.Join(copied, "\xff")}
}

func labelNames(labels map[string]string) []string {
	names := make([]string, 0, len(labels))
	for name := range labels {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// withNamespace returns labels with a "namespace" dimension drawn from ctx. The
// helper mutates the input map in place: when labels is non-nil it sets
// labels["namespace"] and returns the same map. Callers must not reuse the
// passed map for other metric calls unless they want to share the namespace
// label. When labels is nil a new map is allocated. Namespace is always emitted
// as a label for namespace-scoped metrics; callers that intentionally omit
// namespace (global metrics such as leader election) should not use this helper.
//
// Security/ops: namespace IDs are expected to be low-cardinality (tens to low
// hundreds). Do not use high-cardinality values such as execution IDs or node
// names as metric labels.
func withNamespace(ctx context.Context, labels map[string]string) map[string]string {
	if labels == nil {
		return map[string]string{"namespace": string(namespace.FromContext(ctx))}
	}
	labels["namespace"] = string(namespace.FromContext(ctx))
	return labels
}

// metricHelp maps metric names to human-readable help text used as the
// Prometheus metric Help string. New metrics should be registered here; an
// unknown name falls back to a generic description so a missing entry never
// panics at registration time.
//
// Namespace dimension (Task 7.4): namespace-scoped metrics carry a "namespace" label
// drawn from context. Namespace IDs are expected to be low-cardinality (tens to
// low hundreds). Do not add high-cardinality dimensions such as execution IDs,
// node names, or lease tokens to metric labels. For very large namespace counts,
// disable or aggregate the namespace dimension to avoid Prometheus cardinality
// explosion.
var metricHelp = map[string]string{
	"xflow_runner_claim_poll_targets":                "Per claim poll, how many runner-directory queue targets (lanes plus legacy) the walk actually read pages from after the one-round-trip depth probe; empty targets cost only the probe and are not counted. Each walked target has its own page/scan/attempt budget, so this bounds how far one poll's cost can multiply.",
	"xflow_runner_claim_poll_round_trips":            "Per claim poll, the Redis round trips the queue walk issued: the depth probe, page reads, payload reads, execution liveness probes and claim transitions. Liveness is counted once per page (undercounts multi-namespace pages). Read its upper buckets against xflow_runner_claim_poll_targets to see whether per-target budgets ever approach their multiplied worst case. Polls that failed part-way are not observed.",
	"xflow_runner_selector_rejected_total":           "Claim-path runner-selector rejections, partitioned by bounded reason: label_pending (a default-mode assignment inside its grace window whose labels this runner does not satisfy — it will fall back once the window elapses), label_required (a required-mode assignment no live runner matches; it never falls back), capability (runner cannot host the node type or lacks a required feature/version), policy (runner policy refuses the node type), namespace (runner is outside the assignment's namespace; authorization, never relaxed). A queue that does not drain shows here which side it is waiting on: label_* means placement, capability/policy means fleet composition. Counted once per rejected candidate per walk, so on a repeated poll the same assignment is counted again — the value is a rejection rate, not a distinct-assignment count. No namespace label: the queues are cluster-wide. The fallback itself is a one-time structured log line, not this counter.",
	"xflow_assignment_queue_oldest_age_seconds":      "Seconds the oldest sampled entry at the head of a runner-directory assignment queue has waited since it last entered the queue (enqueue at the tail, or requeue at the head after a reclaim, release or handoff), partitioned by lane exactly like xflow_assignment_queue_depth. The sample is the first few entries at the head, which is the oldest end and where the claim walk starts, so this is the front-of-queue residency rather than an exhaustive maximum. Timestamps come from the Redis server clock on both write and read. Because requeued entries are pushed back at the head with a fresh timestamp, a head crowded with requeues can hide an older entry behind the sample, so this can underestimate. An empty queue is reported as 0. Entries queued by a control plane older than this series carry no timestamp and are skipped; a non-empty queue with no timestamped entry in its sample (a mixed-version rollout) is not reported either, so the gauge keeps its previous value. A failed read leaves the previous value in place. A rising age beside a flat depth means the head is not being claimed. The runner directory is per deployment: a process that owns a single non-default namespace reads and writes its own queues under xflow:runner-directory:ns:<namespace>:{control}, so this series describes that deployment only and carries no namespace label; sum across deployments at query time for a fleet-wide view. Sampled once per sweep, by the leader only.",
	"xflow_assignment_queue_depth":                   "Assignments waiting in the runner-directory queue, partitioned by lane: each lane's node type, or \"legacy\" for the shared queue. This is the control plane's own backlog — the LIST the claim walk reads — and it is NOT xflow_queue_depth, which samples the broker's asynq queues: they are different backlogs, and an assignment waits in this one before any broker queue exists for it. Read each lane against the runners that can serve it: a lane whose depth does not drain while its runners poll means claims are not keeping up, and a deep legacy queue beside empty lanes means the lane configuration is not covering the work (or a node type no lane owns). During a dual-write rollout one assignment is counted once on its lane and once on legacy, so the depths are queue lengths rather than distinct assignment counts — read the split, not the sum. A missing series means the reporter did not read (not the leader, no directory capability, or the read failed): it is never zeroed on failure, because a zeroed gauge reads as \"the queue drained\" and would hide the very backlog this series exists to show. Sampled once per sweep, by the leader only, so a value may be one cadence stale rather than several replicas disagreeing. The runner directory is per deployment: a process that owns a single non-default namespace reads its own queues under xflow:runner-directory:ns:<namespace>:{control}, so this series describes that deployment only and carries no namespace label; sum across deployments at query time for a fleet-wide view.",
	"xflow_api_rate_limited_total":                   "Requests the API admission layer refused before they reached a handler, partitioned by route class (execute/execution/workflow_write/webhook) and reason: rate (the caller's namespace token bucket was empty, answered 429 rate_limited) or inflight (this replica was at --api-max-inflight, answered 503 server_overloaded). Not the same refusal as workflow_concurrency_limit, which is one workflow's own declared capacity and is decided after admission.",
	"xflow_api_inflight":                             "Requests of one route class (execute/execution/workflow_write/webhook) this replica is serving right now under the API inflight bound. The bound is shared by every class; read the sum against --api-max-inflight.",
	"xflow_api_limiter_buckets":                      "Per-key token buckets this replica's API rate limiter holds in memory. Idle buckets are swept once the count passes a threshold, so a value that only climbs means callers keep minting new keys.",
	"xflow_api_rate_limit_fallback_total":            "Shared-mode (--api-rate-limit-mode=redis) rate decisions that did not consult Redis, by reason: redis_error (the call failed; the local bucket decided), breaker_trip (the run of consecutive failures opened the breaker) or breaker_open (the breaker skipped the call during its cooldown). The limiter fails open to per-replica counting, so a nonzero rate means the effective limit is per replica, not fleet-wide, until Redis answers again.",
	"xflow_audit_write_total":                        "Audit log write attempts, partitioned by operation and result.",
	"xflow_audit_reconcile_scan_total":               "Audit reconcile sweep cycles run, partitioned by result.",
	"xflow_audit_reconcile_scan_duration_seconds":    "Duration of audit reconcile pending-admission scans.",
	"xflow_audit_reconcile_settled_total":            "Audit admissions settled by the reconcile worker, partitioned by outcome and result.",
	"xflow_audit_reconcile_skipped_total":            "Audit admissions left pending (indeterminate authority), partitioned by reason.",
	"xflow_audit_reconcile_errors_total":             "Audit reconcile per-admission probe/append errors.",
	"xflow_audit_reconcile_backlog_age_seconds":      "Age of the oldest pending audit admission observed in the last sweep.",
	"xflow_audit_reconcile_pending":                  "Number of pending audit admissions observed in the last reconcile sweep.",
	"xflow_execution_drift_scan_total":               "Execution drift repair sweep cycles run, partitioned by result.",
	"xflow_execution_drift_scan_duration_seconds":    "Duration of one execution drift repair sweep: every scan page plus each candidate's authoritative status read and conditional projection write, measured from the first scan to the last classification. A DryRun sweep classifies without writing, and a sweep cut short by a scan error or lost leadership is observed up to where it stopped.",
	"xflow_execution_drift_repaired_total":           "Durable execution projections repaired from authoritative state, partitioned by terminal status and result (repaired, or dry_run when only classified).",
	"xflow_execution_drift_skipped_total":            "Stale-looking executions left untouched, partitioned by reason: running, non_terminal and not_found are authoritative verdicts (not_found means the status key aged out; absence is never written as an outcome); already_advanced means the conditional repair matched no row because the ordinary projection advanced it first; repair_unsupported means the store advertises the scan but not the conditional write.",
	"xflow_execution_drift_errors_total":             "Execution drift repair per-candidate authority-read or projection-write errors.",
	"xflow_commit_outcomes_total":                    "Graph commit outcomes, partitioned by outcome (committed/aborted/failed).",
	"xflow_commit_discarded_total":                   "Runner result submissions the engine discarded because the execution they belonged to was no longer active — already terminal (the concurrency-orphan reclaim cancels one, for example) or its state gone — so nothing was applied and the commit returned a nil error. Partitioned by kind (node: every CommitTaskResultWithOutcome submission, a batch payload delegated to CommitSubgraphResult included; group: CommitGroupResult) and reason (the classification that caused the discard; today only execution_inactive). It is not a loss counter — the execution was already over, so a late worker result is superseded work. A node discard is also classified in xflow_commit_outcomes_total{outcome=\"execution_inactive\"}; this is the discard-only view and the only series that carries the group path, because xflow_group_commit_total deliberately excludes a discarded commit. xflow_dispatch_dropped_total covers the dispatch path and never sees a commit. Stale-token and duplicate-terminal commits are different classifications and are not counted here. Carries a namespace label (the namespace the commit ran in; \"default\" when its context names none); the deployment-wide figure is sum without(namespace).",
	"xflow_entry_seed_admission_total":               "Entry-seed admission attempts on the runner (POST /v1/executions, one per trigger batch), partitioned by outcome (accepted/duplicate/conflict/refused/queue_full/timeout/error). This is the only series that separates a deadline breach from the other transport failures: xflow_trigger_batch_admissions_total reports both as state=error, reason=seed_transport, while the two call for opposite responses (lower the batch or raise the deadline, versus investigate the network). A rising timeout rate means the configured batch has outgrown the admission window, and every one of them redelivers and re-executes its whole batch. refused/queue_full are not failures at all: the workflow's own concurrency policy declined the seed and nothing was persisted, so the batch is held back and retried (queue_full = the queue-mode backlog is at max_queued, refused = a slot is taken). Their rate is how a throttled deployment is told apart from a broken one, and it is the only signal that says which wait will release the batch.",
	"xflow_entry_seed_admission_duration_seconds":    "Duration of the entry-seed admission round trip, partitioned by outcome. Read against the configured admission window (protocol.DefaultEntrySeedRequestTimeout unless the runner raised it): admissions sitting close to that deadline are one traffic spike away from becoming redelivered batches, which the rate alone does not show. Samples in the timeout outcome pile up at the deadline, which is what distinguishes a genuine breach from a slow success. refused/queue_full samples are the healthy fast round trips — a refusal is decided and answered immediately — so their latency tracks the control plane's responsiveness during a throttle rather than any cost of waiting.",
	"xflow_group_admission_total":                    "GROUP entry-unit admission attempts through Engine.SeedExecutionFromEntry, partitioned by outcome (accepted/duplicate/conflict/error). Only entry units resolved as group units are counted; a non-group entry unit, a nil Graph, or an out-of-range EntryUnitIdx is not observed at all, so this is a lower bound whenever group membership could not be resolved. Carries a namespace label (the namespace the event ran in; \"default\" when the hook's context names none); the deployment-wide figure is sum without(namespace).",
	"xflow_group_admission_duration_seconds":         "Duration of the backend admission round trip (store.SeedExecutionFromEntry only) for a GROUP entry unit, excluding topology resolution and the generation fence performed by the caller in service/control/core.go. Carries a namespace label (the namespace the event ran in; \"default\" when the hook's context names none); the deployment-wide figure is sum without(namespace).",
	"xflow_group_activation_total":                   "Activation controller actions, partitioned by namespace and action (activate/deactivate). The namespace is the activation's own, so one control plane that owns several namespaces reports each separately; the deployment-wide rate is sum without(namespace).",
	"xflow_group_activation_generation_fenced_total": "Activation attempts rejected due to generation fence, partitioned by the activation's namespace. The deployment-wide count is sum without(namespace).",
	"xflow_group_activation_redelivered_total":       "Activation directives re-sent after a runner's hosted-activation report disagreed with the assignment ledger, partitioned by namespace and action (activate/deactivate). An activate is a directive the runner never received; a deactivate is a hosted activation the ledger no longer assigns to that runner and session. The deployment-wide rate is sum without(namespace).",
	"xflow_group_activation_active":                  "Number of currently active group activations in one namespace. The reconciler writes every namespace it owns on each pass, including an explicit 0, so a drained namespace reads 0 rather than keeping its last value. The deployment-wide figure is sum without(namespace); if the previous leader is still scraped after a failover its last values linger until they go stale, so take max by (namespace) before summing across namespaces.",
	"xflow_group_selector_fallback_total":            "Default-selector fallback assignments, partitioned by the activation's namespace: the grace period for a label-matching runner elapsed, so the group was assigned to a non-matching runner instead. Capability and namespace checks are never relaxed by this fallback — only the label selector is. The deployment-wide count is sum without(namespace).",
	"xflow_group_lease_acquired_total":               "Group unit leases successfully acquired, by either the local (in-process) or remote (runner-embedded) executor path. Carries a namespace label (the namespace the event ran in; \"default\" when the hook's context names none); the deployment-wide figure is sum without(namespace).",
	"xflow_group_lease_expired_total":                "Group unit leases reclaimed after their deadline passed, by either the atomic revoke-with-redelivery path or the plain expire-then-enqueue path. Carries a namespace label (the namespace the event ran in; \"default\" when the hook's context names none); the deployment-wide figure is sum without(namespace).",
	"xflow_group_lease_renew_total":                  "Group lease renewal attempts, partitioned by result (ok/not_renewed/error). not_renewed folds three backend causes — lease gone, unit already terminal, token fenced — that the state stores collapse into a single false return. Carries a namespace label (the namespace the event ran in; \"default\" when the hook's context names none); the deployment-wide figure is sum without(namespace).",
	"xflow_group_lease_renew_duration_seconds":       "Duration of lease renewal attempts. Carries a namespace label (the namespace the event ran in; \"default\" when the hook's context names none); the deployment-wide figure is sum without(namespace).",
	"xflow_group_commit_total":                       "Group unit commits reaching a terminal result, partitioned by outcome (success/failed_fatal/failed_tolerated). A commit discarded as stale/late (CommitOutcomeExecutionInactive) is not counted here — see xflow_group_exec_duration_seconds' comment for why. Carries a namespace label (the namespace the event ran in; \"default\" when the hook's context names none); the deployment-wide figure is sum without(namespace).",
	"xflow_group_exec_duration_seconds":              "Duration from group lease issue to commit, recorded alongside xflow_group_commit_total for every counted commit. Carries a namespace label (the namespace the event ran in; \"default\" when the hook's context names none); the deployment-wide figure is sum without(namespace).",
	"xflow_group_package_cache_total":                "Sub-graph package cache resolutions on the runner, partitioned by result (hit/miss). A miss means the package had to be shipped in the lease payload.",
	"xflow_dispatch_transient_total":                 "Transient dispatch failures scheduled for retry, partitioned by reason.",
	"xflow_dispatch_dropped_total":                   "Dispatched tasks dropped without a runner assignment, partitioned by reason. reason=execution_gone is a loss claim bounded to the evidence window: no live state, no terminal marker, and the delivery's measured age — from the durable intent's creation, or its deliverable stamp when it carries none — is inside the execution's retention window, so a terminal transition during that span would still be readable. It is a claim, not proof: the terminal marker write is best-effort, so a benign drop in a lost-marker failure shape reads the same way. reason=execution_unattributed is the unprovable middle: no live state and no terminal evidence, and either the age exceeded the retention window, the task carried no stamp to measure it, or the backend could not prove the window its writes used, so a benign late duplicate of a long-finished execution is indistinguishable from work lost to expiry — during a backlog longer than the retention both land here, and it must not be read or paged as confirmed loss. reason=execution_terminal is a benign late or duplicate delivery for an execution that already finished. reason=node_stale is a stale node route on a live execution (duplicate delivery, newer activation, terminal node, node mid-commit). reason=batch_duplicate is a map batch whose enqueue the runner directory refused as a duplicate of an existing assignment record; the delivery is acked without dispatching, so a sustained rate means a generation's batch children are being swallowed at the directory (for example while a dead runner's record awaits the stranded reaper), not that the queue lost the delivery. reason=classify_error is an inactive verdict whose classification read failed; the task is returned unmarked (retryable on a retry-capable transport) and is counted as neither loss nor health. The two no-evidence reasons do not bound true loss with execution_gone as a floor: gone can undercount (losses whose age could not be bounded land in unattributed) and overcount (benign drops in the lost-marker failure shape above), so read it as a loss signal, not a lower bound on loss. gone plus unattributed is the upper bound: every adjudicated no-evidence drop lands in one of the two, so actual lost work among them lies between zero and their sum. Both count dropped deliveries, not lost executions. System-task (advance/skip) deliveries for an inactive execution are counted under the same reasons. Read it beside xflow_task_delivery_lag_seconds: the lag tail approaching or exceeding the retention is the warning; execution_gone is the age-bounded loss claim that follows.",
	"xflow_task_delivery_lag_seconds":                "Seconds between a queued task becoming deliverable (its outbox entry's availability time, or its creation time when it had none) and being consumed by the dispatcher, as a histogram whose buckets span one second to one hour. Read the tail against the execution's retention TTL: this rises before tasks start outliving their executions, alongside the broker-side xflow_queue_oldest_pending_age_seconds (same condition, measured at the queue head rather than on consumption). A sample above the TTL is NOT direct proof that the work was lost: commits and advances re-EXPIRE the execution's status while the task waits, so a task can outlive the TTL it was enqueued under and still route to a live execution — what a sample above the TTL proves is that the execution's state was exposed to expiry for part of that wait. A loss claim is xflow_dispatch_dropped_total{reason=\"execution_gone\"}, and it is a claim, not proof: its verdict requires the delivery's measured age to be inside the retention window — a task whose wait exceeded the window, or whose window the backend cannot prove, is classified reason=\"execution_unattributed\" instead (cannot tell loss from a late duplicate) — and the best-effort terminal-marker write it rests on means a benign drop in the lost-marker shape carries the same reason. Tasks with no deliverable stamp (direct-enqueue paths with no durable outbox intent) are not observed, so a thin or missing series means \"not measurable here\", not \"no lag\": on such a path read the queue's own oldest-pending age instead.",
	"xflow_execution_completed_total":                "Workflow executions completed, partitioned by terminal status.",
	"xflow_lease_acquire_total":                      "Lease acquisition attempts, partitioned by result.",
	"xflow_lease_acquire_duration_seconds":           "Latency of lease acquisition attempts.",
	"xflow_lease_age_seconds":                        "Age of reclaimed leases at the moment of reclaim.",
	"xflow_lease_expiry_scan_total":                  "Lease expiry scan cycles run, partitioned by result.",
	"xflow_lease_expiry_scan_duration_seconds":       "Duration of lease expiry scan cycles.",
	"xflow_lease_expiry_candidates":                  "Number of leases considered for expiry in the last scan.",
	"xflow_lease_reclaim_total":                      "Lease reclaim attempts, partitioned by result.",
	"xflow_lease_reclaim_duration_seconds":           "Duration of lease reclaim operations.",
	"xflow_lease_repair_runs_total":                  "Lease repair runs executed, partitioned by result.",
	"xflow_lease_repair_duration_seconds":            "Duration of lease repair runs.",
	"xflow_lease_repair_reconciled":                  "Number of leases reconciled in the last repair run.",
	"xflow_lease_sweep_scan_total":                   "Lease sweep scan cycles run, partitioned by labels. One scan spans every namespace, so its namespace label identifies the sweeper's own context rather than a tenant.",
	"xflow_lease_sweep_scan_duration_seconds":        "Duration of lease sweep scan cycles. Cross-namespace, like xflow_lease_sweep_scan_total.",
	"xflow_lease_sweep_candidates":                   "Number of leases considered during the last sweep scan, summed across ALL namespaces. The namespace label is the sweeper's, not a tenant's — unlike the reclaim and error counters, which carry the namespace that owns each lease.",
	"xflow_lease_sweep_reclaimed_total":              "Leases reclaimed by the sweeper, partitioned by result.",
	"xflow_lease_sweep_errors_total":                 "Lease sweep errors, partitioned by reason.",
	"xflow_lease_sweep_repair_total":                 "Lease sweep repair attempts, partitioned by labels.",
	"xflow_lease_sweep_repair_duration_seconds":      "Duration of lease sweep repair operations.",
	"xflow_lease_sweep_repair_reconciled":            "Number of leases reconciled in the last sweep repair run.",
	"xflow_lease_maintenance_pass_total":             "Background maintenance passes over shared lease state, partitioned by pass (repair/legacy_lease_meta/stranded_lease/dead_queued_assignment/orphaned_handoff/execution_deadline) and outcome (ran/error/skipped_not_leader/skipped_cadence/unsupported). Only outcome=ran means the pass did its work, and it is counted whether or not anything was released — so outcome=ran with a flat xflow_lease_maintenance_released_total is \"ran and released nothing\", while a pass with no ran series at all never ran. The skipped_* outcomes name the gate that stopped it: leadership (a non-leader replica is a legitimate permanent skip) or the pass's own cadence. unsupported means the deployment cannot run the pass at all — the backend/directory does not implement the capability, or, for orphaned_handoff, the host wired no reaper. Before this series those three states were all silence: the passes reported only through an optional logger, which a host that injects none never sees. The namespace label is the sweeper's own context, not a tenant's — these passes span every namespace.",
	"xflow_lease_maintenance_released_total":         "Records released, reaped, reclaimed or reconciled by a background maintenance pass, partitioned by the same pass values as xflow_lease_maintenance_pass_total. Incremented once per pass that ran (outcome ran/error), including by zero, and not at all for a skipped pass. Per pass: repair counts lease-index entries reconciled, legacy_lease_meta counts orphaned pre-U-7 lease-metadata entries reaped, stranded_lease counts 'leased' assignments released whose lease metadata had expired, dead_queued_assignment counts 'queued' assignments removed whose execution was gone, orphaned_handoff counts handoff claims settled whose owning runner had stopped polling (requeued when the engine held no lease, dropped when it held no execution), execution_deadline counts executions timed out (or whose interrupted timeout cascade was finished) because their settings.timeout deadline passed. Read its rate as the arrival rate of the shape that pass drains; each of these passes is bounded by a batch, so a rate pinned at the batch size means the backlog is not being kept up with.",
	"xflow_lease_maintenance_candidates_total":       "Candidate records a background maintenance pass inspected, partitioned by the same pass values as xflow_lease_maintenance_pass_total. Incremented once per pass that ran (outcome ran/error), including by zero, and not at all for a skipped pass. Per pass, this is what the pass discovered in the shape it drains: legacy_lease_meta counts every field its HSCAN read from the pre-U-7 lease-metadata hash, which is that shape in its entirety; stranded_lease counts the 'leased' assignments its per-runner walks found plus the handoff-ledger records still marked finalized; dead_queued_assignment counts the assignment-state entries whose recorded state is 'queued', deliberately not every entry the hash holds, because an entry in another state is not a candidate of that shape; orphaned_handoff counts the handoff claims whose owning runner was gone and whose resolver token the pass took, which is narrower than the ledger it scans — an entry owned by a live runner, or not yet recoverable, is not this pass's shape; execution_deadline counts the executions past their deadline it attempted to expire, not the ones it skipped because an earlier failure or a canceling state set them aside for a window. Read it against xflow_lease_maintenance_released_total, which is the only thing that makes either number interpretable: a pass inspecting far more than it releases is releasing only a small part of its own candidate set, which is a stale index or a scope wider than the shape the pass exists to drain, and it is equally what a batch-capped pass looks like when the batch is smaller than the backlog. Most inspected entries of dead_queued_assignment are expected NOT to be released on a healthy fleet — that pass walks the head of a live queue — so read its ratio only against whether the queue is converging. pass=repair is deliberately absent: that capability lives in the backend state store and reports a reconciled count but no candidate count, so a zero there would be an invented measurement rather than an observation.",
	"xflow_execution_deadline_expired_total":         "Executions a deadline pass drove into the timeout terminal state because their settings.timeout deadline passed, partitioned by source (the observer that made the transition; sweeper is the control-plane deadline pass, embedded is the built-in sweeper of a deployment that has no control plane, such as NewLocal or an embedded NewCluster) and by the execution's own namespace. It counts deadline-pass transitions only: the same terminal state is also written when a node timeout committed by the task-commit path, a runner-reported node timeout, a group timeout, a map batch body timeout, or a parked sub-workflow wait is settled as the execution's own timeout once settings.timeout is reached, and those write it without a deadline sweep, so they never reach this series — xflow_execution_completed_total{status=\"timeout\"} spans every mechanism that expires an engine-driven execution when its hooks are wired, and xflow_lease_maintenance_released_total{pass=execution_deadline} counts what the control-plane pass itself released, an interrupted cascade it finished included. Only a call that performed the transition counts: an execution a sweeper call merely finished the cascade of (an earlier call wrote the timeout and failed part-way) is not counted again. That rule is one caller's view, and for the transitions a deadline pass does observe the series is at-least-once, not exactly-once: two calls racing on one execution can each read back the timeout state as their own write and each count the transition (several embedded sweepers sharing one store, for example), so the embedded source can exceed the number of expiries that pass drove. It is under-counted when an expiry's first call errors before returning, when no observer is installed to report an embedded transition, and for every commit-path transition listed above, which never reaches this series. A queued submission that gave up on its queue_timeout is a different mechanism and is not counted.",
	"xflow_orphan_reclaimed_total":                   "Executions a concurrency-orphan reclaim converged, partitioned by kind (running/queued: the live status the execution was reclaimed from; missing: its execution record was already gone and only a dangling concurrency member remained) and reason (the path that asked for it: sweep is the periodic maintenance pass, promotion is a concurrency promotion reaping work that could not start, cancel is Cancel's self-heal of a torn execution, operator_reset is the explicit POST /v1/workflows/{name}/concurrency/reset with apply=true). Only applied transitions count: a dry-run preview answers candidates in the response and never moves this series. kind=missing is a member removal whose SQL row is converged directly; no Redis status is invented. The automatic judgement's age guard is anchored on the newer of the execution's status-transition clock and its node activity clock (the latest node lease acquisition, lease renewal, or accepted node commit), so an execution that is working between leases is not old merely because its status has not moved; an activity inside the grace blocks sweep and force alike, and only include_live lifts it. reason=operator_reset with kind=running/queued is the only way a live execution that still had a graph is terminated here (the reset's include_live path), and the execution's durable error text is operator_reset so it stays distinguishable from an automatic orphan repair. A reset that only reclaims orphans reports reason=operator_reset with the orphan evidence, at-least-once under retries.",
	"xflow_node_started_total":                       "Nodes that started execution.",
	"xflow_node_skipped_total":                       "Downstream units a scheduling transition resolved as skip rather than execute, partitioned by the flow that decided it (entry/advance/group) and the skipped node. A skip is not a silent drop — it leaves a durable TaskTypeNodeSkip outbox intent and the position advances past the branch — but nothing else makes it visible: no error is raised, and the consumer-lag signal points the WRONG way, because consuming the batch and advancing past it makes lag decrease while the data never arrives. Alert on any nonzero rate on a workload that must not lose data.",
	"xflow_merge_cancel_incomplete_total":            "Nodes a fired merge's on_others: cancel scan could not retire, partitioned by node. The scan's own fenced commit or the fence's refusal settles every other closure node (already terminal, never scheduled, mid-skip — all nothing-to-do), so a nonzero value means the v1-excluded residue: a Waiting row hanging on a sub-workflow or expansion, or a group unit blocking the merge. Those keep the execution from converging until its timeout sweeps them. Alert on any nonzero rate.",
	"xflow_node_completed_total":                     "Nodes that completed execution.",
	"xflow_node_duration_seconds":                    "Wall-clock duration of node execution.",
	"xflow_node_suspended_total":                     "Nodes that suspended pending async completion.",
	"xflow_node_timed_out_total":                     "Nodes that exceeded their timeout.",
	"xflow_node_timeouts_total":                      "Node executions terminated for exceeding their deadline. Distinct from xflow_node_timed_out_total, which counts SUSPENDED nodes whose park timer fired and which wake normally.",
	"xflow_node_timeout_abandoned":                   "Handlers whose deadline passed but which have not returned. Should fall back to zero; a persistently non-zero value means a node type ignores ctx.",
	"xflow_node_execution_duration_seconds":          "Wall-clock duration of one handler invocation.",
	"xflow_node_retried_total":                       "Nodes retried after a failure.",
	"xflow_node_starts_swept_total":                  "Node start times discarded by the age sweep instead of by a completion or an execution end. Should stay at zero: reaching it means a node started and nothing ever reported what became of it or of its execution, so xflow_node_duration_seconds is quietly missing those observations. Carries a namespace label (the namespace the dropped start ran in, recorded once per execution; \"default\" when its context named none); the deployment-wide figure is sum without(namespace).",
	"xflow_subgraph_node_started_total":              "Nodes that started execution inside a map body item or a group member. Counted separately from xflow_node_started_total because one outer execution fans out to one inner execution per item.",
	"xflow_subgraph_node_completed_total":            "Nodes that completed execution inside a map body item or a group member. Not included in xflow_node_completed_total.",
	"xflow_subgraph_node_duration_seconds":           "Wall-clock duration of a node running inside a map body item or a group member.",
	"xflow_subgraph_node_suspended_total":            "Nodes inside a map body item or a group member that suspended pending async completion.",
	"xflow_subgraph_node_timed_out_total":            "Nodes inside a map body item or a group member that exceeded their timeout.",
	"xflow_subgraph_node_retried_total":              "Nodes inside a map body item or a group member that were retried after a failure.",
	"xflow_subgraph_execution_completed_total":       "Inner executions completed, partitioned by terminal status. One map over N items produces N of these and one xflow_execution_completed_total, so this counts items, not workflow runs.",
	"xflow_subgraph_node_starts_swept_total":         "Inner-execution node start times discarded by the age sweep. Same defect signal as xflow_node_starts_swept_total, for the inner engine. Carries a namespace label (the namespace the dropped start ran in, recorded once per execution; \"default\" when its context named none); the deployment-wide figure is sum without(namespace).",
	"xflow_outbox_retries_total":                     "Outbox message dispatch retry attempts.",
	"xflow_outbox_dead_letters_total":                "Outbox messages sent to the dead-letter queue.",
	"xflow_outbox_dead_letters":                      "Current count of outbox messages in the dead-letter queue.",
	"xflow_outbox_dead_letters_replayed_total":       "Dead-letter messages replayed back to the ready set, partitioned by outcome.",
	"xflow_outbox_pending":                           "Current count of outbox messages pending dispatch.",
	"xflow_outbox_ready":                             "Outbox messages due for dispatch right now, from the dispatcher's last backlog scan. The due-now subset of xflow_outbox_pending: pending also counts entries a live deliverer has leased and entries waiting out a retry backoff, neither of which this tick could hand to the queue. Large pending with small ready is a backlog of future work; pending large and comparable to ready is a backlog dispatch is failing to clear.",
	"xflow_outbox_drain_discovered":                  "Executions the most recent outbox drain discovered with ready work. A gauge of the last pass, not a counter, so a drop after the backlog clears is the healthy reading. Persistently zero or flat while xflow_outbox_ready is non-zero means discovery is not finding the backlog: on a keyspace-scanned store, raise the discovery page (engine.WithOutboxDiscoveryPage). Without this series an operator had no way to see that at all.",
	"xflow_outbox_drain_duration_seconds":            "Wall-clock duration of one whole outbox drain: discovery, the flush of every execution the page yielded, and the throttled backlog scan. A drain that routinely exceeds the dispatcher's tick interval means the loop is running back to back, so dispatch is bounded by its own work rather than by the tick.",
	"xflow_outbox_oldest_pending_age_seconds":        "Age of the oldest pending outbox message.",
	"xflow_blob_put_total":                           "Attempts to store a payload as a blob, partitioned by result: ok (stored and linked, so the reference went into state), too_large (the store refused the payload as over its size limit; permanent for that payload), error (any other failure, including a payload that stayed inline because every attempt to link it lost to the collector). A payload small enough to stay inline never reaches the blob store and is not counted, so this is store traffic, not write volume. A value outside this set is exported as unknown, which should stay at zero. Only registered once blob storage is enabled and the first payload has been externalized, so a deployment without it exports no series. Alert on a sustained error rate and on any too_large: the first means the store is failing writes, the second means payloads exceed what it accepts. No namespace label.",
	"xflow_blob_get_total":                           "Blob reads, partitioned by result: ok (bytes returned), missing (the blob does not exist: deleted by the collector or never written; permanent), corrupt (the stored bytes do not match their reference; permanent and never retried), namespace (the reference belongs to another namespace; permanent, an isolation fence rather than a fault), error (any other failure, transient or not; worth retrying). A value outside this set is exported as unknown, which should stay at zero. Only registered once blob storage is enabled and the first blob has been read, so a deployment without it exports no series. Alert on any corrupt or missing, which mean a task or execution can no longer be resolved, and on a sustained error rate. namespace should stay at zero. No namespace label.",
	"xflow_blob_gc_deleted_total":                    "Blobs the collector deleted: bytes and metadata removed because nothing references them any more. Added once per collector pass that deleted something; a pass that found no garbage adds nothing, so the series only exists after the first deletion. A rate near zero beside a growing object store means the collector is not keeping up or is not running. The collector sweeps every namespace in one pass, so there is no namespace label.",
	"xflow_blob_gc_skipped_generation_total":         "Blobs the collector found unreferenced but left in place because a writer took the object back between the collector's claim and its delete, so a newer generation fenced the deletion. No bytes were removed and the object stays live. Some are normal under write traffic; a sustained rate means writes and collection are repeatedly colliding on the same objects. Skipped passes are logged, not counted; failures are counted by xflow_blob_gc_failed_total. Only registered after the first fenced deletion. No namespace label.",
	"xflow_blob_gc_failed_total":                     "Blobs the collector failed to delete, plus collector passes that failed as a whole: a pass that could not delete some objects adds their count, and a pass that returned an error adds one more unless shutdown cut the pass short. Skipped passes are logged, not counted. Some failures are transient and the next pass retries them; a sustained rate means the store or index cannot delete, so bytes stay behind. Only registered after the first failure, so a healthy deployment exports no series. Alert on any growth: an object that keeps failing and a pass that cannot run at all both deserve a look. No namespace label.",
	"xflow_outbox_metrics_decode_failures_total":     "Pending outbox entries whose body the dispatcher's backlog scan could not decode, counted as growth of the scan's own reading: an undecodable entry is counted when the scan first meets it, a steady reading adds nothing (the same entry is met again by every later scan, so summing readings would turn one bad entry into a rate that only measures scan frequency), and a reading that falls just lowers the baseline so a later rise counts again. Net growth only, and the baseline is per process, so a restart counts entries that are still undecodable once more, and one bad entry leaving as another arrives between two scans is not seen. The entry envelope is written by this package, so the counter should never move; an increase means a body this reader cannot parse, typically an envelope format from a newer or older version in a mixed-version fleet. Such an entry still counts in xflow_outbox_pending but is left out of xflow_outbox_oldest_pending_age_seconds, which can under-report while any exist. The scan only looks at the first 16 entries (outboxMetricsHeadCap) at the head of each execution's queue, so undecodable entries beyond that are not seen, and a head that reorders (a lease or retry backoff moves entries) can show the same entry again and count it twice. Only registered once a scan has seen a failure, so a healthy deployment exports no series. Alert on any increase. Carries a namespace label.",
	"xflow_queue_depth":                              "Tasks sitting in a consumer queue, partitioned by queue and state (pending/active/retry), sampled on the queue-stats interval. This is the broker-side backlog: pending rising while active stays flat means consumption is not keeping up, and it is the only series that can show a completely stalled consumer — consumer-side observations only report tasks already consumed. Scheduled tasks are deliberately excluded: timers, suspend wakeups and retry backoff are legitimate park states, not backlog. Read it against xflow_task_delivery_lag_seconds and xflow_dispatch_dropped_total: depth shows the pressure, delivery lag shows how close the wait is to the execution TTL, and the drop counter shows when it crossed (reason=\"execution_gone\" while the measured age is still inside the retention window, reason=\"execution_unattributed\" once it passed). The queue label is the broker queue name: xflow:default and xflow:batch for a default-owning (or unconfigured) deployment, and xflow:default:ns:<namespace> and xflow:batch:ns:<namespace> for one that owns a single non-default namespace. Each deployment samples only its own queues and the series carries no namespace label, so it describes that deployment only; sum across deployments at query time for a fleet-wide view.",
	"xflow_queue_oldest_pending_age_seconds":         "Age of the oldest pending task in a consumer queue, partitioned by queue, sampled on the queue-stats interval. This is the queue-residency clock: the wait the head of the queue has already accumulated. When this age approaches the execution retention TTL (execTTL, or the transient active TTL), queued work is about to outlive its execution; past the TTL the drops move xflow_dispatch_dropped_total — reason=\"execution_unattributed\" once the measured age exceeds the retention window (late duplicates and true losses both land there), and reason=\"execution_gone\" only for drops whose measured age is still inside the window. This is the broker-side alerting signal for the condition, while the drop counter is the aftermath. Sampling failures simply produce no sample, so a gap means \"not measured\", never zero. The queue label is the broker queue name, suffixed per deployment exactly as for xflow_queue_depth; the series carries no namespace label and describes the sampling deployment only.",
	"xflow_outbox_errors_total":                      "Outbox dispatch errors, partitioned by operation.",
	"xflow_kafka_produce_errors_total":               "Failed producer-side enqueues on the Kafka task transport, partitioned by kind: queue_full (broker trouble that retrying can fix, reported to the outbox as backpressure so the entry waits and is retried without counting a delivery attempt), retryable (the same trouble on the direct enqueue path, which returns the broker's own error because no outbox entry stands behind the task), permanent (configuration, credentials, a missing topic or an oversized message: retrying cannot fix it, and the outbox dead-letters the entry after its attempt limit), caller (the enqueuing context itself ended; no broker fault), other (never reached the broker: an unencodable task, or a delay over MaxEnqueueDelay), unknown (a kind this adapter does not know; should stay at zero). Only registered when the Kafka transport is selected, and only failures are counted: a healthy transport exports no series. Alert on a sustained queue_full rate beside a growing xflow_outbox_pending, and on any permanent. No namespace label: the transport is per deployment.",
	"xflow_kafka_lag":                                "Records the consumer group of a Kafka task topic has not yet committed, partitioned by role (default, batch, delay; unknown for a role this adapter does not know, which should stay absent): the sum over the topic's partitions of the log end offset minus the group's committed offset, so records fetched but still being handled count. A group with no committed offset counts from where its reader starts. Sampled on the queue-stats interval by every consumer runner of the deployment, all reporting the same value. A sample that could not be read is skipped, so the series stays at its last value while a sampler runs and is absent until a first one succeeds; alert on its absence and on its growth. Not comparable to xflow_queue_depth, which is an Asynq queue state. Only registered when the Kafka transport is selected.",
	"xflow_kafka_dlq_depth":                          "Records the Kafka dead-letter topic holds right now: the sum over its partitions of the log end offset minus the first retained offset. Retention deletes old records, so this falls over time; it is the number of dead letters still visible, not the number that ever arrived. The topic is write-only in v1, so any sustained value above zero is tasks the consumer gave up on and nothing will redeliver. Sampled on the queue-stats interval by every consumer runner of the deployment. Only registered when the Kafka transport is selected.",
	"xflow_report_rejections_total":                  "Runner result reports rejected by the report path, partitioned by the fence that rejected them (reason=directory_unavailable/directory_lease_not_found/directory_immutable_mismatch/engine_stale_token). Every one of these is an HTTP 409, so before this series the two structurally different causes were indistinguishable: a directory that could not resolve the lease, versus an engine that refused a token the directory HAD resolved. Read xflow_lease_view_divergence_total beside it.",
	"xflow_lease_view_divergence_total":              "Engine-rejected result reports where the directory still resolved the SAME lease the runner echoed (same assignment, same lease id, same token) when the commit was fenced. The directory record is real and the engine's node has moved past it, so the two lease views disagree for one assignment. Read against xflow_report_rejections_total{reason=\"engine_stale_token\"}: they should match while the directory record survives the commit, and a shortfall means the directory let the lease go between the report's lookup and its commit. A non-zero rate is the state the R6 409 investigation could not observe: nothing logs it and it surfaces only as a bare 409.",
	"xflow_runner_auth_decisions_total":              "Runner authorization decisions, partitioned by result and auth mode.",
	"xflow_runner_claim_reclaimed_total":             "Runner claims reclaimed from stale leases.",
	"xflow_runner_descriptor_rejected_total":         "Runner-reported node descriptors dropped at registration, partitioned by reason. The registration itself always succeeds, so without this series an over-limit, malformed, or unentitled descriptor payload is visible only in the warning log.",
	"xflow_runner_descriptor_conflicts":              "Versions of a runner-reported node type whose live reporters disagree on the descriptor, per node type. The most recently registered runner's descriptor is served; a mixed-version rolling deploy is the usual cause, and bumping the node version is the durable fix. 0 means consistent.",
	"xflow_runner_control_transitions_total":         "Runner drain and resume operations, partitioned by bounded action and durable result.",
	"xflow_runner_draining_count":                    "Number of runners whose desired control state is draining, across every drain phase.",
	"xflow_runner_drain_duration_seconds":            "Elapsed time for drains that reached the complete phase.",
	"xflow_runner_drain_blockers":                    "Fleet-wide drain blockers, partitioned by bounded blocker kind.",
	"xflow_runner_lease_replayed_total":              "Runner leases replayed after a reclaim.",
	"xflow_runner_up":                                "1 when the runner is live by the control plane's heartbeat TTL, 0 when its last report is retained but the runner is judged dead.",
	"xflow_runner_metrics_last_report_age_seconds":   "Seconds since the server received this runner's most recent metrics report.",
	"xflow_runner_metrics_received_total":            "Runner metrics reports accepted and stored, partitioned by runner.",
	"xflow_runner_metrics_rejected_total":            "Runner metrics reports or metric families rejected, partitioned by runner and reason.",
	"xflow_runner_metrics_inbox_size":                "Number of runners with a retained metrics report in the inbox.",
	"xflow_runner_metrics_gather_errors_total":       "Errors swallowed while gathering proxied runner metrics, partitioned by reason. Non-zero means some runner series are missing from /metrics.",
	"xflow_runner_metrics_reports_total":             "Metrics reports this runner attempted to ship to the server, partitioned by result.",
	"xflow_runner_metrics_report_bytes":              "Size of the gzip-compressed metrics payloads this runner shipped.",
	"xflow_native_invocations_total":                 "xflow.native invocations, partitioned by mode and outcome (ok, guest_error, timeout, oom, canceled, limit_exceeded, exec_failed, protocol, invalid, artifact, sandbox, error).",
	"xflow_native_duration_seconds":                  "Wall-clock duration of one xflow.native invocation, including artifact install and sandbox start, by mode and outcome.",
	"xflow_native_cpu_seconds":                       "CPU time used by the sandboxed process tree of one xflow.native invocation (cgroup cpu.stat usage_usec), by mode.",
	"xflow_native_memory_peak_bytes":                 "Peak memory of the sandboxed process tree of one xflow.native invocation (cgroup memory.peak), by mode. Compare with the node's resources.memory to size limits.",
	"xflow_native_oom_kills_total":                   "xflow.native invocations whose sandboxed process was killed by the memory cgroup, by mode.",
	"xflow_script_execute_total":                     "Script execution attempts, partitioned by result.",
	"xflow_script_execute_duration_seconds":          "Wall-clock duration of script execution.",
	"xflow_script_output_bytes":                      "Size of script stdout output in bytes.",
	"xflow_script_batch_serial_fallback_total":       "Batch-shaped script inputs evaluated one record at a time, partitioned by language and runtime, because the engine implements no batch fast path. Today that is every runtime except wasm/wazero-reactor, which means a batch trigger's throughput on wazero or goja is bounded by the single-record cost and the batch duration histogram alone cannot say why. Non-zero on the wasm runtime is the signal to move that node to runtime=wazero-reactor.",
	"xflow_subgraph_item_failures_total":             "Map/subgraph items that failed under continue_on_error, partitioned by workflow and node. Without this series that switch is silent: a failed item leaves a placeholder the downstream filter removes, the batch commits, and the execution reports Success — so a node steadily losing records looks healthy.",
	"xflow_supply_age_seconds":                       "Age of the STALEST active wasm reactor content in this process. It is a max across modules, not a per-module series: the gauge carries no module identity, so reporting per module would leave whichever module executed last overwriting the rest. A source that stopped updating leaves this climbing.",
	"xflow_supply_fetch_total":                       "Supply content fetch attempts, partitioned by supply name, result, and source (admission, hint, or poll). A poll rate that tracks the hosted supply count is the TTL poll working as designed; a fleet where nearly every fetch is a poll is one whose heartbeat hints are not landing.",
	"xflow_supply_pull_fetch_total":                  "Supply content fetches made by this runner from a declared pull source (xflow.supply.http), by result. Distinct from xflow_supply_fetch_total, which counts every fetch the gate asked for: this series is the external source's health, and a rising error rate here means the sources these runners pull from are down, slow, refusing credentials, or blocked by the allowlist — none of which the control plane can see.",
	"xflow_supply_hint_read_errors_total":            "Supply reads that failed while the control plane computed heartbeat hints, partitioned by namespace and cause. The expected not-found case is excluded. A nonzero rate means one or more runners are not being told about a supply they host a consumer for, so they keep serving last-good content; the HTTP GET for the same row answers 500.",
	"xflow_supply_not_ready":                         "Whether an activation is currently being declined for a missing required supply, per workflow and supply.",
	"xflow_supply_unavailable_serving":               "Whether a supply is serving traffic with content that was never successfully fetched (require_ready:false).",
	"xflow_supply_consumers":                         "Number of in-process consumers registered for a supply, partitioned by namespace and supply name. Supply identity is (namespace, name), so the same node name in two namespaces is two series.",
	"xflow_trigger_messages_discarded_total":         "Trigger messages consumed but never emitted, partitioned by topic and reason (schema/schema_fail/buffer_overflow). A nonzero rate is data loss for schema and buffer_overflow, NOT for schema_fail: on_invalid=fail refuses the commit and holds the partition instead (reported on xflow_trigger_consumption_blocked), so the record is left for redelivery and is not a drop — the per-message path counts it once per record, the aggregate path once per retry attempt. buffer_overflow is the permanent kind: the aggregator dropped a message it had already read and the commit frontier still advances past it, so nothing redelivers it. That is the default (on_overflow=discard); a topic that cannot afford it sets on_overflow=block (which trades this series for xflow_trigger_consumption_blocked) or on_overflow=dead_letter (which trades it for xflow_trigger_messages_dead_lettered_total, because the record is republished rather than dropped).",
	"xflow_trigger_messages_dead_lettered_total":     "Dead-letter publish attempts, partitioned by topic and result (ok/error). Counts all three dead-letter axes: message_schema's on_invalid=dead_letter (records that failed validation), the aggregator's on_overflow=dead_letter (records the buffer was at its cap for), and emit_retry's on_failure=dead_letter (records the legacy emit path could not deliver within its retry budget). The axis is in the published record's xflow-dlq-reason header, not in a label, so the label set stays bounded. An error rate means the record is NOT parked: the source partition holds on that record and the publish is retried, so no later offset can commit past it — an in-place retry, not a broker redelivery (which happens only across a restart or rebalance).",
	"xflow_trigger_batches_flushed_total":            "Batches that attempted to leave a trigger aggregator, partitioned by topic and what triggered the flush (size/timeout/idle/close).",
	"xflow_trigger_batch_flush_outcomes_total":       "How those flush attempts ended, partitioned by result (ok/error). Divided by xflow_trigger_batches_flushed_total this is the retry rate.",
	"xflow_trigger_batch_size":                       "Distribution of trigger batch sizes in records. A mix dominated by timeout flushes means the batch is configured larger than the traffic.",
	"xflow_trigger_batch_admissions_total":           "Control-plane responses to batch admission, partitioned by state and reason. Delivery is at-least-once, so duplicates are expected; the conflict rate is how often a redelivered batch re-executes. state is one of accepted/duplicate/conflict/refused/error: refused means the workflow's concurrency policy declined the batch (reason narrows it to concurrency_limit or queue_full), nothing was persisted, and the offsets are held back for retry — a throttle, not a fault.",
	"xflow_trigger_fire_dropped_total":               "Firings of a time-based trigger (cron firing or timer tick) that produced no execution, partitioned by reason. refused is the workflow's OWN limit declining the firing, on either hosting path (the control plane's admission response, or the embedded engine's concurrency limit): the schedule is fine and the workflow is busy, so a rate tracking a workload's peak is expected and the fix is capacity or a queue mode. overlap is the cron trigger's overlap policy holding a firing back while the run it started last is still going — the parameter working, not a fault. transport (admission failed after the bounded retries) and emit_error (the engine would not take the submission) are the trigger failing to get its work in at all: any sustained rate of those two is lost work, and they are the ones to alert on. A dropped firing leaves no other trace of the drop: the trigger's watermark says only that the instant passed, and a firing that never ran creates no execution to inspect.",
	"xflow_trigger_consumer_lag":                     "Records between a partition's last fetched offset and the broker's high-water mark. Only meaningful alongside xflow_trigger_last_fetch_timestamp_seconds: it stops advancing when the consumer stops fetching, so a stalled consumer reports its last healthy value.",
	"xflow_trigger_last_fetch_timestamp_seconds":     "Unix time of the most recent fetch on this partition. time() minus this is consumer staleness, and it is the guard that keeps a frozen lag gauge from reading as healthy.",
	"xflow_trigger_consumption_blocked":              "Whether this partition has stopped consuming to avoid dropping records, per topic and partition. 1 means one of five conditions holds it: the aggregator is at its buffer cap under on_overflow=block; it is holding a record whose on_overflow=dead_letter publish has not succeeded; it is holding a per-record entry seed the workflow's concurrency policy refused; a legacy emit failed and is being retried (emit_retry, including its dead-letter phase); or a schema-invalid record is held under message_schema's on_invalid=fail, or while its on_invalid=dead_letter republish keeps failing. The last three retry that same record with backoff rather than stepping over it, so no later offset commits past it. Either way the shared reader has stopped fetching for the WHOLE assignment until this partition progresses. The refusal case is the one waiting on the CONTROL PLANE rather than on this process, and its reason is on xflow_trigger_batch_admissions_total's state=refused. Neither lag gauge can report any of them: a partition that stopped fetching stops sampling lag, so it holds its last healthy value.",
	"xflow_trigger_offset_commit_duration_seconds":   "Wall time blocked in the call that advances the committed offset, per topic and result (ok/error). This is the trigger's only WAITING metric, and it paces the pipeline. Despite the name it is NOT broker latency: commits are synchronous (CommitInterval=0, so the offset follows the side effect) and every partition of a Reader queues onto ONE channel drained by ONE goroutine, so this is mostly time spent waiting behind the other partitions. A high value means commit concurrency, not the brokers. Not to be confused with xflow_commit_outcomes_total, which is the execution layer's commit and carries no topic.",
	"xflow_trigger_offset_commit_size":               "Offsets carried by a single commit, per topic. Read against xflow_trigger_offset_commit_duration_seconds: because the commit rate is capped by one serial goroutine and does not scale with partitions, consumed throughput is that capped rate times this value — which makes this the only term the aggregate's max_size can move. Expect it to exceed max_size, since a partition waiting in the commit queue keeps buffering and carries the backlog on its next commit.",
	"xflow_wasm_config_rule_count":                   "Total rules across every active wasm reactor config in this process, summed over modules for the same reason xflow_wasm_instance_total is. Absent entirely while any resident module's config shape is unrecognized, so a partial sum is never published as a whole one.",
	"xflow_wasm_config_generation":                   "OLDEST SupplyResource revision still serving across the process's wasm reactor configs. The minimum, so a rollout reads as complete only once every module has moved; modules on the legacy globals path carry no revision and are excluded.",
	"xflow_wasm_pool_swap_total":                     "wasm reactor pool config swap attempts, partitioned by result (applied/rejected).",
	"xflow_wasm_pool_swap_duration_seconds":          "Duration of a wasm reactor pool rebuild-and-swap.",
	"xflow_wasm_instance_total":                      "Total resident wasm reactor pool instances across all engines (state=ready).",
	"xflow_wasm_instance_recycled_total":             "wasm reactor pool instances torn down, partitioned by cause.",
	"xflow_wasm_pool_borrow_wait_seconds":            "Time a caller waited to borrow a free wasm reactor pool instance.",
	"xflow_wasm_eval_stdin_bytes":                    "Size of the payload handed to one wasm eval, by workflow and node. The only view of the TAIL: this distribution is heavy-tailed, so a mean hides where the cost actually goes. Read next to xflow_wasm_eval_duration_seconds — a size that climbs on its own is a redundant copy leaking into the payload. An empty node label means the eval did not come through a script node and nothing named it.",
	"xflow_wasm_eval_duration_seconds":               "Wall-clock duration of one wasm eval, by workflow and node, dominated by the guest re-parsing stdin inside the sandbox. It normally tracks xflow_wasm_eval_stdin_bytes; climbing while size holds flat is contention or oversubscription, not bigger work. Sum by node to find which script node a runner is actually spending its CPU on — without that label the nodes sharing a runner are one series.",
	"xflow_wasm_module_compile_total":                "wasm module compile cache outcomes, partitioned by result (hit/miss).",
	"xflow_wasm_engine_total":                        "Compiled wasm modules resident in this process after the most recent reclamation pass. This is the number the artifact upload path can grow without bound if reclamation is disabled (XFLOW_WASM_ENGINE_IDLE_TTL=0): each resident module holds its compiled form plus a pool of GOMAXPROCS instances. Reported only when a sweep runs, so a process that has compiled nothing publishes no series.",
	"xflow_param_validation_skipped_total":           "Nodes the control plane's ParamSpec validator skipped at workflow registration or inline execution because their type is not registered in the server process, partitioned by type. Skipped nodes are never rejected, so a nonzero rate means validation coverage is partial: a custom type registered only on runners, or a mistyped type the compiler will not catch either.",
	"xflow_workflow_registration_total":              "Workflow registration attempts on the control plane's registration path (POST/PUT /v1/workflows and the in-process Server.AddWorkflow/ReplaceWorkflow), partitioned by operation (add/replace/replace_by_id) and outcome (registered/invalid_definition/conflict/error). A registration that fails at startup leaves the host process up, its own HTTP API working, and its xflow runner surface answering 503 forever — before this series nothing in /metrics said so. Alert on the ABSENCE of outcome=\"registered\" in a process that should have registered one, or on any non-zero invalid_definition/conflict rate: those two are deterministic, so retrying them is noise and the definition or the key has to change. Only outcome=\"error\" (backend or transport, including a context deadline) is worth retrying, which is what xflow.IsRetryableRegistrationError tells a host.",
}

func helpText(name string) string {
	if help, ok := metricHelp[name]; ok {
		return help
	}
	return "xflow metric " + name
}
