package engine

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/xbcio/xflow/engine/graph"
	"github.com/xbcio/xflow/internal/graphcache"
	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/types"
)

// ErrSignalConsumed is returned when a signal revocation fails because the
// signal was already consumed by a suspended node or was never delivered.
var ErrSignalConsumed = errors.New("signal already consumed or not found")

// ErrExecutionInactive is returned when a runner-facing operation targets an
// execution that has already completed, was canceled, or has been cleaned up.
var ErrExecutionInactive = errors.New("execution inactive")

// ErrExecutionNotFound is returned when a user-facing operation targets an
// execution that does not exist in the caller's state namespace.
var ErrExecutionNotFound = errors.New("execution not found")

// ErrEntryNotFound is returned when Invoke targets a graph entry that does not
// exist in the compiled workflow.
var ErrEntryNotFound = errors.New("entry not found")

// ErrFAFRequiresDirectDispatch is returned when a zero-persistence FAF graph
// is sent through the durable engine submission path. Callers must use the
// local SDK's direct FireAndForget entry point instead; Submit and Invoke must
// never create an execution snapshot, outbox entry, lease, or result state for
// a FAF graph.
var ErrFAFRequiresDirectDispatch = errors.New("faf workflow requires direct non-persistent dispatch")

// ErrInvalidLeaseToken is returned when a runner commits with a stale or
// unknown lease token.
var ErrInvalidLeaseToken = errors.New("invalid lease token")

// ErrGroupLeaseNotSupported is returned when a node-only operation is handed a
// group lease. A group unit leases through its own state
// (group:<unitIdx>:status/meta), not through the entry node's; sending it down
// the node path fences against a node that never entered "running". Today this
// is a deliberate refusal, not the accidental stale-token rejection the node
// path would produce — the difference matters because a stale-token error
// tells the caller to retry, while a group lease must not be retried on the
// node path.
var ErrGroupLeaseNotSupported = errors.New("operation does not support group leases")

// ErrSuspendUnsupported is returned when a runtime mode disables suspend nodes.
var ErrSuspendUnsupported = errors.New("xflow: suspend nodes are unsupported in transient execution mode")

// ErrLeaseAlreadyActive is returned when a task already has an unexpired
// running lease. Callers should retry after the lease is committed or reclaimed.
var ErrLeaseAlreadyActive = errors.New("lease already active")

// ErrLeaseNotRecoverable reports that no current, replay-safe lease exists for
// a task. It is distinct from ErrExecutionInactive so control-plane recovery
// can requeue a still-running assignment without treating the workflow as
// terminal.
var ErrLeaseNotRecoverable = errors.New("lease is not recoverable")

// Option configures an Engine at construction time.
type Option func(*Engine)

// WithDiagnosticSnapshots enables (or disables) the opt-in diagnostic
// snapshots: a sanitized copy of each node's resolved input and a bounded
// attempt history.
//
// It is OFF by default and that default is load-bearing. When disabled, the
// engine never type-asserts or calls the diagnostic capability, so the hot
// lease/commit path performs zero extra Redis or memory writes and no
// serialization work. A deployment that wants `?include=inputs,history` turns
// it on explicitly; the data is then bounded per node (MaxDiagnosticAttempts,
// MaxDiagnosticSnapshotBytes) and stored outside `node:<name>:meta`.
func WithDiagnosticSnapshots(enabled bool) Option {
	return func(e *Engine) { e.diagnosticSnapshots = enabled }
}

// WithHooks sets the lifecycle hook receiver.
func WithHooks(h Hooks) Option {
	return func(e *Engine) { e.hooks = h }
}

// WithLogger sets the logger.
func WithLogger(l Logger) Option {
	return func(e *Engine) { e.logger = l }
}

// WithGraphCache bounds the engine's process-local decoded-graph cache.
//
// Every replica that executes any node of an execution caches that execution's
// graph, but only the replica applying its terminal transition evicts it; the
// others would pin it until restart. maxBytes caps the estimated heap footprint
// and idleTTL drops entries no task has touched for that long — a miss simply
// re-loads the graph from the state store.
//
// maxBytes <= 0 and idleTTL <= 0 disable the respective bound. Omitting the
// option keeps graphcache.DefaultMaxBytes / DefaultIdleTTL.
func WithGraphCache(maxBytes int64, idleTTL time.Duration) Option {
	return func(e *Engine) {
		e.graphCacheMaxBytes = maxBytes
		e.graphCacheIdleTTL = idleTTL
	}
}

// WithDefaultLeaseTTL overrides the default deadline applied to every issued
// task lease. Runners must finish (and call CommitTaskResult or
// ReportResult) before IssuedAt+TTL or the lease sweeper will reclaim the
// task. A non-positive value disables the feature (no deadline, no sweep).
func WithDefaultLeaseTTL(ttl time.Duration) Option {
	return func(e *Engine) { e.defaultLeaseTTL = ttl }
}

// WithDefaultNodeTimeout overrides the bound applied to a node that declares no
// Timeout of its own.
//
// d == 0 DISABLES the default entirely: unconfigured nodes become unbounded,
// which is exactly the pre-timeout behaviour this feature exists to end. That
// inverts NodeDef.Timeout's own zero ("not configured") on purpose -- an option
// caller is stating an intent, not leaving a field blank. It exists so a
// deployment that cannot accept the behaviour change can roll back without
// first rewriting workflow data; reach for a larger d before reaching for 0.
func WithDefaultNodeTimeout(d time.Duration) Option {
	return func(e *Engine) { e.defaultNodeTimeout = d }
}

// WithOuterDeadline sets an absolute upper bound on every lease this engine
// issues. BuildTaskLease and RecoverTaskLease clamp ExecutionDeadline to the
// earlier of the member's own stamped deadline and this bound. Used by the
// sub-graph executor to propagate the group's deadline to its members: the
// member handler's context starts from context.Background() (memory_queue.go
// worker goroutines must not inherit the submitter's cancellation), so the
// deadline cannot travel as context lineage -- it travels as data through the
// lease.
//
// A zero value (the default) means no outer bound; member deadlines apply
// unchanged.
func WithOuterDeadline(t time.Time) Option {
	return func(e *Engine) { e.outerDeadline = t }
}

// WithArtifactUseCollector gives this engine the host-side collector that node
// handlers record resolved artifact digests into. Set per batch by the subgraph
// executor, not at engine construction: like outerDeadline it exists because the
// local queue's worker starts from context.Background(), so what has to travel
// is the VALUE, not the context lineage. The engine stamps it onto every lease
// it builds; execution/runner.go re-seeds it onto the handler's ctx.
//
// Nil is the normal case: an engine nobody is collecting for stamps nil leases
// and every Record call downstream is a no-op on a nil receiver.
func WithArtifactUseCollector(c *types.ArtifactUseCollector) Option {
	return func(e *Engine) { e.artifactUses = c }
}

// WithNamespace stamps this engine's namespace onto every lease it issues
// (BuildTaskLease, RecoverTaskLease, BuildSubgraphLease). It exists for
// single-namespace embedded engines — the SDK's NewLocal in a process whose
// xflow.namespace is set — where nothing else can supply one: the local
// queue's worker starts from context.Background(), so the submitting
// request's namespace cannot travel as context lineage, and unlike the
// distributed control plane there is no claim record to read it from.
// Without it, lease.Namespace stays empty and execution/runner.go falls back
// to namespace.Default for SetNamespace, which resolves $supplies and the
// artifact-reference check against the Default tenant in a process whose
// supplies and artifacts live under a dedicated one.
//
// Empty (the default) leaves leases unstamped, preserving the deployed
// multi-namespace behaviour where the control plane sets lease.Namespace
// per claim: a whole-engine stamp would collapse per-tenant routing to one
// value. Read at lease-build time; not mutated afterwards.
func WithNamespace(ns namespace.Namespace) Option {
	return func(e *Engine) { e.namespace = ns }
}

// WithSuspendDisabled makes runtime suspend requests fail the leased task
// instead of parking it. If err is nil, ErrSuspendUnsupported is used.
func WithSuspendDisabled(err error) Option {
	return func(e *Engine) {
		e.suspendDisabled = true
		if err == nil {
			err = ErrSuspendUnsupported
		}
		e.suspendDisabledErr = err
	}
}

// WithSubWorkflowResolver wires the resolver an xflow.subworkflow node uses at
// dispatch to fetch the target workflow revision its compiled binding pinned.
//
// Without one, a graph containing sub-workflow nodes is refused at submission
// (ErrSubWorkflowUnsupported) rather than run: the resolver is both how the
// child execution gets its graph and how the pinned definition hash is
// re-verified before the child starts, so there is no reduced mode to fall back
// to. The compile-time half of the same dependency is
// graph.CompileWithResolver, which records the pin this resolver later serves.
func WithSubWorkflowResolver(r graph.SubWorkflowResolver) Option {
	return func(e *Engine) { e.subWorkflowResolver = r }
}

// WithMaxSubWorkflowDepth overrides the runtime bound on sub-workflow
// child-execution nesting depth. The default is
// graph.DefaultMaxSubWorkflowDepth; choose values by that constant's reasoning
// (a bound no real orchestration reaches, and not an unlimited one).
//
// Values below 1 are ignored rather than clamped: zero would refuse every
// sub-workflow node, which is a deployment that should say so by not wiring a
// resolver at all, not by silently configuring a bound of zero.
func WithMaxSubWorkflowDepth(depth int) Option {
	return func(e *Engine) {
		if depth > 0 {
			e.maxSubWorkflowDepth = depth
		}
	}
}

// WithMaxActiveExecutionsPerNamespace caps the number of active executions one
// namespace may have on this engine instance. Zero (the default) disables the
// ceiling.
//
// The count is process-local, like the API admission layer's local rate mode:
// it bounds one replica's share of a tenant's work. A slot is taken before the
// execution is persisted (a refused submission leaves nothing behind) and
// released when the execution's records are evicted, which every terminal path
// performs. A non-positive value disables the ceiling; it is never interpreted
// as "refuse everything".
func WithMaxActiveExecutionsPerNamespace(n int) Option {
	return func(e *Engine) {
		if n > 0 {
			e.maxActivePerNamespace = n
		}
	}
}

// DefaultLeaseTTL is the lease deadline applied when an Engine is constructed
// without an explicit override. It is intentionally short enough that crashed
// runners are reclaimed within a minute while leaving slow handlers (e.g.
// HTTP timeouts) headroom.
const DefaultLeaseTTL = 60 * time.Second

// DefaultNodeTimeout bounds one execution of a node whose NodeDef.Timeout is
// unset. It is not "how long a node should take" -- each node type keeps its
// own default for that (xflow.http's 30s, DefaultScriptTimeout). This is the
// point past which a running node is presumed stuck rather than slow, which is
// an order of magnitude coarser: 30 seconds on an HTTP call may still be a slow
// upstream; 30 minutes has no innocent explanation.
//
// DefaultLeaseTTL is deliberately NOT a reference point here. That is the
// renewal clock, and the whole purpose of renewal is to let a node run longer
// than it.
const DefaultNodeTimeout = 30 * time.Minute

// Engine is the pure-algorithm workflow execution engine.
// It has zero IO dependencies — all persistence and queuing are injected via interfaces.
type Engine struct {
	state               StateStore
	queue               TaskQueue
	hooks               Hooks
	logger              Logger
	commitObserver      CommitObserver
	outboxObserver      OutboxObserver
	nodeFailureObserver NodeFailureObserver
	itemFailureObserver ItemFailureObserver
	groupObserver       GroupObserver
	nodeSkipObserver    NodeSkipObserver
	mergeCancelObserver MergeCancelObserver
	// mergeCancelWarned gates the one-time degrade warning: a workflow asks
	// for on_others: cancel on a store that will not commit the intent. Swap
	// reports the previous value, so the first caller logs and the rest skip.
	mergeCancelWarned        atomic.Bool
	outboxMaxDeliveryAttempt int
	defaultLeaseTTL          time.Duration
	defaultNodeTimeout       time.Duration
	idempotencyTTL           time.Duration
	idempotencyLease         time.Duration
	suspendDisabled          bool
	suspendDisabledErr       error
	groupExecutor            GroupExecutor
	batchBodyExecutor        BatchBodyExecutor
	remoteBatchExecution     bool
	subWorkflowResolver      graph.SubWorkflowResolver
	maxSubWorkflowDepth      int
	outerDeadline            time.Time
	artifactUses             *types.ArtifactUseCollector
	namespace                namespace.Namespace
	// diagnosticSnapshots is the opt-in switch for ResolvedInput/AttemptHistory
	// capture. False (the default) means the hot path never touches the
	// optional DiagnosticSnapshotStore capability at all.
	diagnosticSnapshots bool

	// descendants bounds cumulative spawns per root execution tree; nil is
	// only possible for a zero-value Engine, which the constructors avoid.
	descendants *descendantTracker
	// maxActivePerNamespace is the optional per-tenant active execution
	// ceiling. Zero disables it.
	maxActivePerNamespace int
	activeMu              sync.Mutex
	activeByNS            map[string]int
	activeExecNS          map[types.ExecutionID]string

	mu sync.RWMutex
	// graphs bounds the decoded-graph cache. Every replica that executes a
	// single node of an execution populates it, but only the replica that
	// applies the execution's terminal transition evicts it, so without a bound
	// each non-finalizing replica pins that graph until it restarts. See
	// internal/graphcache for the measurements behind the defaults.
	graphs             *graphcache.Cache
	graphCacheMaxBytes int64
	graphCacheIdleTTL  time.Duration
	// traceCarriers memoizes ExecutionTraceCarrier's answer per execution. The
	// carrier is written once at creation and never updated, so the memo cannot
	// go stale; one entry with a nil carrier is the sentinel that keeps an
	// execution without tracing from re-reading on every dispatch. Evicted
	// together with the graph cache by EvictExecution.
	traceCarriers map[types.ExecutionID]*traceCarrierCacheEntry
	// executionDeadlines memoizes executionDeadline's answer per execution of a
	// graph that declares settings.timeout. The deadline is written once at
	// creation, so the memo cannot go stale. Evicted together with the graph
	// cache, like traceCarriers.
	executionDeadlines map[types.ExecutionID]time.Time

	evidenceBuffer *RuntimeEvidenceBuffer
}

// New creates an Engine wired to the given state store and task queue.
func New(state StateStore, queue TaskQueue, opts ...Option) *Engine {
	e := &Engine{
		state:                    state,
		queue:                    queue,
		graphCacheMaxBytes:       graphcache.DefaultMaxBytes,
		graphCacheIdleTTL:        graphcache.DefaultIdleTTL,
		traceCarriers:            make(map[types.ExecutionID]*traceCarrierCacheEntry),
		outboxMaxDeliveryAttempt: DefaultOutboxMaxDeliveryAttempts,
		defaultLeaseTTL:          DefaultLeaseTTL,
		defaultNodeTimeout:       DefaultNodeTimeout,
		idempotencyTTL:           DefaultIdempotencyTTL,
		idempotencyLease:         DefaultIdempotencyClaimLease,
		maxSubWorkflowDepth:      graph.DefaultMaxSubWorkflowDepth,
		descendants:              newDescendantTracker(),
	}
	for _, opt := range opts {
		opt(e)
	}
	e.graphs = graphcache.New(graphcache.Options{
		// The entry cap is a fixed secondary guard; the byte budget is the
		// configurable one.
		MaxEntries: graphcache.DefaultMaxEntries,
		MaxBytes:   e.graphCacheMaxBytes,
		IdleTTL:    e.graphCacheIdleTTL,
		// The trace-carrier memo shares the graph cache's lifetime. Dropping it
		// here keeps the two maps from drifting apart when a graph leaves for
		// idleness rather than through a terminal transition. Called without the
		// cache lock held, so taking e.mu is safe (and EvictExecution, which
		// holds e.mu, uses Delete, which never fires this).
		OnEvict: func(id types.ExecutionID) {
			e.mu.Lock()
			delete(e.traceCarriers, id)
			delete(e.executionDeadlines, id)
			e.mu.Unlock()
		},
		// One line per idle sweep (at most once a minute) is the cache's only
		// externally visible number. The leak it bounds showed up as a heap that
		// grew while the process was idle; these are the counters that make the
		// cure visible the same way.
		OnSweep: func(st graphcache.Stats) {
			if e.logger == nil {
				return
			}
			e.logger.Info("graph_cache_stats", "scope", "engine",
				"entries", st.Entries, "bytes", st.Bytes,
				"evicted_idle", st.EvictedIdle,
				"evicted_capacity", st.EvictedCapacity,
				"evicted_explicit", st.EvictedExplicit)
		},
	})
	return e
}

// LeaseTTL returns the deadline applied to leases issued by this engine.
// Exposed so sweepers running on the same process can pick the same value.
func (e *Engine) LeaseTTL() time.Duration { return e.defaultLeaseTTL }

// State returns the StateStore used by this engine.
// Useful for callers that need to poll execution status (e.g. cluster Wait).
func (e *Engine) State() StateStore { return e.state }

// EvictExecution removes an execution's in-process graph and trace-carrier
// cache entries. Backends that expire runtime state independently can call this
// so late runner callbacks observe the execution as inactive instead of using
// stale cached graph data.
func (e *Engine) EvictExecution(id types.ExecutionID) {
	e.graphs.Delete(id)
	e.mu.Lock()
	delete(e.traceCarriers, id)
	delete(e.executionDeadlines, id)
	e.mu.Unlock()
	e.releaseDescendantTracking(id)
	e.releaseExecutionNamespace(id)
}

// NewExecutionID mints a fresh execution id. Extracted so the apiserver authz
// wrapper can pre-allocate the id before the mutation handler runs (R3.1),
// letting the admission audit row carry the same id the engine will persist.
func NewExecutionID() types.ExecutionID {
	return types.ExecutionID("exec-" + uuid.New().String())
}

// preallocOrNewExecutionID returns the caller-pre-allocated id from the
// submission context when present, otherwise mints a fresh one. Used by
// Submit/Invoke so a server-side pre-allocated id flows into the persisted
// snapshot and the audit row simultaneously.
func preallocOrNewExecutionID(ctx context.Context) types.ExecutionID {
	if id, ok := ExecutionIDFromContext(ctx); ok {
		return id
	}
	return NewExecutionID()
}

// Submit starts a new execution of the given graph with the provided params.
// It persists the execution snapshot, caches the graph, and schedules all
// root nodes (in-degree == 0) through a durable outbox when the StateStore
// implements AtomicStateStore.
//
// A submission context carrying an idempotency key (WithIdempotency) starts —
// or, on a retry, finds — the execution the key derives its ID from; see
// Idempotency.
func (e *Engine) Submit(ctx context.Context, g *graph.Graph, params map[string]any, runtime ...*types.Runtime) (types.ExecutionID, error) {
	if g != nil && g.FAF() {
		return "", ErrFAFRequiresDirectDispatch
	}
	params, err := g.ApplyParams(params)
	if err != nil {
		return "", err
	}
	start, err := e.beginSubmission(ctx, g, "", params)
	if err != nil {
		return "", err
	}
	if start.duplicate {
		return start.id, nil
	}
	id := start.id
	snap := &ExecutionSnapshot{
		ID:          id,
		Graph:       g,
		Status:      types.ExecutionStatusRunning,
		Params:      cloneMap(params),
		TriggerKind: types.TriggerKindAPI,
	}
	attachSubmissionMetadata(ctx, snap)
	if len(runtime) > 0 {
		snap.Runtime = cloneRuntime(runtime[0])
	}
	ctx = attachTransientHint(ctx, g)
	id, err = e.startExecution(ctx, snap, submitInitialTasks(id, g))
	e.settleIdempotency(ctx, start, err)
	return id, err
}

// Invoke starts a new execution from one explicit entry node.
//
// Like Submit it honors an idempotency key on the context; the entry node is
// part of the request's fingerprint, so the same key must name the same entry.
func (e *Engine) Invoke(ctx context.Context, g *graph.Graph, entryName string, params map[string]any, runtime ...*types.Runtime) (types.ExecutionID, error) {
	if g != nil && g.FAF() {
		return "", ErrFAFRequiresDirectDispatch
	}
	entryIdx, ok := g.EntryIndex(entryName)
	if !ok {
		return "", fmt.Errorf("entry node %q: %w", entryName, ErrEntryNotFound)
	}
	params, err := g.ApplyParams(params)
	if err != nil {
		return "", err
	}

	start, err := e.beginSubmission(ctx, g, entryName, params)
	if err != nil {
		return "", err
	}
	if start.duplicate {
		return start.id, nil
	}
	id := start.id
	snap := &ExecutionSnapshot{
		ID:          id,
		Graph:       g,
		Status:      types.ExecutionStatusRunning,
		Params:      cloneMap(params),
		TriggerKind: types.TriggerKindAPI,
	}
	attachSubmissionMetadata(ctx, snap)
	if len(runtime) > 0 {
		snap.Runtime = cloneRuntime(runtime[0])
	}
	ctx = attachTransientHint(ctx, g)
	entry := g.NodeAt(entryIdx)
	tasks := []initialTask{{
		task: Task{
			ExecutionID:  id,
			NodeName:     entry.Name,
			NodeIdx:      entryIdx,
			Type:         execTaskTypeForNode(entry),
			ActivationID: 1,
		},
		operation: fmt.Sprintf("enqueue entry node %q", entry.Name),
	}}
	// The other roots are resolved as skipped so they neither hold the
	// completion counter open nor block a fan-in they share with this entry.
	for _, skip := range UnselectedRootSkips(id, g, g.UnitIndexForNode(entryIdx)) {
		tasks = append(tasks, initialTask{
			task:      skip,
			operation: fmt.Sprintf("skip unselected root %q", skip.NodeName),
		})
	}
	id, err = e.startExecution(ctx, snap, tasks)
	e.settleIdempotency(ctx, start, err)
	return id, err
}

// failInitialExecution marks an execution failed after its initial task could
// not be queued. Cache eviction is intentionally deferred until the
// authoritative terminal status was persisted.
func (e *Engine) failInitialExecution(ctx context.Context, id types.ExecutionID, operation string, cause error) error {
	if err := e.updateExecutionStatus(ctx, id, types.ExecutionStatusFailed, fmt.Sprintf("%s: %v", operation, cause)); err != nil {
		return errors.Join(
			fmt.Errorf("%s: %w", operation, cause),
			fmt.Errorf("mark execution %q failed: %w", id, err),
		)
	}
	e.EvictExecution(id)
	return fmt.Errorf("%s: %w", operation, cause)
}

// loadGraph returns an execution's compiled graph without asking whether the
// execution is still active.
//
// It exists for callers whose very next act is a fenced server-side mutation
// that re-decides liveness itself and reports execution_inactive when it says
// no. For those, loadActiveGraph's status read is a second opinion on a question
// the mutation answers authoritatively a round trip later — and one the caller
// pays for on every commit, not just the rare terminal one.
//
// Callers must evict on an inactive verdict themselves; that is the side effect
// loadActiveGraph performs here and this function deliberately cannot.
func (e *Engine) loadGraph(ctx context.Context, id types.ExecutionID) (*graph.Graph, error) {
	if g, ok := e.graphs.Get(id); ok {
		return g, nil
	}
	g, err := e.state.LoadGraph(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("load graph for %q: %w", id, err)
	}
	if g == nil {
		return nil, nil
	}
	e.graphs.Put(id, g, g.EstimatedHeapBytes())
	return g, nil
}

func (e *Engine) loadActiveGraph(ctx context.Context, id types.ExecutionID) (*graph.Graph, bool, error) {
	if g, ok := e.graphs.Get(id); ok {
		// A cache hit is not sufficient to treat the execution as active: a
		// concurrent Cancel or a delayed EvictExecution can leave a terminal
		// execution's graph in the cache. Confirm the execution is still
		// non-terminal before handing the graph to a lease/schedule path,
		// otherwise a lease could be issued against an already-finished
		// execution. Evict the stale entry so we do not re-check it forever.
		active, err := e.executionActive(ctx, id)
		if err != nil {
			return nil, false, err
		}
		if !active {
			e.EvictExecution(id)
			return nil, false, nil
		}
		return g, true, nil
	}

	g, err := e.state.LoadGraph(ctx, id)
	if err != nil {
		return nil, false, fmt.Errorf("load graph for %q: %w", id, err)
	}
	if g == nil {
		return nil, false, nil
	}

	active, err := e.executionActive(ctx, id)
	if err != nil || !active {
		return nil, false, err
	}

	e.graphs.Put(id, g, g.EstimatedHeapBytes())
	return g, true, nil
}

// executionActive answers loadActiveGraph's only question: does this execution
// exist and is it still non-terminal?
//
// It prefers ExecutionStatusReader because that is the whole question. The
// GetExecution fallback assembles params, runtime, scope and three tracing
// fields to hand back one enum, which on the Redis backend costs eight
// sequential GETs and four JSON decodes instead of one GET. Every commit, lease,
// advance, signal, group and subgraph transition pays that, so the narrow read
// is the common case and the fallback is for backends that predate it.
//
// The status/found pair comes from executionStatus (engine/inactive.go), which
// the inactive-path classifier shares; the reader preference and the fallback
// live there so the two cannot drift into reading different state.
func (e *Engine) executionActive(ctx context.Context, id types.ExecutionID) (bool, error) {
	status, found, err := e.executionStatus(ctx, id)
	if err != nil {
		return false, err
	}
	return found && !types.IsTerminalExecutionStatus(status), nil
}

func attachSubmissionMetadata(ctx context.Context, snap *ExecutionSnapshot) {
	if traceID, ok := TraceIDFromContext(ctx); ok {
		snap.TraceID = traceID
	}
	if spanID, ok := SpanIDFromContext(ctx); ok {
		snap.SpanID = spanID
	}
	if carrier := TraceCarrierFromContext(ctx); len(carrier) > 0 {
		snap.TraceCarrier = carrier
	}
	// Cloned rather than aliased: the caller's map (a map body's per-item roots)
	// is rebuilt for the next item, and the snapshot outlives this call.
	if scope := ExecutionScopeFromContext(ctx); len(scope) > 0 {
		snap.Scope = cloneMap(scope)
	}
	// The workflow identity travels as audit metadata, not as execution
	// behavior: a submission that attached no definition leaves both fields
	// empty and stays unattributed rather than borrowing a name. A definition
	// with no id writes neither field: a version without an id is a half
	// identity that no reader can resolve back to a workflow.
	if def, ok := WorkflowDefFromContext(ctx); ok && def.ID != "" {
		snap.WorkflowID = types.WorkflowID(def.ID)
		snap.WorkflowVersion = def.Version
		// The hash is part of the same identity: a version without an id is a
		// half identity, and a hash without an id is the same half.
		if hash, ok := DefinitionHashFromContext(ctx); ok {
			snap.DefinitionHash = hash
		}
	}
	snap.TestRun = TestRunFromContext(ctx)
	// Carry the REGISTRATION namespace with the execution. Dispatch runs off a
	// queue whose worker starts from context.Background(), so its ctx namespace
	// is the deployment namespace, not the one the definition was registered
	// under; the snapshot is the only carrier that survives the hop.
	if def, ok := WorkflowDefFromContext(ctx); ok && def.Namespace != "" {
		snap.Namespace = def.Namespace
	}
}

// attachTransientHint enriches the submission context with the per-workflow
// transient hint when the compiled graph declares Transient=true. This lets
// the StateStore apply per-execution transient behavior without coupling to
// the graph package.
func attachTransientHint(ctx context.Context, g *graph.Graph) context.Context {
	if g == nil || !g.Transient() {
		return ctx
	}
	return WithExecutionTransient(ctx, TransientHint{
		TTL:           g.TransientTTL(),
		CompletionTTL: g.TransientCompletionTTL(),
	})
}
