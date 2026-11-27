// Package subgraph runs a compiled sub-graph package to completion on an
// embedded engine backend. A node group and a map body are the same thing at
// this layer: both compile down to a graph.SubgraphPackage and both submit a
// Request. Executor cannot tell which kind of caller produced the Request --
// that is the point: the sub-graph/node-group duality (see docs/design) means
// there is exactly one execution path underneath both.
package subgraph

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/engine/graph"
	"github.com/xbcio/xflow/execution"
	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/observability/tracing"
	"github.com/xbcio/xflow/types"
)

// Outcome is the terminal state of a sub-graph execution.
type Outcome string

const (
	OutcomeSuccess  Outcome = "success"
	OutcomeFailed   Outcome = "failed"
	OutcomeTimeout  Outcome = "timeout"
	OutcomeCanceled Outcome = "canceled"
)

// Backend is the minimal capability surface Executor needs from an embedded
// engine backend: state/queue access, lifecycle binding, and event-driven
// completion waiting. Its shape is the intersection of backend.Provider and
// backend.Waiter (backend/backend.go), copied rather than imported because
// execution/subgraph must not import backend/providers/local -- local already
// imports execution, so that import would cycle. local.Backend satisfies this
// interface without any changes.
type Backend interface {
	State() engine.StateStore
	Queue() engine.TaskQueue
	WaitDone(ctx context.Context, id types.ExecutionID) (types.Result, error)
	Bind(eng *engine.Engine) func()
}

// Request is one sub-graph execution request. It carries no map- or
// group-specific concept (no item, no batch index): Package plus an entry
// Input is everything a sub-graph execution needs, regardless of who is
// asking for it.
type Request struct {
	Package     *graph.SubgraphPackage
	PackageHash string
	Input       *types.Input
	// Scope carries expression roots that belong to the whole sub-execution
	// rather than to its entry node -- a map body's $item/$index/$items. It is
	// separate from Input.Data because Data becomes the entry node's submission
	// params, and submission params reach only nodes with no in-edges: a body
	// with two chained members had its second member fail at "unknown name
	// $index" while the first saw all three roots.
	//
	// Empty for a group or a subflow, which execute once and have no notion of
	// a current item.
	Scope           map[string]any
	Deadline        time.Time
	SuspendDisabled bool
}

// Result is the outcome of one sub-graph execution.
type Result struct {
	Outcome Outcome
	Exits   []graph.SubgraphExitResult
	Error   string
	// Permanent reports that re-running this sub-graph with the same input
	// produces the same failure: the package could not be submitted at all, or
	// the member node that failed it classified its own error as permanent
	// (types.ClassifiedError / types.ErrPermanent).
	//
	// It exists so a caller can decide retry-vs-skip from a flag the failing
	// node set, rather than by matching keywords against Error. A member's Error
	// is whatever text that member produced — a wasm trap message, a driver
	// error — and no keyword list survives contact with that.
	//
	// Meaningful only when Outcome is OutcomeFailed. A timeout or a cancel is
	// environmental and never permanent; a success has nothing to classify.
	Permanent bool
	// FailedMember is the name of the member node whose fatal failure ended
	// this sub-graph execution, when that identity is available. It is set
	// from the same engine.ObservedNodeFailure the Error text and Permanent
	// flag above are already derived from (failureCapture.fatal() in Execute),
	// so it costs nothing additional to capture — the identity was already in
	// hand and simply was not kept.
	//
	// Empty when there is no such identity to report: a submit-time failure
	// (Submit rejects the package/graph/params before any member runs), a
	// timeout, or a cancellation. Callers must not infer a member name from an
	// empty value — absence here means "unknown", not "no member failed".
	FailedMember string
}

// Executor runs sub-graph packages on a fresh embedded backend per execution.
type Executor struct {
	registry              *execution.Registry
	cache                 *PackageCache
	newBackend            func() Backend
	mapConcurrencyLimiter *MapConcurrencyLimiter
	// hooks observes the inner engine's node lifecycle. Nil by default: the
	// inner engine is also what the SDK's in-process map body runs on, and that
	// path has no metrics registry to report to.
	hooks engine.Hooks
}

// ExecutorOption configures an Executor.
type ExecutorOption func(*Executor)

// WithHooks makes the inner engine's nodes observable.
//
// Without it, a map body item or a group member executes with no Hooks at all,
// so none of its nodes appear in any metric — the fan-out that does the actual
// per-item work is the part an operator cannot see.
//
// The hooks passed here must write a different metric family than the outer
// engine's (observability/metrics.NewSubgraphMetricsHooks). One top-level
// execution contains one inner execution per map item, so feeding both into the
// same counters would inflate them by the fan-out width.
func WithHooks(h engine.Hooks) ExecutorOption {
	return func(e *Executor) { e.hooks = h }
}

// WithMapConcurrencyLimiter installs shared active-batch and active-item
// budgets for maps executed through this executor. The same limiter must be
// supplied to every executor owned by one runner.
func WithMapConcurrencyLimiter(limiter *MapConcurrencyLimiter) ExecutorOption {
	return func(e *Executor) { e.mapConcurrencyLimiter = limiter }
}

// NewExecutor creates a sub-graph executor. reg resolves member node handlers
// (both for the compiled package's dispatch and for validating the package's
// declared Requirements against the caller's handler inventory); cache
// validates and caches compiled packages by hash; newBackend constructs a
// fresh per-execution backend (e.g. local.New) -- injected because
// execution/subgraph cannot import backend/providers/local.
func NewExecutor(reg *execution.Registry, cache *PackageCache, newBackend func() Backend, opts ...ExecutorOption) *Executor {
	e := &Executor{registry: reg, cache: cache, newBackend: newBackend}
	for _, opt := range opts {
		opt(e)
	}
	return e
}

// expiredDeadlineResult reports the verdict for a deadline that has already
// passed, or ok=false when there is time left (or no deadline was given).
//
// It exists because both deadline guards below were written as
// `req.Deadline.After(time.Now())`, so an already-late request skipped the
// lease TTL and skipped the context deadline. When those guards were written
// (d57c04d) that inverted the constraint into its own absence -- the later a
// batch arrived, the longer it was allowed to run.
//
// That is no longer the symptom. dc4343c added engine.WithOuterDeadline, which
// is passed UNCONDITIONALLY below and clamps every lease the inner engine issues
// (engine/lease.go:120 tests only IsZero, not expiry). An expired deadline
// therefore reaches the members and kills them immediately -- the unbounded run
// was closed as a side effect, without either guard being touched.
//
// What was left is a MISCLASSIFICATION, which is what this function fixes: the
// members die of the outer clamp, the inner execution reports failure, and
// Execute returns OutcomeFailed for what is squarely a timeout. That distinction
// is load-bearing one hop further out. MapBodyExecutor.runItem turns the result
// into the item's error via itemFailure, which carries res.Permanent through to
// completeAtomic's types.IsPermanent(cause) retry decision -- so a timeout
// wearing a failed member's permanent classification is SKIPPED rather than
// retried, which is precisely backwards for an environmental condition.
//
// The obvious alternative -- handing the expired instant to
// context.WithDeadline -- makes that worse rather than better: the context is
// already Done, Submit fails, and Submit's failure path stamps Permanent: true
// on the reasoning that "the submission never started, so re-submitting fails
// identically". That reasoning does not hold for a timeout, and
// Result.Permanent is documented as never true for one. So the check has to
// happen BEFORE the work and report the timeout directly.
//
// The message matches the one the post-execution switch uses for a context
// deadline, so the same condition does not read as two different failures
// depending on when it was noticed.
func expiredDeadlineResult(deadline time.Time) (Result, bool) {
	if deadline.IsZero() || deadline.After(time.Now()) {
		return Result{}, false
	}
	return Result{Outcome: OutcomeTimeout, Error: "deadline exceeded"}, true
}

// Execute compiles (or fetches from cache) req.Package, runs it to completion
// on a fresh backend, and returns its collected boundary exits.
func (e *Executor) Execute(ctx context.Context, req Request) (out Result, err error) {
	// Defense in depth: the outer runner already scrubs its own attempts, but a
	// sub-graph assembles its failure text from member errors outside that
	// boundary. Collect the secret-bearing strings visible in the entry input
	// and redact every return path.
	secrets := collectSubgraphSecrets(req.Input)
	defer func() {
		if len(secrets) == 0 {
			return
		}
		out.Error = execution.RedactText(out.Error, secrets)
		err = execution.RedactError(err, secrets)
	}()

	// One span per sub-graph EXECUTION. A group or a subflow executes once, so
	// this is the natural outer boundary of the member work it contains; a map
	// body calls Execute once per ITEM, which is why MapBodyExecutor suppresses
	// it (see withoutSubgraphSpan) and reports under its batch span instead.
	// member_count is filled in after the package resolves: the package is the
	// only thing that knows how many members the sub-graph has.
	var span tracing.Span
	if !subgraphSpanSuppressed(ctx) {
		ctx, span = subgraphTracer().Start(ctx, "xflow.subgraph.execute",
			"package_hash", req.PackageHash,
		)
		defer span.End()
		defer func() {
			if err != nil {
				span.RecordError(err)
			}
		}()
	}

	// Checked before Resolve so an already-late request does not pay for a
	// compile it cannot use. Checked again after it, because a slow compile can
	// consume the remaining budget on its own.
	if result, expired := expiredDeadlineResult(req.Deadline); expired {
		return result, nil
	}

	payload := &engine.GroupLeasePayload{
		PackageHash: req.PackageHash,
		Package:     req.Package,
	}
	compiled, pkg, err := e.cache.Resolve(payload, e.inventoryFromRegistry())
	if err != nil {
		return Result{}, err
	}
	if span != nil {
		span.Set("member_count", compiled.NodeCount())
	}

	// The second of the two checks the entry comment describes. A cold cache
	// compiles the package here, and a package big enough to matter can spend
	// the whole remaining budget doing it -- at which point every bound built
	// below would be computed from an instant that has already passed. Reported
	// here rather than left to the two guards further down, because those guards
	// react to an expired deadline by omitting the bound, which is the very
	// inversion this function exists to close.
	if result, expired := expiredDeadlineResult(req.Deadline); expired {
		return result, nil
	}

	// Pre-allocate inner execution ID.
	innerExecID := engine.NewExecutionID()

	// Create per-attempt collector.
	collector := NewCollector(pkg)

	// Create per-attempt failure observer.
	observer := &failureCapture{}

	// Build a per-attempt backend via the injected constructor.
	innerBackend := e.newBackend()

	// Register collector handlers scoped to the inner execution. Deferred
	// unregister runs on every exit path below, including the two early error
	// returns (Resolve failure has nothing to unregister yet, so it is placed
	// after this line): without it, every call here leaks its entries into the
	// registry for the life of the process. That was survivable for a group
	// (Register runs once per group EXECUTION), but MapBodyExecutor calls
	// Execute once per map-body ITEM, turning this into unbounded growth on any
	// runner serving a map workflow with a non-trivial items array.
	Register(e.registry, innerExecID, collector)
	defer e.registry.UnregisterExecution(innerExecID)

	// Build inner engine options.
	//
	// WithBatchBodyExecutor wraps THIS SAME Executor: when req.Package is a
	// projected GROUP package, a member that is an xflow.map node expands into a
	// batch task on the inner engine constructed below, and that batch needs
	// something to run its body. Recursing into e.Execute is safe -- req's
	// SuspendDisabled floor and the enclosing e receiver are both still in scope
	// -- and it is the ONLY place this can be wired: engineOpts is assembled
	// fresh per call, so a caller-side WithBatchBodyExecutor (sdk/xflow,
	// GroupRuntime) never reaches the inner engine THIS call builds. Before this
	// fix, a group-member map's batch always hit ErrNoBatchBodyExecutor here --
	// not because no executor existed anywhere in the process, but because none
	// had been given to this particular inner engine. This does not reopen
	// nested maps: a map's OWN body may still not contain xflow.map
	// (bannedBodyMemberTypes in compile.go rejects that at compile time,
	// independent of whether the map is a group member), so the recursion this
	// wiring enables never exceeds the one level a group-member map already had.
	engineOpts := []engine.Option{
		engine.WithNodeFailureObserver(observer),
		// req.Deadline (not a fresh one) is what a nested item execution gets: the
		// nested call must never outlive the outer group/body's own deadline, and
		// passing the SAME absolute instant through is the tightest bound that is
		// still correct -- computing a fresh "remaining time" duration here and
		// converting it back to an absolute deadline one level down would round-trip
		// through time.Now() twice and could only ever be equal to or later than
		// req.Deadline, never earlier, so it buys nothing over forwarding req.Deadline
		// itself.
		engine.WithBatchBodyExecutor(NewMapBodyExecutor(e, req.SuspendDisabled, req.Deadline)),
		// The group's deadline must reach its MEMBERS, not just Submit and WaitDone.
		// Member handlers run on a worker goroutine that starts from
		// context.Background() (memory_queue.go:157) -- a worker must not inherit
		// the submitter's cancellation. What has to travel is the deadline VALUE,
		// not the context lineage, so it rides as an engine option that clamps every
		// lease the inner engine issues.
		engine.WithOuterDeadline(req.Deadline),
	}
	// The collector was seeded on ctx by whoever called us (engine/expand.go for
	// an in-process batch, service/runner/subgraph_runtime.go for a durable one).
	// From here down it must stop being a ctx value: the inner engine's queue
	// resets ctx before the handler runs. Convert it to an engine option now, on
	// this side of the boundary, and the engine stamps it onto every inner lease.
	if c := types.ArtifactUseCollectorFrom(ctx); c != nil {
		engineOpts = append(engineOpts, engine.WithArtifactUseCollector(c))
	}
	// The namespace travels the same road and for the same reason: the inner
	// queue's worker rebuilds ctx from context.Background(), so a namespace
	// that lives only on ctx is gone exactly where it is needed —
	// execution/runner.go binds Input.Namespace() from the ctx it is handed,
	// and that value picks the $supplies view and the artifact-reference
	// tenant. Stamping it onto every inner lease is what keeps a group or
	// map body inside the namespace its outer lease was claimed in.
	//
	// Unconditional, because FromContext resolves an unscoped ctx to
	// Default: for a caller that never carried a namespace this stamps
	// exactly what every downstream fallback already chose, so single-tenant
	// behaviour is unchanged. Only an explicitly scoped ctx changes anything
	// — which is the point.
	engineOpts = append(engineOpts, engine.WithNamespace(namespace.FromContext(ctx)))
	if req.SuspendDisabled {
		engineOpts = append(engineOpts, engine.WithSuspendDisabled(nil))
	}
	// This guard and the context one below are now backstops, not the deadline's
	// enforcement. Both omit their bound when the deadline has passed, which on
	// its own is the inversion expiredDeadlineResult documents; the two checks
	// above are what make an expired deadline unreachable here. What is left for
	// these to absorb is the sub-millisecond window between the second check and
	// this line, where computing a negative TTL or handing an already-Done
	// context to Submit would misreport a timeout as a permanent failure.
	//
	// After() on a zero Deadline is false, so "no deadline" and "expired
	// deadline" both fall through -- the second condition below is redundant
	// with that, and kept only because it states the no-deadline case out loud.
	if req.Deadline.After(time.Now()) {
		ttl := time.Until(req.Deadline)
		engineOpts = append(engineOpts, engine.WithDefaultLeaseTTL(ttl))
	}
	if e.hooks != nil {
		engineOpts = append(engineOpts, engine.WithHooks(e.hooks))
	}

	innerEngine := engine.New(innerBackend.State(), innerBackend.Queue(), engineOpts...)

	// Wire the dispatcher and start the inner queue.
	stop := innerBackend.Bind(innerEngine)
	defer stop()

	// Apply deadline via context.
	execCtx := ctx
	var cancel context.CancelFunc
	if !req.Deadline.IsZero() && req.Deadline.After(time.Now()) {
		execCtx, cancel = context.WithDeadline(ctx, req.Deadline)
		defer cancel()
	}

	// Submit with the pre-allocated inner execution ID.
	entryInput := req.Input
	submitCtx := engine.WithExecutionID(execCtx, innerExecID)
	// req.Scope becomes an execution-level property of the sub-execution, so
	// every member sees it -- not just the entry node the submission params
	// reach. Empty for a group or a subflow, in which case this is a no-op.
	submitCtx = engine.WithExecutionScope(submitCtx, req.Scope)
	// The sub-execution is submitted fresh, so it starts with no trace identity
	// of its own: without this, its snapshot's TraceID/SpanID are empty and
	// buildInput hands every member a detached trace. The trace then ends at the
	// group or map node -- precisely where a workflow most needs it to continue,
	// since that is where the per-item and per-member work happens.
	//
	// Both callers converge on entryInput: a group lease carries a whole
	// *types.Input that already has them, and MapBodyExecutor puts the batch
	// request's forwarded pair on the same fields. Empty values are no-ops
	// (WithTraceID/WithSpanID ignore ""), so an uninstrumented caller is
	// unchanged.
	submitCtx = engine.WithTraceID(submitCtx, inputTraceID(entryInput))
	submitCtx = engine.WithSpanID(submitCtx, inputSpanID(entryInput))
	// Persist the carrier of whichever span is active here so the member's own
	// dispatch/execute spans chain off it. For a group or subflow that is this
	// execution's span above; for a map body it is the enclosing
	// xflow.map.body batch span (per-item spans are suppressed). Without it the
	// inner execution is a fresh root and the trace ends one level below the
	// node that started it.
	submitCtx = engine.WithTraceCarrier(submitCtx, tracing.InjectCarrier(ctx))

	// entryInput.Runtime is passed as the inner submission's runtime, not left
	// behind: $vars is the union of the workflow's static Context.Vars (which
	// travel in the package's Def) and the submission's Runtime.Vars (which do
	// not). Dropping the second half made a member see only half of $vars --
	// a per-submission tenant/namespace read as nil inside a group or a map
	// body while resolving fine one level up.
	_, err = innerEngine.Submit(submitCtx, compiled, inputDataAsParams(entryInput), inputRuntime(entryInput))
	if err != nil {
		return Result{
			Outcome: OutcomeFailed,
			Error:   fmt.Sprintf("inner submit: %v", err),
			// The submission never started, so nothing environmental has been
			// touched: Submit rejects on the package, the graph, or the params,
			// and re-submitting the identical request fails identically.
			Permanent: true,
		}, nil
	}

	// Wait for inner execution completion -- signal-driven via the backend's
	// WaitDone, not a hand-rolled poll.
	waitResult, waitErr := innerBackend.WaitDone(execCtx, innerExecID)
	finalStatus := waitResult.Status
	if waitErr != nil {
		finalStatus = ""
	}

	// Build result.
	result := Result{}
	switch finalStatus {
	case types.ExecutionStatusSuccess:
		result.Outcome = OutcomeSuccess
		result.Exits = collector.Exits()
	case types.ExecutionStatusFailed:
		// The member's lease is clamped to req.Deadline, so its timeout can
		// commit the inner failure before the independently scheduled execCtx
		// timer wakes WaitDone. The absolute group deadline is authoritative:
		// once it has passed, this is a group timeout rather than a member
		// failure. Check the instant directly instead of execCtx.Err() so the
		// two timers cannot race result classification.
		if timeout, expired := expiredDeadlineResult(req.Deadline); expired {
			result = timeout
			break
		}
		result.Outcome = OutcomeFailed
		if f := observer.fatal(); f != nil {
			result.Error = f.Err.Error()
			// The failing member classified itself. Carried through rather than
			// re-derived from result.Error, which by this point is that member's
			// own free-form message.
			result.Permanent = f.Permanent
			// f.NodeName is the member the inner engine actually observed
			// failing — the same identity ObservedNodeFailure already carries
			// for Err/Permanent above. Kept as a separate structured field so a
			// caller (the group runtime) can report it without parsing Error.
			result.FailedMember = f.NodeName
		} else {
			result.Error = "inner execution failed"
		}
	case types.ExecutionStatusCanceled:
		result.Outcome = OutcomeCanceled
	default:
		if err := execCtx.Err(); err != nil {
			// Canceled and DeadlineExceeded are different verdicts and must not
			// share a message. Reporting a cancellation as "deadline exceeded"
			// sends every reader looking for a timeout that never happened -- and
			// the two have opposite fixes: a deadline says the work was too slow,
			// a cancel says something upstream tore the context down while the
			// work was still viable.
			if errors.Is(err, context.Canceled) {
				result.Outcome = OutcomeCanceled
				result.Error = "canceled"
			} else {
				result.Outcome = OutcomeTimeout
				result.Error = "deadline exceeded"
			}
		} else {
			result.Outcome = OutcomeFailed
			result.Error = fmt.Sprintf("unexpected status: %s", finalStatus)
		}
	}

	return result, nil
}

// inventoryFromRegistry builds a HandlerInventory from the outer registry.
func (e *Executor) inventoryFromRegistry() HandlerInventory {
	return &registryInventory{reg: e.registry}
}

type registryInventory struct {
	reg *execution.Registry
}

func (ri *registryInventory) Has(nodeType string, version int) bool {
	// A name-scoped handler (sdk.LocalNode) has no portable node type: its
	// NodeDef.Type is the synthetic "__direct__/<node name>" and nothing is
	// registered under that string as a type. Resolve it by the name it encodes
	// instead, or a body assembled from LocalNode members could never validate.
	if name, ok := execution.DirectHandlerNodeName(nodeType); ok {
		return ri.reg.HasNodeHandler(name)
	}
	// Try to resolve via the registry — global handlers only.
	_, err := ri.reg.Get("", "", nodeType, version)
	return err == nil
}

func (ri *registryInventory) Runtimes() []string    { return nil }
func (ri *registryInventory) Resources() []string   { return nil }
func (ri *registryInventory) Credentials() []string { return nil }

// failureCapture collects Fatal node failures from the inner engine.
type failureCapture struct {
	mu       sync.Mutex
	failures []engine.ObservedNodeFailure
}

func (fc *failureCapture) ObserveNodeFailure(_ types.ExecutionID, f engine.ObservedNodeFailure) {
	if !f.Fatal {
		return
	}
	fc.mu.Lock()
	fc.failures = append(fc.failures, f)
	fc.mu.Unlock()
}

func (fc *failureCapture) fatal() *engine.ObservedNodeFailure {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	if len(fc.failures) == 0 {
		return nil
	}
	return &fc.failures[len(fc.failures)-1]
}

// collectSubgraphSecrets returns the secret-bearing strings visible in a
// sub-graph entry input. execution.CollectSensitiveStrings applies the same
// precise key rule the outer runner uses, so generic fields are not redacted.
func collectSubgraphSecrets(input *types.Input) []string {
	if input == nil {
		return nil
	}
	var secrets []string
	for _, v := range []any{input.Params, input.Data, input.Inputs, input.Vars, input.State} {
		secrets = append(secrets, execution.CollectSensitiveStrings(v)...)
	}
	return secrets
}

// inputDataAsParams extracts the entry input as submission params.
//
// A fan-in delivers its payloads on ports, so the whole port map is the group's
// input — main included, when an edge targets it. Forwarding only Data dropped
// every other port at this boundary, and nothing downstream could recover them:
// the inner entry node has no in-edges of its own (the external edges are not
// part of the projected package), so the inner assembly sees a root node and
// takes the submission params as its input.
func inputDataAsParams(input *types.Input) map[string]any {
	if input == nil {
		return nil
	}
	if len(input.Inputs) > 0 {
		return input.Inputs
	}
	return input.Data
}

// inputRuntime extracts Runtime from the entry input, tolerating a nil input
// the same way inputDataAsParams does. Submit's variadic accepts a nil
// *types.Runtime (cloneRuntime returns nil for it), so a caller with no
// runtime stays exactly as it was.
func inputRuntime(input *types.Input) *types.Runtime {
	if input == nil {
		return nil
	}
	return input.Runtime
}

// inputTraceID and inputSpanID extract the outer trace identity from the entry
// input, tolerating a nil input like the two accessors above. An empty result
// makes the corresponding With… call a no-op.
func inputTraceID(input *types.Input) string {
	if input == nil {
		return ""
	}
	return input.TraceID
}

func inputSpanID(input *types.Input) string {
	if input == nil {
		return ""
	}
	return input.SpanID
}
