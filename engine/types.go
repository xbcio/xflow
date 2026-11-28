package engine

import (
	"time"

	"github.com/xbcio/xflow/engine/graph"
	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/types"
)

// TaskType distinguishes initial execution from a resume after suspension.
type TaskType int

const (
	TaskTypeNodeExec   TaskType = iota // normal first-time execution
	TaskTypeNodeResume                 // resume after signal/timer
	// TaskTypeNodeAdvance is an engine-internal durable scheduling task. It
	// never reaches a handler or remote runner.
	TaskTypeNodeAdvance
	// TaskTypeNodeSkip is an engine-internal durable skip-cascade task. It
	// terminalizes a node only after all of its inbound routes were skipped.
	TaskTypeNodeSkip
	// TaskTypeNodeBatch is an engine-internal Loop/Split batch continuation.
	// It must be consumed by Engine.ExecuteBatch rather than routed to a node
	// handler or remote runner.
	TaskTypeNodeBatch
	// TaskTypeGroupExec 把一整个 co-location 组作为单元派发给 runner 执行。
	TaskTypeGroupExec
	// TaskTypeSubWorkflow runs one xflow.subworkflow node: the engine resolves
	// the node's pinned target, starts a child execution, and waits for it. Like
	// the engine-internal types above, it never reaches a handler or a remote
	// runner — no runner declares the capability, and TaskRouting refuses it
	// permanently — but unlike them it names a real node of the parent graph and
	// completes through the ordinary commit path.
	TaskTypeSubWorkflow
	// TaskTypeMergeCancel is the engine-internal durable intent a successful
	// wait_any xflow.merge commit writes in the same fenced transition: cancel
	// the branches that lost the race (on_others: cancel). It names the merge
	// node, is consumed only by the engine, and never reaches a handler or a
	// remote runner — RoutableTaskType refuses it and its lease is never
	// recoverable.
	TaskTypeMergeCancel
	// TaskType 是落进 outbox 的持久化数值，契约是 append-only：已分配的数值不改号、
	// 不回收。6 现为 TaskTypeSubWorkflow（它之前曾是已移除的 TaskTypeGroupResume，
	// 该类型生产从未产生过任务），7 已分配给 TaskTypeMergeCancel，下一个新类型从 8 起。
)

// Task is the unit of work dispatched to the queue.
type Task struct {
	ExecutionID types.ExecutionID `json:"execution_id"`
	NodeName    string            `json:"node_name"`
	NodeIdx     int               `json:"node_idx"`
	Type        TaskType          `json:"type"`

	// Payload is non-nil only for TaskTypeNodeResume tasks.
	Payload *types.SignalPayload `json:"payload,omitempty"`

	// AutoDepth is internal cyclic scheduling metadata. Backend implementations
	// may persist it out-of-band, but it is not part of the public runner JSON
	// contract.
	AutoDepth int `json:"-"`

	// ActivationID is internal cyclic scheduling metadata. It lets a node
	// re-enter after a terminal state while fencing stale queued or leased
	// tasks, but it is not exposed in the public runner JSON contract.
	ActivationID int `json:"-"`

	// Port is the output port the source node committed on, carried forward on
	// TaskTypeNodeAdvance tasks so the advance does not have to read the node
	// back out of the store to learn a value the committing side already had.
	// Like the fields above it is internal metadata, not part of the public
	// runner JSON contract.
	//
	// It is a pointer because the empty port is a real, load-bearing value, not
	// an absence: a skipped node commits with no active port, and that is
	// exactly what tells downstreamArrivals to propagate the skip rather than
	// activate a branch. A plain string would make "no active port" and "this
	// task predates the field" the same value, and the advance would route a
	// legacy entry as though its source had been skipped. Same reason UnitIdx
	// goes over the wire as *int.
	//
	// nil means "not carried", and the advance branch falls back to reading the
	// node for that case. That is what makes a rolling deploy safe, since
	// advance entries already sitting in a durable outbox decode with it nil;
	// do not delete the fallback on the grounds that every task obviously
	// carries a port now.
	Port *string `json:"-"`

	// UnitIdx 是任务所属 durable unit 的下标。普通 node 任务恒等于其 node 下标
	// （无 group 时 unit 索引 == node 索引，退化等价）；group 任务指向 group unit。
	UnitIdx int `json:"-"`

	// DeliverableAt is the instant the task became deliverable to the queue:
	// the outbox entry's AvailableAt when it had one (delayed/timer intents),
	// otherwise its CreatedAt. It exists so the consuming side can measure how
	// long a task waited between becoming deliverable and being consumed — the
	// direct evidence that queue residency is approaching the execution's
	// retention TTL. The zero value means "not carried" (legacy payloads, and
	// direct-enqueue paths with no durable intent behind them), in which case
	// no latency is observed rather than a fabricated one.
	//
	// It is internal queue metadata, not part of the public runner JSON
	// contract, exactly like the fields above.
	DeliverableAt time.Time `json:"-"`

	// IntentCreatedAt is the instant the durable intent that produced this task
	// was recorded (the outbox entry's CreatedAt). It is the age anchor for the
	// inactive-execution provability test, and it is deliberately separate from
	// DeliverableAt: a delayed intent (a timer suspend wakeup, a retry replay)
	// carries an AvailableAt in the future, so measuring its age from
	// DeliverableAt at consumption time would report roughly zero even though
	// the intent — and any terminal transition it should have observed — is
	// hours old. Age runs from creation because a terminal marker is written no
	// earlier than creation and lives one retention: if less than a retention
	// has passed since creation, a terminal transition during that span would
	// still be readable. The zero value means "not carried" (legacy payloads,
	// direct-enqueue paths), and the classifier falls back to DeliverableAt.
	//
	// It is internal queue metadata, not part of the public runner JSON
	// contract, exactly like the fields above.
	IntentCreatedAt time.Time `json:"-"`

	// Generation selects which child execution a sub-workflow node wants within
	// one activation. Like the fields above it is internal scheduling metadata,
	// carried out-of-band by the backends, and never part of the public runner
	// JSON contract.
	//
	// No persisted counter can stand in for it. The node's Attempt is bumped by
	// every re-acquisition, and a reclaim re-acquires exactly like a retry
	// does, so a redelivery after a reclaim must derive the SAME generation to
	// resume the same child while a retry must derive the NEXT one to start a
	// new child. The only place that difference is recorded is the task the
	// engine enqueued, which is why it travels here.
	//
	// Zero means "not carried" — a first dispatch, or a payload written before
	// this field existed — and normalizes to generation 1.
	Generation int `json:"-"`
}

// UnitIdxUnknown is the sentinel value for Task.UnitIdx meaning "the durable
// wire envelope this task was decoded from did not carry a _unit_idx field".
// Pure codecs (queue/outbox/dead-letter/assignment) set UnitIdx to this value
// instead of silently defaulting to 0 or NodeIdx when the field is absent —
// 0 is a legitimate unit index and NodeIdx is only equal to the unit index
// for graphs with no groups (see engine/graph/unit.go buildUnits). A
// graph-aware resolver layer (not the pure codec) is responsible for turning
// UnitIdxUnknown into a real unit index via Graph.UnitIndexForNode, or
// failing closed if it cannot load the authoritative graph.
const UnitIdxUnknown = -1

// LeaseID uniquely identifies one assignment of a queued task to a runner.
type LeaseID string

// LeaseToken is the fencing token required when committing a leased task result.
type LeaseToken string

// NodeResult is the runner-facing result submitted after a node task executes.
type NodeResult struct {
	Output  *types.Output      `json:"output,omitempty"`
	Suspend *types.SuspendSpec `json:"suspend,omitempty"`
	Error   error              `json:"-"`
}

// TaskResult is the protocol-facing task execution result.
type TaskResult = NodeResult

// CommitOutcome classifies runner result commits so control-plane directories
// can clean up assignment and capacity state without parsing errors.
type CommitOutcome string

const (
	// CommitOutcomeAccepted means the result advanced node state or parked a suspend.
	CommitOutcomeAccepted CommitOutcome = "accepted"
	// CommitOutcomeDuplicateTerminal means the result repeated an already-terminal commit.
	CommitOutcomeDuplicateTerminal CommitOutcome = "duplicate_terminal"
	// CommitOutcomeStaleToken means the lease token no longer fences the node.
	CommitOutcomeStaleToken CommitOutcome = "stale_token"
	// CommitOutcomeExecutionInactive means the execution is no longer running.
	CommitOutcomeExecutionInactive CommitOutcome = "execution_inactive"
	// CommitOutcomeTransientError means storage or scheduling failed before classification completed.
	CommitOutcomeTransientError CommitOutcome = "transient_error"
)

// ReleasesLeasedCapacity reports whether this outcome should release runner capacity.
func (o CommitOutcome) ReleasesLeasedCapacity() bool {
	switch o {
	case CommitOutcomeAccepted, CommitOutcomeDuplicateTerminal, CommitOutcomeStaleToken, CommitOutcomeExecutionInactive:
		return true
	default:
		return false
	}
}

// TaskLease is the server-side assignment sent to a runner through Runner Protocol.
type TaskLease struct {
	LeaseID     LeaseID       `json:"lease_id,omitempty"`
	LeaseToken  LeaseToken    `json:"lease_token,omitempty"`
	Attempt     int           `json:"attempt,omitempty"`
	Task        Task          `json:"task"`
	Input       *types.Input  `json:"input,omitempty"`
	NodeType    string        `json:"node_type"`
	NodeVersion int           `json:"node_version,omitempty"`
	IssuedAt    time.Time     `json:"issued_at"`
	TTL         time.Duration `json:"ttl,omitempty"`
	// ExecutionDeadline is the absolute instant past which this node's single
	// execution is over. Stamped at lease build time from the compiled node
	// timeout. Zero means no limit.
	//
	// It is NOT the lease TTL. TTL is the renewal clock (60s by default); this
	// is the business deadline the renewal loop is not allowed to push past,
	// and the server refuses to renew beyond it (service/control renewLease).
	// Group leases already carry an equivalent absolute instant in
	// GroupLeasePayload -- this is the same idea for node leases.
	ExecutionDeadline time.Time `json:"execution_deadline,omitempty"`
	// Namespace is the authoritative namespace recorded on the assignment at
	// submit time. It is set by the control plane when building/recovering the
	// lease so the report/commit path (which has no principal resolver) can
	// inject it into ctx and read/write the correct Redis namespace. This is
	// NOT placed in W3C baggage (RELEASE-GATES §4.1); it travels in the lease
	// payload, not in trace propagation headers.
	Namespace namespace.Namespace `json:"namespace,omitempty"`
	// ArtifactUses is the host's collector for this batch's resolved artifact
	// digests. It rides the lease for the same reason ExecutionDeadline does:
	// the local queue's worker goroutine starts from context.Background(), so
	// ctx lineage cannot carry it (memory_queue.go:162). Stamped by
	// BuildTaskLease/RecoverTaskLease from the engine's own field and re-seeded
	// onto the handler's ctx by execution/runner.go.
	//
	// json:"-" is load-bearing, not cosmetic. This is a live pointer to a
	// mutex-guarded struct; it is meaningful only inside the process that owns
	// it. Encoding it would write a `{}` that decodes to a fresh empty
	// collector on the far side -- no error, no panic, just a manifest that is
	// silently always empty. Nothing is lost by omitting it: the collector only
	// ever serves the in-process inner engine a map batch builds
	// (execution/subgraph/subgraph.go:220), whose items never leave the process.
	ArtifactUses *types.ArtifactUseCollector `json:"-"`
	// TraceCarrier holds W3C traceparent/tracestate propagation headers so the
	// runner can create properly-parented execution spans. Populated by the
	// control plane when dispatching; nil when tracing is disabled or unsampled.
	TraceCarrier map[string]string `json:"trace_carrier,omitempty"`
	// GroupPayload carries the full group execution context for TaskTypeGroupExec
	// tasks. Nil for regular node tasks. The control plane populates this from
	// BuildGroupLease/RecoverGroupLease and serializes it on the wire so the
	// runner has the group package, entry input, and idempotency key.
	GroupPayload *GroupLeasePayload `json:"group_payload,omitempty"`
	// SubgraphPayload carries one map batch's execution context for
	// TaskTypeNodeBatch tasks. Nil for every other task type. Like
	// GroupPayload it is authoritative: Input is nil on a batch lease.
	SubgraphPayload *SubgraphLeasePayload `json:"subgraph_payload,omitempty"`
}

// TaskRouting is the side-effect-free routing metadata for a queued task. It is
// used by control-plane dispatchers to pick a capable runner before issuing a
// lease, so queue backpressure does not consume handler attempts.
type TaskRouting struct {
	NodeType       string                  `json:"node_type"`
	NodeVersion    int                     `json:"node_version,omitempty"`
	RunnerSelector *types.RunnerSelector   `json:"runner_selector,omitempty"`
	Requirements   []CapabilityRequirement `json:"requirements,omitempty"`
}

// Deadline returns the wall-clock instant after which the lease is considered
// expired. Returns the zero time if either IssuedAt or TTL is unset.
func (l TaskLease) Deadline() time.Time {
	if l.IssuedAt.IsZero() || l.TTL <= 0 {
		return time.Time{}
	}
	return l.IssuedAt.Add(l.TTL)
}

// RunnerCapability describes a node type/version a runner can execute.
type RunnerCapability struct {
	NodeType string `json:"node_type"`
	Version  int    `json:"version,omitempty"`
}

// RunnerHeartbeat reports runner capacity and supported capabilities.
type RunnerHeartbeat struct {
	RunnerID     string             `json:"runner_id"`
	Capacity     int                `json:"capacity"`
	InFlight     int                `json:"in_flight"`
	Capabilities []RunnerCapability `json:"capabilities,omitempty"`
}

// ExecutionSnapshot is the engine's view of a running execution stored in the backend.
type ExecutionSnapshot struct {
	ID     types.ExecutionID
	Graph  *graph.Graph
	Status types.ExecutionStatus
	Params map[string]any
	// WorkflowID and WorkflowVersion identify the definition this execution
	// runs: the values captured at submission from the definition attached to
	// the submission context (WithWorkflowDef), so a reader of the snapshot can
	// name the workflow and the exact version it ran without the definition
	// still being registered. A sub-execution records its own resolved target's
	// identity; a rerun inherits its parent's when the submission carries no
	// definition of its own.
	//
	// Both stay empty when nothing attached an identity — an inline submission
	// with no definition id, for instance. Empty means unattributed, never "the
	// current workflow": guessing would report a run under a definition it may
	// never have executed.
	WorkflowID      types.WorkflowID `json:"workflow_id,omitempty"`
	WorkflowVersion string           `json:"workflow_version,omitempty"`
	// DefinitionHash is the definition hash the registry recorded for the
	// submitted definition, captured at submission (WithDefinitionHash) and
	// recorded verbatim, never recomputed from the graph. Like the id, it is
	// written only when the submission carried a workflow id: a hash with no id
	// cannot be resolved back to a workflow. Empty means unattributed or an
	// execution recorded before this field existed -- unknown, never a guess.
	DefinitionHash string `json:"definition_hash,omitempty"`
	// CreatedAt is when the backend created the execution, and UpdatedAt is the
	// wall clock of its latest status transition (creation included). The
	// inspect API exposes them so a client can time a run — the editor's run bar
	// needs a server-side start, and §6.8 derives a terminal run's duration as
	// UpdatedAt − CreatedAt. Both are zero for an execution recorded before the
	// backends stamped them, which readers must report as unknown rather than
	// substitute a client-observed instant.
	CreatedAt time.Time `json:"created_at,omitempty"`
	UpdatedAt time.Time `json:"updated_at,omitempty"`
	// Deadline is the absolute instant the whole execution must be over by:
	// CreatedAt (admission) plus Graph.Timeout(). It therefore counts queue
	// waiting and suspend/wait/approval time, and it is stamped only when the
	// graph declares settings.timeout > 0. The zero value means no
	// execution-level deadline.
	//
	// omitzero, not omitempty: encoding/json never treats a struct (time.Time)
	// as empty, so omitempty would still write "0001-01-01T00:00:00Z" for an
	// execution without a deadline.
	Deadline time.Time `json:"deadline,omitzero"`
	Runtime  *types.Runtime
	// Scope holds expression roots that belong to the EXECUTION rather than to
	// any one node: every node of this execution sees them, whatever its
	// position in the graph. Today its only producer is a map body, which puts
	// $item/$index/$items here.
	//
	// Params cannot carry them. engine/input.go reads snap.Params only for a
	// node with zero in-edges, so roots shipped as submission params reached the
	// body's ENTRY member and nothing else -- a two-member body failed at
	// "unknown name $index" and took the whole map node down with it. The DSL
	// promises these roots "body 内", not "body 入口".
	Scope   map[string]any
	TraceID string
	SpanID  string
	// TraceCarrier holds the W3C traceparent/tracestate headers captured at
	// submission (xflow.workflow.submit / xflow.workflow.invoke) so a later,
	// asynchronous dispatch (xflow.task.dispatch, potentially in a different
	// goroutine or control-plane replica) can extract a REAL W3C remote parent
	// for the dispatch span — not a trace_id/span_id string reconstruction
	// (RELEASE-GATES §4 forbids faking a parent from raw id strings). The
	// carrier round-trips through the W3C propagator, which preserves
	// tracestate and the sampled flag.
	TraceCarrier map[string]string `json:"trace_carrier,omitempty"`
	ParentID     types.ExecutionID // non-empty for sub-executions
	// ParentNode is the parent execution's node that started this execution,
	// non-empty only on a sub-workflow child. It is what tells a reader which
	// node of the parent to inspect for the wait, and its presence is what
	// distinguishes a sub-workflow child from a rerun (which carries ParentID
	// and RerunFrom, never ParentNode).
	ParentNode string `json:"parent_node,omitempty"`
	// Depth is this execution's sub-workflow nesting depth: 0 for an execution
	// nobody's child, parent's Depth + 1 for a child. It is the runtime bound
	// WithMaxSubWorkflowDepth enforces, and it exists precisely because the
	// compile-time cycle and depth checks only see the static reference graph —
	// a chain through dynamically resolved or cross-namespace references is
	// caught here or not at all.
	Depth int `json:"depth,omitempty"`
	// RerunFrom is the node a rerun-derived execution starts at: the node whose
	// result the parent execution did not reuse, and upstream of which every
	// unit was copied from the parent's own result. Empty for an execution this
	// engine started itself, and for a sub-execution, whose source is ParentID
	// rather than a node.
	RerunFrom string `json:"rerun_from,omitempty"`
	// PatchedNodes is the immutable, deterministically sorted set of ancestor
	// node names whose results a rerun was GIVEN rather than copied from the
	// parent. It is written once at creation and never rewritten: it is the
	// durable answer to "which results in this execution were fabricated, and
	// by whom" after the request and its audit row are gone. Empty on every
	// execution that was not a patched rerun.
	PatchedNodes []string `json:"patched_nodes,omitempty"`
	// Namespace is the namespace this execution was REGISTERED under (the
	// WorkflowDef.Namespace at submission), persisted so an asynchronous
	// dispatch can resolve sub-workflows without relying on the queue ctx.
	// Empty on snapshots written before this field existed; readers must fall
	// back to the ctx namespace in that case.
	Namespace string `json:"namespace,omitempty"`
	// TriggerKind names the path that started this execution (types.TriggerKind*
	// constants). It is server-derived at creation; an entry-unit trigger
	// stamps the node type that delivered the activation. Empty means UNKNOWN
	// (a snapshot written before the field existed, or a creation path that had
	// no source to record), never a default source.
	TriggerKind string `json:"trigger_kind,omitempty"`
	// Error is the execution-level failure reason recorded by
	// UpdateExecutionStatus. It is the ONLY carrier when no node holds the
	// reason: a cyclic execution that trips MaxAutoDepth fails with every node
	// at success, because scheduler.go rejects the downstream activation rather
	// than failing the node that tripped it. Without this field the reason was
	// write-only — both backends persisted it, but nothing read it back, so the
	// sole readback was the SQL audit row (executions.error_msg), invisible to
	// callers of the inspect API.
	Error string `json:"error,omitempty"`
	// TestRun marks an execution started in test mode (xflow.WithTestRun, or
	// "test": true on the HTTP invoke body). Its only consumer today is the
	// pin_data_mode=test_only gate: pinned nodes are served from pin_data only
	// when this is true. Backends must persist it with the snapshot, since the
	// gate is evaluated at dispatch time, possibly on another replica.
	TestRun bool `json:"test_run,omitempty"`
}

// ExecutionTriggerKind resolves the trigger kind to persist for a new
// execution: the snapshot's explicit value when a creation path recorded one,
// otherwise the lineage the snapshot carries. Both backends consult this one
// function, so "what started this execution" cannot differ between them.
//
// A direct creation is "api" because Submit/Invoke and the execute face are the
// same act in-process. A rerun is checked before a sub-workflow because a rerun
// carries both ParentID and RerunFrom, and the rerun is the more specific fact.
func ExecutionTriggerKind(s *ExecutionSnapshot) string {
	if s == nil {
		return ""
	}
	if s.TriggerKind != "" {
		return s.TriggerKind
	}
	if s.RerunFrom != "" {
		return types.TriggerKindRerun
	}
	if s.ParentID != "" {
		return types.TriggerKindSubWorkflow
	}
	return types.TriggerKindAPI
}

// TerminalExecutionError picks the execution-level failure reason to persist
// for a terminal execution.
//
// Both backends must agree on this, so it lives here rather than in either one:
// a cyclic reason wins over a node reason because the cyclic terminal path can
// carry a reason no node holds (MaxAutoDepth trips with the tripping node at
// success), and a non-failed status carries no reason at all so a success can
// never inherit a stale one.
func TerminalExecutionError(status types.ExecutionStatus, nodeErr, cyclicErr string) string {
	if status != types.ExecutionStatusFailed {
		return ""
	}
	if cyclicErr != "" {
		return cyclicErr
	}
	return nodeErr
}

// NodeSnapshot is the engine's view of a single node's latest state stored in
// the backend.
type NodeSnapshot struct {
	ExecutionID types.ExecutionID
	Name        string
	NodeIdx     int
	UnitIdx     int
	Status      types.NodeStatus
	LeaseID     LeaseID
	LeaseToken  LeaseToken
	Attempt     int
	// ActivationID is the latest cyclic activation version for this node.
	ActivationID int
	// AutoDepth is the automatic scheduling depth associated with the latest
	// activation. It is runtime metadata, not business history.
	AutoDepth int
	// LeaseIssuedAt / LeaseTTL track when the current lease was handed out and
	// for how long it is valid. The sweeper uses these to reclaim leases whose
	// runner crashed mid-execute. Both are zero for nodes without an active
	// lease.
	LeaseIssuedAt time.Time
	LeaseTTL      time.Duration
	// LeaseTaskType and LeasePayload preserve the exact queued task while a
	// lease is active or committing. They let crash recovery replay a resume
	// task without silently dropping its signal payload.
	LeaseTaskType TaskType
	LeasePayload  *types.SignalPayload
	// LeaseGeneration preserves Task.Generation with the lease, for the same
	// reason LeaseTaskType/LeasePayload are preserved: the sweeper rebuilds the
	// redelivered task from the lease record alone, so a generation that only
	// lived in the queue entry would come back as 0 and read as "first
	// generation" — resurrecting an abandoned generation's child on a reclaim.
	LeaseGeneration int
	// CommittedLeaseToken identifies the lease that produced the current
	// terminal state. It lets a retry after a lost commit response receive a
	// stable duplicate outcome without allowing a stale lease to advance the
	// graph.
	CommittedLeaseToken LeaseToken
	CommittedAttempt    int
	// StartedAt is the issue time of the FIRST lease this node ever received in
	// the execution, and FinishedAt is when it first reached a terminal status.
	// Both are write-once: a retry (a new attempt within the same activation)
	// and a duplicate commit must not restamp them, which is why every
	// acquire/commit rebuild below copies them forward instead of taking the
	// incoming value. They are zero when the fact never happened — a node that
	// was skipped or seeded from a parent never started, and one still running
	// has not finished — and inspect omits them in that case.
	StartedAt  time.Time
	FinishedAt time.Time
	// Output is the public node-snapshot projection. Private node output stays
	// in the runtime output store for downstream execution but is never present
	// here.
	Output map[string]any
	// PrivateOutput records that Output was intentionally redacted. It is also a
	// fail-closed fallback for public inspection when the compiled graph cannot
	// be loaded.
	PrivateOutput bool
	Port          string
	Error         string
	// ErrorDetails is the structured companion to Error: the producer's
	// ClassifiedError.Details for this failure, already bounded by
	// boundedErrorDetails at ingest. Error alone is a rendered string, so a
	// consumer could read "denied by policy" without learning WHICH of the
	// three sources denied the URL, or "timed out" without the phase; Details
	// was written by three node constructors and read by nothing until this
	// field and its read path existed.
	//
	// It is stored rather than recomputed because nothing downstream can
	// recompute it — by the time the commit lands, the *ClassifiedError has
	// been rendered to text and the original object is gone.
	//
	// It is NOT covered by PrivateOutput. The projection policy lives at the
	// single read surface (engine/inspect.go), not here, so that a stored
	// snapshot never has to be rewritten to change what is publicly visible.
	ErrorDetails map[string]any
	// ErrorKind, ErrorCode and Retryable are the machine-readable half of the
	// classification that produced ErrorDetails. They are copied verbatim from
	// the EffectiveClassification bound to the terminal commit and persisted
	// with it, so a consumer does not have to re-derive "was this transient?"
	// from prose.
	//
	// Retryable is a pointer on purpose: nil means "this failure was never
	// classified", which is a different fact from "classified, and explicitly
	// non-retryable" (false). Collapsing the two would make an unclassified
	// failure look like a deliberate no-retry decision.
	ErrorKind types.ErrorKind
	ErrorCode string
	Retryable *bool
	// ChildExecutionID is the child execution this node waited on, written by
	// the sub-workflow wait transition. It deliberately outlives the wait: a
	// finished node keeps it so an inspector can drill into the child a
	// completed (or failed) node ran, which is what makes the parent side of
	// the relationship auditable without a separate child index.
	//
	// Empty for every node that never waited on a child, and it names the LAST
	// child: a retried node's next park overwrites it, so it is never a mixture
	// of two attempts.
	ChildExecutionID types.ExecutionID
}

// NodeAttemptSummary is one bounded attempt record in a node's diagnostic
// history. It is captured only when diagnostic snapshots are enabled (see
// WithDiagnosticSnapshots) and is deliberately payload-free: a status, port,
// error classification and timings, never the node's input or output.
//
// Attempt is the per-activation attempt number (the same value the runner sees
// on its lease). Retryable is a pointer because "never classified" is a
// different fact from an explicit non-retryable verdict.
type NodeAttemptSummary struct {
	Attempt    int              `json:"attempt"`
	Status     types.NodeStatus `json:"status"`
	Port       string           `json:"port,omitempty"`
	Error      string           `json:"error,omitempty"`
	ErrorKind  types.ErrorKind  `json:"error_kind,omitempty"`
	ErrorCode  string           `json:"error_code,omitempty"`
	Retryable  *bool            `json:"retryable,omitempty"`
	StartedAt  *time.Time       `json:"started_at,omitempty"`
	FinishedAt *time.Time       `json:"finished_at,omitempty"`
}

// Diagnostic snapshot bounds. They are exported so every backend stores the
// same ceiling instead of choosing its own.
const (
	// MaxDiagnosticAttempts is the number of most-recent attempts kept per node.
	MaxDiagnosticAttempts = 5
	// MaxDiagnosticSnapshotBytes caps one resolved-input or attempt-history
	// JSON payload. An input over the cap is replaced by a truncation summary;
	// an attempt history is trimmed oldest-first until it fits.
	MaxDiagnosticSnapshotBytes = 32 * 1024
)

// ExpiredLease describes a node whose lease has passed its deadline and is
// eligible for reclamation by the sweeper.
type ExpiredLease struct {
	ExecutionID  types.ExecutionID
	NodeName     string
	NodeIdx      int
	UnitIdx      int
	LeaseID      LeaseID
	LeaseToken   LeaseToken
	IssuedAt     time.Time
	TTL          time.Duration
	ActivationID int
	AutoDepth    int
	// Namespace is the namespace that owns the execution. The sweeper uses it to
	// reconstruct the namespace context for reclaim so keys are looked up in the
	// correct namespace.
	Namespace namespace.Namespace
	// TaskType and Payload reproduce the original queued task exactly when a
	// running or committing lease is reclaimed after a process crash.
	TaskType TaskType
	Payload  *types.SignalPayload
	// Generation is the reclaimed task's generation. Like TaskType/Payload it
	// comes from the lease record itself (written by AcquireTaskLease and read
	// back by ListExpiredLeases), so a rebuild preserves whichever generation
	// claimed the node. Zero means "first generation", exactly as in Task.
	Generation int
}

// SubExecution tracks a child execution spawned by a loop/split node.
type SubExecution struct {
	// JSON tags are lowercase because the Redis expansion Lua
	// (completeExpandedSubExecutionLua) addresses these fields by name
	// (child.status / child.result). Without the tags Go marshaled Status/Result
	// capitalized, so the Lua's status transition silently never fired. Result is
	// NOT omitempty so an empty-object batch result round-trips as {} rather than
	// being dropped.
	ParentExecID types.ExecutionID     `json:"parent_exec_id"`
	ParentNode   string                `json:"parent_node"`
	ChildExecID  types.ExecutionID     `json:"child_exec_id"`
	BatchIndex   int                   `json:"batch_index"`
	Status       types.ExecutionStatus `json:"status"`
	Result       map[string]any        `json:"result"`
}

// ExecutionEvent is emitted when an execution lifecycle state changes.
type ExecutionEvent struct {
	ExecutionID types.ExecutionID     `json:"execution_id"`
	Status      types.ExecutionStatus `json:"status,omitempty"`
	Error       string                `json:"error,omitempty"`
	Data        map[string]any        `json:"data,omitempty"`
}

// ExecutionStreamEventType names the kind of one resumable execution stream
// event. The values are stable wire identifiers: clients branch on them, so
// rename one only together with every consumer.
type ExecutionStreamEventType string

const (
	// ExecutionStreamEventNodeClaimed is emitted when a node lease is
	// acquired: a runner (or the embedded engine) is about to execute it.
	ExecutionStreamEventNodeClaimed ExecutionStreamEventType = "node.claimed"
	// ExecutionStreamEventNodeCommitted is emitted when a node reaches a
	// terminal state through a fenced commit.
	ExecutionStreamEventNodeCommitted ExecutionStreamEventType = "node.committed"
	// ExecutionStreamEventNodeSuspended is emitted when a node parks on a
	// signal, timer or approval.
	ExecutionStreamEventNodeSuspended ExecutionStreamEventType = "node.suspended"
	// ExecutionStreamEventNodeRetried is emitted when a transient failure
	// schedules another attempt.
	ExecutionStreamEventNodeRetried ExecutionStreamEventType = "node.retried"
	// ExecutionStreamEventExecutionStatus is emitted for execution lifecycle
	// transitions, creation included. Its Status is the ExecutionStatus.
	ExecutionStreamEventExecutionStatus ExecutionStreamEventType = "execution.status"
)

// ExecutionStreamEvent is one event on an execution's resumable event stream.
//
// It deliberately carries NO node output and no credential material: the
// stream is an observation surface, and a node's output may be private
// (PrivateOutput) or hold secrets. Consumers that need output use Inspect,
// which applies the graph's privacy projection.
//
// ID is the backend-assigned stream id. It is opaque to clients and is what
// Last-Event-ID resumes after. Type and ExecutionID are always present; the
// remaining fields are populated only when they apply to the event.
type ExecutionStreamEvent struct {
	ID          string                   `json:"id"`
	Type        ExecutionStreamEventType `json:"type"`
	ExecutionID types.ExecutionID        `json:"execution_id"`
	Node        string                   `json:"node,omitempty"`
	Status      string                   `json:"status,omitempty"`
	Attempt     int                      `json:"attempt,omitempty"`
	Port        string                   `json:"port,omitempty"`
	Error       string                   `json:"error,omitempty"`
	ErrorKind   types.ErrorKind          `json:"error_kind,omitempty"`
	ErrorCode   string                   `json:"error_code,omitempty"`
	// Retryable is nil when the failure was never classified, which is a
	// different fact from an explicit non-retryable verdict.
	Retryable *bool     `json:"retryable,omitempty"`
	Timestamp time.Time `json:"timestamp"`
}

// IsTerminalExecution reports whether this is the execution.status event for a
// terminal execution status. Streams end after it, so consumers can use it both
// to stop reading and to decide a reconnect cannot produce more events.
func (e ExecutionStreamEvent) IsTerminalExecution() bool {
	return e.Type == ExecutionStreamEventExecutionStatus &&
		types.IsTerminalExecutionStatus(types.ExecutionStatus(e.Status))
}

// cloneBoolPtr detaches a *bool from the value it was read from, so a snapshot
// handed to a store cannot be mutated through the caller's pointer and a
// snapshot read back cannot be mutated through the stored one.
func cloneBoolPtr(v *bool) *bool {
	if v == nil {
		return nil
	}
	cp := *v
	return &cp
}
