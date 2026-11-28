package engine

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/xbcio/xflow/engine/graph"
	"github.com/xbcio/xflow/types"
)

// ErrExecutionNotRerunnable reports an execution whose status this operation
// does not rerun from. Only the terminal statuses a caller can act on are
// rerunnable — failed, canceled and timeout — plus success when the caller asks
// for it explicitly; a running or queued execution is not rerun, it is allowed
// to finish (or paused and canceled).
var ErrExecutionNotRerunnable = errors.New("execution is not in a rerunnable status")

// ErrRerunNodeNotFound reports a from-node name that the execution's graph does
// not define. The graph is the one the execution ran, so a name that is not in
// it names a node that execution never had.
var ErrRerunNodeNotFound = errors.New("rerun node is not in the execution's graph")

// ErrRerunGraphUnsupported reports a graph shape rerun-from-node cannot seed.
//
// Two shapes are refused rather than approximated. A cyclic graph keeps its
// scheduling state in activation counters rather than in the per-unit in-degree
// the seed writes, so a seeded prefix would not mean what it means on an
// acyclic one. A GROUP unit's result is a runtime activation with boundary
// exits rather than a node result, and the seed records node units only — so a
// graph that has one outside the rerun subtree cannot be copied as resolved.
var ErrRerunGraphUnsupported = errors.New("graph shape does not support rerun from a node")

// ErrRerunUpstreamIncomplete reports a node upstream of the rerun point whose
// result cannot be copied: it never reached a terminal outcome in the execution
// being rerun (it was still running, pending, or failed), so the new execution
// has no input for it. The caller can rerun from that node instead, which is
// the point at which the missing result stops being an input — or, with the
// execution.rerun.patch grant, supply a replacement result for it.
var ErrRerunUpstreamIncomplete = errors.New("a node upstream of the rerun point has no result to copy")

// ErrRerunPatchForbidden reports a patch of a node whose result the engine will
// never let a caller fabricate: an approval gate, a wait/suspend node, any
// trigger/entry node, or a node whose output policy is private.
//
// The rule is enforced here in code, not only in the API layer, because the
// engine is also reachable in-process (SDK, tests). Patching an approval would
// turn "a human approved" into "the caller claimed one did"; patching a trigger
// would forge the fact that an external event arrived; patching a private node
// would route data the definition deliberately kept out of the public surface.
var ErrRerunPatchForbidden = errors.New("rerun patch targets a node whose result may not be supplied")

// ErrRerunPatchInvalid reports a patch of a node that is not a strict ancestor
// of the rerun point — an unknown name, the from-node itself, a downstream
// node, or a node outside the graph. A patch is an INPUT to the rerun, never a
// replacement for work the rerun exists to perform.
var ErrRerunPatchInvalid = errors.New("rerun patch names a node that is not a strict ancestor of the rerun point")

// ErrRerunPortIncompatible reports an output port that does not exist on the
// node in the graph that will run. It covers both a patched port and an
// ancestor's recorded port when a cross-version TargetGraph is supplied: a port
// the new graph does not define cannot route the copied result to the rerun
// subtree, so accepting it would silently strand the execution.
var ErrRerunPortIncompatible = errors.New("rerun output port is not defined by the graph that will run")

// PatchedNodeOutput is one caller-supplied result for an ancestor of the rerun
// point. It exists so an operator can rerun from a node whose upstream cannot
// be copied — because the upstream failed, never ran, or is being replaced —
// without rewriting the parent execution.
//
// Output is the node's result data as a downstream expression would read it.
// Port is the output port it leaves through; when empty the engine defaults it
// (see resolveRerunPatchPort) and then validates it against the graph that will
// run. The data is treated as already-public: a private-output node is refused
// rather than redacted, because a patch IS the output.
type PatchedNodeOutput struct {
	Port   string         `json:"port,omitempty"`
	Output map[string]any `json:"output,omitempty"`
}

// RerunRequest describes one rerun-from-node: which terminal execution to
// derive from, where its re-execution starts, and whether a successful parent
// is an acceptable source.
type RerunRequest struct {
	// ExecutionID is the execution to rerun. It is never modified.
	ExecutionID types.ExecutionID
	// FromNode is the node the new execution starts at. Everything upstream of
	// it is copied from the parent's result; it and everything downstream of it
	// run again.
	FromNode string
	// IncludeSuccess accepts a successful parent. Failed, canceled and timeout
	// parents are always accepted.
	IncludeSuccess bool
	// AllowCyclicCheckpoint opts a cyclic graph into rerun-from-node. The
	// default is false: without it a cyclic graph is refused exactly as before,
	// because cyclic scheduling keeps its position in activation counters rather
	// than the per-unit in-degree a seed writes. When true, the engine verifies
	// every predecessor outside the rerun subtree reached a terminal result (or
	// was patched), seeds those units with their recorded state and arrivals,
	// and starts FromNode itself when no seeded arrival can reach it.
	AllowCyclicCheckpoint bool
	// IdempotencyKey, when set, makes the rerun safe to retry: the new
	// execution's ID is derived from the parent and the key, and a retry with
	// the same key and the same request returns the execution the first attempt
	// created instead of creating another. The same key with a different
	// request — including different patches, overrides or target version — is
	// refused with ErrIdempotencyConflict.
	IdempotencyKey string

	// PatchNodeOutputs replaces the recorded result of strict ancestors of
	// FromNode. Keys are node names. This is a high-privilege operation: the
	// API layer requires the separate execution.rerun.patch scope, and the
	// engine independently refuses nodes it cannot legally let a caller
	// fabricate (see ErrRerunPatchForbidden / ErrRerunPatchInvalid).
	PatchNodeOutputs map[string]PatchedNodeOutput
	// OverrideParams merges onto a clone of the parent's submission params when
	// the new execution's snapshot is built. Keys not named keep the parent's
	// values; the parent snapshot is never touched.
	OverrideParams map[string]any
	// TargetGraph, when non-nil, is the compiled definition the rerun should
	// run instead of the parent's own graph (cross-version rerun). The API/SDK
	// layer resolves a workflow version and compiles it, because the engine
	// deliberately has no WorkflowRegistry dependency. The engine still
	// validates the plan against it: FromNode must exist, the graph must be
	// acyclic, no group unit may sit outside the rerun subtree, and every
	// required ancestor's recorded port must still exist on the new graph.
	TargetGraph *graph.Graph
	// TargetWorkflowVersion and TargetDefinitionHash are the identity of
	// TargetGraph, stamped on the new snapshot. Empty values fall back to the
	// parent's identity rather than leaving the derived execution unattributed.
	TargetWorkflowVersion string
	TargetDefinitionHash  string
}

// RerunResult reports the execution the rerun created.
type RerunResult struct {
	// ExecutionID is the NEW execution. The parent is untouched: its node
	// results, leases and audit history stay exactly as they were.
	ExecutionID types.ExecutionID
	// Queued is true when the workflow's concurrency policy parked the new
	// execution in its QUEUE-mode line instead of starting it. The copied
	// upstream results exist either way; only the delivery of the work waits.
	Queued bool
	// QueuePosition is the parked execution's 1-based place in line, 0
	// otherwise.
	QueuePosition int
	// Duplicate is true when the request's IdempotencyKey had already created
	// this execution: nothing was created by this call, and Queued and
	// QueuePosition are not reported.
	Duplicate bool
	// PatchedNodes is the immutable, deterministically sorted list of ancestor
	// nodes whose results this rerun was given instead of copied. It is also
	// persisted on the new execution's snapshot and projected by Inspect, so
	// "which results were fabricated" survives the request.
	PatchedNodes []string
}

// Rerun derives a new execution from a terminal one, starting at FromNode.
//
// The new execution is a submission whose prefix is already decided: every unit
// that is not FromNode or downstream of it is recorded as resolved from the
// parent's own result — its stored output and port for a unit that ran, its
// skip for a unit the parent resolved without running — and FromNode and its
// downstream run again. The parent is never written to, which is the whole
// reason a rerun creates an execution instead of resetting nodes: a lease or a
// fence issued to the old execution cannot be confused with the new one, and the
// audit trail keeps both.
//
// The work is one store transition (ExecutionSeeder). What this method decides
// is the partition — which units are copied, which are re-run — and the
// admission the new execution contends for, which is its own graph's: a rerun
// is judged by the definition that ran, so a limit lowered since then does not
// retroactively refuse it and a limit raised does not retroactively admit it.
// With a TargetGraph the admission is the target definition's own, because that
// is the definition the new execution will run.
//
// A store without the capability reports ErrRerunUnsupported, and a graph that
// declares a concurrency limit on a store that cannot enforce one fails closed
// with ErrConcurrencyUnsupported, exactly as every other creation path does.
func (e *Engine) Rerun(ctx context.Context, req RerunRequest) (RerunResult, error) {
	seeder, ok := e.state.(ExecutionSeeder)
	if !ok {
		return RerunResult{}, fmt.Errorf("rerun %q: %w", req.ExecutionID, ErrRerunUnsupported)
	}

	parent, err := e.state.GetExecution(ctx, req.ExecutionID)
	if err != nil {
		return RerunResult{}, fmt.Errorf("rerun %q: %w", req.ExecutionID, err)
	}
	if parent == nil {
		return RerunResult{}, fmt.Errorf("rerun %q: %w", req.ExecutionID, ErrExecutionNotFound)
	}
	if !rerunnableStatus(parent.Status, req.IncludeSuccess) {
		return RerunResult{}, fmt.Errorf("rerun %q from %q: status %q: %w",
			req.ExecutionID, req.FromNode, parent.Status, ErrExecutionNotRerunnable)
	}
	// A target identity without a target graph would label the new execution
	// with a version it did not run. Refuse the half-request instead of
	// stamping a lie into the audit record.
	if req.TargetGraph == nil && (req.TargetWorkflowVersion != "" || req.TargetDefinitionHash != "") {
		return RerunResult{}, fmt.Errorf("rerun %q: target workflow version/definition hash requires a compiled TargetGraph", req.ExecutionID)
	}

	// The parent's own graph, loaded from the store rather than taken from the
	// snapshot: GetExecution's graph is a process-local cache on the key-value
	// backend, and a rerun is typically issued on a replica that never ran the
	// original.
	parentGraph, err := e.loadGraph(ctx, req.ExecutionID)
	if err != nil {
		return RerunResult{}, fmt.Errorf("rerun %q: %w", req.ExecutionID, err)
	}
	// A cross-version rerun names its own graph, so an expired parent
	// definition is not fatal there. Without one, "the definition is gone with
	// its keys" is what an expired retention looks like, and "not found" is the
	// honest answer.
	g := parentGraph
	if req.TargetGraph != nil {
		g = req.TargetGraph
	}
	if g == nil {
		return RerunResult{}, fmt.Errorf("rerun %q: %w", req.ExecutionID, ErrExecutionNotFound)
	}

	plan, err := e.rerunPlan(ctx, g, parentGraph, req)
	if err != nil {
		return RerunResult{}, err
	}

	// Fail closed, like every other creation path. A rerun copies a prefix, and
	// the copied nodes' results are all it reuses — but the plan's to-run set is
	// not inspected here for the same reason the concurrency gate below does not
	// inspect it: the graph declares what the deployment must be able to run,
	// and an engine that cannot run it at all should refuse before a claim is
	// taken rather than discover it one dispatch later.
	if err := e.admitSubWorkflows(g); err != nil {
		return RerunResult{}, fmt.Errorf("rerun %q: %w", req.ExecutionID, err)
	}

	admission := concurrencyAdmissionFor(ctx, g)
	if admission != nil {
		// Fail closed, like every other creation path: a store that cannot
		// enforce the limit would run the rerun unlimited, which is the one
		// outcome the definition declared the limit to prevent.
		if _, ok := e.state.(ConcurrencyLimitedStateStore); !ok {
			return RerunResult{}, fmt.Errorf("workflow %q: %w", admission.Workflow, ErrConcurrencyUnsupported)
		}
	}

	// The id is minted here rather than taken from the submission context's
	// pre-allocation slot, and the difference is load-bearing: that slot carries
	// the id the caller ALREADY addressed — for an execution-scoped route it is
	// the path's execution id, injected so Submit/Invoke can persist the id the
	// admission audit row recorded. A rerun's audit row names the execution
	// being rerun, so adopting that id would make this method write over the
	// very execution it exists to leave untouched.
	newID := NewExecutionID()
	var idem idempotentStart
	if req.IdempotencyKey != "" {
		fp, err := rerunFingerprint(req)
		if err != nil {
			return RerunResult{}, err
		}
		// The claim is taken once every refusal that depends only on the
		// request has been made, so a rerun the engine would refuse never holds
		// a key; and before anything is written, so a retry finds either the
		// execution or a claim it can take over.
		idem, err = e.claimIdempotency(ctx, g, rerunIdempotencyScope(req.ExecutionID), req.IdempotencyKey, fp)
		if err != nil {
			return RerunResult{}, fmt.Errorf("rerun %q: %w", req.ExecutionID, err)
		}
		if idem.duplicate {
			return RerunResult{ExecutionID: idem.id, Duplicate: true, PatchedNodes: sortedPatchNames(req.PatchNodeOutputs)}, nil
		}
		newID = idem.id
	}
	res, err := e.seedRerun(ctx, seeder, req, parent, g, plan, admission, newID)
	e.settleIdempotency(ctx, idem, err)
	if err == nil {
		e.logInfo(ctx, "execution rerun created",
			"parent_execution_id", string(req.ExecutionID),
			"execution_id", string(res.ExecutionID),
			"from_node", req.FromNode,
			"patched_nodes", res.PatchedNodes,
			"duplicate", res.Duplicate)
	}
	return res, err
}

// seedRerun creates the rerun's execution under newID: the snapshot, the
// seeded prefix and the start intent, in one store transition.
func (e *Engine) seedRerun(ctx context.Context, seeder ExecutionSeeder, req RerunRequest, parent *ExecutionSnapshot, g *graph.Graph, plan rerunPlan, admission *ConcurrencyAdmission, newID types.ExecutionID) (RerunResult, error) {
	params := cloneMap(parent.Params)
	if len(req.OverrideParams) > 0 {
		if params == nil {
			params = make(map[string]any, len(req.OverrideParams))
		}
		for key, value := range req.OverrideParams {
			params[key] = value
		}
	}
	snap := &ExecutionSnapshot{
		ID:      newID,
		Graph:   g,
		Status:  types.ExecutionStatusRunning,
		Params:  params,
		Runtime: cloneRuntime(parent.Runtime),
		// The link to what this execution derives from. It is what makes the
		// rerun traceable after the parent's keys expire.
		ParentID:  req.ExecutionID,
		RerunFrom: req.FromNode,
		// Recorded explicitly rather than inferred from ParentID: a rerun is a
		// different act from a sub-workflow child, and both carry a parent.
		TriggerKind: types.TriggerKindRerun,
		// The immutable record of which ancestor results were supplied rather
		// than copied. Sorted so the same request always produces the same
		// snapshot bytes.
		PatchedNodes: plan.patchedNodes,
	}
	attachSubmissionMetadata(ctx, snap)
	// A rerun is a new execution with a new clock: the snapshot above copies
	// nothing of the parent's CreatedAt or Deadline, so the budget restarts.
	stampExecutionDeadline(snap)
	// A rerun resolves its graph from the parent's stored definition, so the
	// definition is not on the ctx and the submission metadata cannot supply the
	// registration namespace. The parent is the source for what a rerun inherits
	// (TestRun and Scope below follow the same rule); an empty parent namespace
	// is a pre-change execution and leaves dispatch on its ctx fallback.
	if snap.Namespace == "" {
		snap.Namespace = parent.Namespace
	}
	// A rerun of a test run stays a test run, and a rerun issued with no scope
	// of its own keeps the parent's: the context is the newer authority (see
	// attachSubmissionMetadata), and the parent is the only other source. Losing
	// TestRun would serve a debugging rerun's pinned nodes for real.
	if !TestRunFromContext(ctx) {
		snap.TestRun = parent.TestRun
	}
	if len(snap.Scope) == 0 {
		snap.Scope = cloneMap(parent.Scope)
	}
	// A rerun carries no definition of its own: the HTTP path attaches the
	// parent's, but a direct engine rerun may not. The parent snapshot is the
	// authoritative record of what is being rerun, so identity falls back to it
	// rather than leaving the derived execution unattributed.
	if snap.WorkflowID == "" {
		snap.WorkflowID = parent.WorkflowID
	}
	// A version without an id is a half identity (see attachSubmissionMetadata):
	// a parent recorded before that rule may still carry one, and copying it
	// alone would make the derived execution report a version belonging to no
	// workflow.
	if snap.WorkflowID != "" && snap.WorkflowVersion == "" {
		snap.WorkflowVersion = parent.WorkflowVersion
	}
	// A rerun executes the parent's own graph (loadGraph from the parent's
	// stored definition), so the hash of what runs is the parent snapshot's,
	// not whatever the submission context carried. Same id: inherit it and
	// overwrite the context value. Different id: this rerun cannot name the
	// parent's definition, so it carries no hash rather than a mismatched one.
	if snap.WorkflowID != "" && snap.WorkflowID == parent.WorkflowID {
		snap.DefinitionHash = parent.DefinitionHash
	} else {
		snap.DefinitionHash = ""
	}
	// A cross-version rerun runs a definition the parent did not: stamp the
	// accepted target identity over the inherited one. An empty component falls
	// back to the parent (already copied above), never to a guess.
	if req.TargetGraph != nil {
		snap.Graph = req.TargetGraph
		if req.TargetWorkflowVersion != "" {
			snap.WorkflowVersion = req.TargetWorkflowVersion
		}
		if req.TargetDefinitionHash != "" {
			snap.DefinitionHash = req.TargetDefinitionHash
		} else if snap.DefinitionHash == "" {
			snap.DefinitionHash = parent.DefinitionHash
		}
	}
	ctx = attachTransientHint(ctx, g)

	entries := []OutboxEntry(nil)
	if plan.startTask != nil {
		task := *plan.startTask
		task.ExecutionID = newID
		// The id is the submission path's, so a rerun's start intent is
		// addressable by the same rules as any other root intent.
		entries = append(entries, OutboxEntry{ID: initialOutboxID(newID, task.NodeName, 0), Task: task})
	}

	resp, err := seeder.SeedExecution(ctx, SeedExecutionRequest{
		Execution: snap,
		Units:     plan.units,
		Entries:   entries,
		Admission: admission,
	})
	if err != nil {
		// The refusals a caller acts on keep their sentinel and gain the
		// workflow they belong to, exactly as the submission path reports them:
		// a reached limit is a 429, not a failed rerun.
		switch {
		case errors.Is(err, ErrConcurrencyLimit):
			return RerunResult{}, fmt.Errorf("workflow %q: %w", admission.Workflow, ErrConcurrencyLimit)
		case errors.Is(err, ErrConcurrencyQueueUnsupported):
			return RerunResult{}, fmt.Errorf("workflow %q: %w", admission.Workflow, ErrConcurrencyQueueUnsupported)
		case errors.Is(err, ErrConcurrencyQueueFull):
			return RerunResult{}, fmt.Errorf("workflow %q: %w", admission.Workflow, ErrConcurrencyQueueFull)
		}
		return RerunResult{}, fmt.Errorf("rerun %q from %q: %w", req.ExecutionID, req.FromNode, err)
	}

	e.cacheExecutionGraph(newID, g)
	if !resp.Queued {
		// Best effort, like the submission path's: the state and the intents
		// were committed together, so a temporary queue outage is a deferred
		// delivery, not a failed rerun.
		e.flushInitialOutbox(ctx, newID)
	}
	e.notifySkip(ctx, flowRerun, resp.Skipped)

	status := types.ExecutionStatusRunning
	if resp.Queued {
		status = types.ExecutionStatusQueued
	}
	e.streamExecutionStatus(ctx, newID, status, "")

	return RerunResult{
		ExecutionID:   newID,
		Queued:        resp.Queued,
		QueuePosition: resp.QueuePosition,
		PatchedNodes:  plan.patchedNodes,
	}, nil
}

// rerunPlan is the resolution of one rerun: the units to record as already
// decided, and — when no arrival can reach the rerun point — the task that has
// to be started outright.
//
// The task is carried without an execution ID because the plan is computed
// before the new execution exists: a refused plan must not have minted one, and
// an ID is only meaningful once the plan it belongs to is accepted.
type rerunPlan struct {
	units     []SeedUnit
	startTask *Task
	// patchedNodes is the sorted, validated list of supplied ancestor results.
	patchedNodes []string
}

// rerunPartition is the three-way split of a rerun's graph around its rerun
// point. Every unit is in exactly one set:
//
//   - the RERUN subtree (rerunning): the from-unit and everything reachable
//     from it. These run again, so nothing about them is seeded.
//   - the CLOSURE: the strict ancestors of the from-unit. Every one of them is
//     an input to the rerun.
//   - the REST: units that are neither. They are copied too, but a unit the
//     parent left unresolved is recorded as skipped rather than refused.
type rerunPartition struct {
	fromNode     int
	fromUnit     int
	predecessors [][]int
	closure      []bool // unit-indexed
	rerunning    []bool // unit-indexed
}

// partitionRerun validates the rerun point and computes the unit partition.
func partitionRerun(g *graph.Graph, fromNode string, allowCyclicCheckpoint bool) (rerunPartition, error) {
	if g.AllowCycles() && !allowCyclicCheckpoint {
		return rerunPartition{}, ErrRerunGraphUnsupported
	}
	nodeIdx, ok := g.NodeIndex(fromNode)
	if !ok {
		return rerunPartition{}, ErrRerunNodeNotFound
	}
	fromUnit := g.UnitIndexForNode(nodeIdx)
	if fromUnit < 0 || fromUnit >= g.UnitCount() || g.UnitKindAt(fromUnit) == graph.UnitGroup {
		return rerunPartition{}, ErrRerunGraphUnsupported
	}

	unitCount := g.UnitCount()
	predecessors := make([][]int, unitCount)
	for u := 0; u < unitCount; u++ {
		for _, edge := range g.UnitOutEdges(u) {
			predecessors[edge.DstUnit] = append(predecessors[edge.DstUnit], u)
		}
	}
	// The rerun subtree, by breadth-first walk over the from-unit's successors.
	rerunning := make([]bool, unitCount)
	rerunning[fromUnit] = true
	for queue := []int{fromUnit}; len(queue) > 0; {
		u := queue[0]
		queue = queue[1:]
		for _, edge := range g.UnitOutEdges(u) {
			if !rerunning[edge.DstUnit] {
				rerunning[edge.DstUnit] = true
				queue = append(queue, edge.DstUnit)
			}
		}
	}
	// The closure, walked the same way over the reversed edges. A unit is a
	// strict ancestor: the from-unit itself is never in it, which is why the
	// walk starts from the from-unit's predecessors rather than from it.
	closure := make([]bool, unitCount)
	for queue := append([]int(nil), predecessors[fromUnit]...); len(queue) > 0; {
		u := queue[0]
		queue = queue[1:]
		// On a cyclic graph the reverse walk can return to the rerun point.
		// Closure means STRICT ancestors, so the from-unit is never in it; a
		// patch targeting it is refused, exactly as on an acyclic graph.
		if u == fromUnit || closure[u] {
			continue
		}
		closure[u] = true
		queue = append(queue, predecessors[u]...)
	}
	return rerunPartition{
		fromNode:     nodeIdx,
		fromUnit:     fromUnit,
		predecessors: predecessors,
		closure:      closure,
		rerunning:    rerunning,
	}, nil
}

// rerunPlan partitions the graph around the rerun point, validates any
// caller-supplied patches, and reads the parent's results for the part that is
// copied.
//
// g is the graph the new execution will run (the parent's own, or a
// cross-version TargetGraph). parentGraph is the graph the parent ran, used
// only to verify that a patched node existed in the execution being derived
// from; it may be nil when a TargetGraph was supplied and the parent's
// definition has expired.
func (e *Engine) rerunPlan(ctx context.Context, g *graph.Graph, parentGraph *graph.Graph, req RerunRequest) (rerunPlan, error) {
	partition, err := partitionRerun(g, req.FromNode, req.AllowCyclicCheckpoint)
	if err != nil {
		return rerunPlan{}, fmt.Errorf("rerun %q from %q: %w", req.ExecutionID, req.FromNode, err)
	}
	patches, patchedNodes, err := e.rerunPatches(ctx, g, parentGraph, req, partition)
	if err != nil {
		return rerunPlan{}, err
	}

	// A predecessor of the rerun subtree is an input even when the graph is
	// cyclic and the reverse closure does not reach it (a back edge can put a
	// predecessor outside every path from which the from-unit descends). At a
	// checkpoint it must still have a result to copy, or a patch.
	feedsRerunning := rerunSubtreePredecessors(g, partition)

	plan := rerunPlan{patchedNodes: patchedNodes}
	for u := 0; u < g.UnitCount(); u++ {
		if partition.rerunning[u] {
			continue
		}
		if g.UnitKindAt(u) == graph.UnitGroup {
			return rerunPlan{}, fmt.Errorf("rerun %q from %q: group unit %q is outside the rerun subtree: %w",
				req.ExecutionID, req.FromNode, g.UnitDisplayName(u), ErrRerunGraphUnsupported)
		}
		required := partition.closure[u] || (g.AllowCycles() && feedsRerunning[u])
		unit, err := e.rerunResolution(ctx, req.ExecutionID, g, u, required, patches, req.TargetGraph != nil)
		if err != nil {
			return rerunPlan{}, err
		}
		plan.units = append(plan.units, unit)
	}

	// The from-unit is scheduled by an arrival from its predecessors — unless no
	// seeded arrival can reach it. On an acyclic graph that is exactly "no
	// in-edges". On a cyclic checkpoint it is also true when every predecessor
	// is inside the rerun subtree: a back edge may give it an in-degree, but the
	// only units that could deliver that arrival are themselves being re-run.
	if g.UnitInDegreeAt(partition.fromUnit) == 0 ||
		(g.AllowCycles() && req.AllowCyclicCheckpoint && !cyclicFromNodeReachedByActiveSeedArrival(g, partition, plan.units)) {
		activation := 0
		if g.AllowCycles() {
			// A seeded cyclic execution starts a fresh activation sequence.
			activation = 1
		}
		plan.startTask = &Task{
			NodeName:     req.FromNode,
			NodeIdx:      partition.fromNode,
			UnitIdx:      partition.fromUnit,
			Type:         execTaskTypeForNode(g.NodeAt(partition.fromNode)),
			ActivationID: activation,
		}
	}
	return plan, nil
}

// rerunSubtreePredecessors marks every unit outside the rerun subtree that has
// an edge into it. Those units are inputs to the checkpoint regardless of
// whether the reverse closure reaches them.
func rerunSubtreePredecessors(g *graph.Graph, partition rerunPartition) []bool {
	out := make([]bool, g.UnitCount())
	for u := 0; u < g.UnitCount(); u++ {
		if partition.rerunning[u] {
			continue
		}
		for _, edge := range g.UnitOutEdges(u) {
			if partition.rerunning[edge.DstUnit] {
				out[u] = true
				break
			}
		}
	}
	return out
}

// cyclicFromNodeReachedByActiveSeedArrival reports whether a seeded unit will
// actually schedule the rerun point: an arrival from a unit the parent skipped
// carries no active input and could resolve the from-unit as skip, which is
// never what a checkpoint means. When no active seeded arrival remains, only an
// explicit start intent can begin the checkpoint.
func cyclicFromNodeReachedByActiveSeedArrival(_ *graph.Graph, partition rerunPartition, units []SeedUnit) bool {
	for _, unit := range units {
		for _, arrival := range unit.Downstream {
			if arrival.NodeIdx == partition.fromNode && arrival.ActiveCount > 0 {
				return true
			}
		}
	}
	return false
}

// rerunPatches validates every requested patch and resolves it to the port and
// output the seed will record. It is the anti-bypass half of the feature: the
// API layer gates the OPERATION, and this function gates each NODE.
//
// The checks, in order:
//
//  1. the node exists in the graph that will run, exists in the parent's graph
//     when that is still readable, and maps to a unit in the strict ancestor
//     closure (never the from-unit, a downstream node, or an unreachable one);
//  2. the node is not something a caller may never fabricate — an approval
//     gate, a wait node, a trigger/entry node, or a private-output node (the
//     graph policy OR the parent execution's own recorded marker);
//  3. its port exists on the node in the graph that will run.
//
// The returned map is keyed by node name and holds defensive copies, so the
// caller cannot mutate the request's maps through the seed.
func (e *Engine) rerunPatches(ctx context.Context, g, parentGraph *graph.Graph, req RerunRequest, partition rerunPartition) (map[string]rerunPatch, []string, error) {
	if len(req.PatchNodeOutputs) == 0 {
		return nil, nil, nil
	}
	out := make(map[string]rerunPatch, len(req.PatchNodeOutputs))
	names := sortedPatchNames(req.PatchNodeOutputs)
	for _, name := range names {
		patch := req.PatchNodeOutputs[name]
		nodeIdx, ok := g.NodeIndex(name)
		if !ok {
			return nil, nil, fmt.Errorf("rerun %q: patch node %q is not in the graph that will run: %w",
				req.ExecutionID, name, ErrRerunPatchInvalid)
		}
		if parentGraph != nil {
			if _, ok := parentGraph.NodeIndex(name); !ok {
				return nil, nil, fmt.Errorf("rerun %q: patch node %q is not in the execution being rerun: %w",
					req.ExecutionID, name, ErrRerunPatchInvalid)
			}
		}
		unitIdx := g.UnitIndexForNode(nodeIdx)
		if unitIdx < 0 || unitIdx >= len(partition.closure) ||
			!partition.closure[unitIdx] || unitIdx == partition.fromUnit ||
			// A cyclic back edge can put a rerunning unit in the strict-ancestor
			// closure too. A patch is an INPUT to work that re-runs; supplying
			// the result of a unit this rerun exists to run would skip it.
			partition.rerunning[unitIdx] {
			return nil, nil, fmt.Errorf("rerun %q from %q: patch node %q is not a strict ancestor of the rerun point: %w",
				req.ExecutionID, req.FromNode, name, ErrRerunPatchInvalid)
		}
		meta := g.NodeAt(nodeIdx)
		if rerunPatchNodeForbidden(g, nodeIdx, meta) {
			return nil, nil, fmt.Errorf("rerun %q: patch node %q (%s) may not be supplied: %w",
				req.ExecutionID, name, meta.Type, ErrRerunPatchForbidden)
		}
		current, err := e.state.GetNode(ctx, req.ExecutionID, name)
		if err != nil {
			return nil, nil, fmt.Errorf("rerun %q: read node %q for patch: %w", req.ExecutionID, name, err)
		}
		if current != nil && current.PrivateOutput {
			return nil, nil, fmt.Errorf("rerun %q: patch node %q recorded a private output: %w",
				req.ExecutionID, name, ErrRerunPatchForbidden)
		}
		port := resolveRerunPatchPort(g, nodeIdx, patch.Port, current)
		if !rerunOutputPortValid(g, nodeIdx, port) {
			return nil, nil, fmt.Errorf("rerun %q: patch node %q port %q is not defined by the graph that will run: %w",
				req.ExecutionID, name, port, ErrRerunPortIncompatible)
		}
		out[name] = rerunPatch{port: port, output: cloneMap(patch.Output)}
	}
	return out, names, nil
}

// rerunPatch is one validated patch: the resolved port and a defensive copy of
// the supplied output.
type rerunPatch struct {
	port   string
	output map[string]any
}

// rerunPatchNodeForbidden reports whether a node's result may never be supplied
// by a caller. The rule is type-based rather than name-based: a definition can
// rename an approval node freely, and the trust boundary follows what the node
// DOES.
func rerunPatchNodeForbidden(g *graph.Graph, nodeIdx int, meta graph.NodeMeta) bool {
	if meta.Type == "xflow.approval" || meta.Type == "xflow.wait" {
		return true
	}
	if meta.Kind == types.NodeKindTrigger || strings.HasPrefix(meta.Type, "xflow.trigger.") {
		return true
	}
	// An entry node's activation is the control plane's fact (a trigger fired,
	// an operator chose an entry), never a caller's claim.
	if _, ok := g.EntryIndex(meta.Name); ok {
		return true
	}
	if meta.Output != nil && meta.Output.Private {
		return true
	}
	return false
}

// resolveRerunPatchPort picks the port a patch records.
//
// An explicit Port is used verbatim. An omitted port follows the parent's
// recorded port when the parent SUCCEEDED and that port still exists in the
// graph that will run — the common "replace the data, keep the branch" case.
// Otherwise it falls back to the implicit main port. The caller then validates
// the result against the graph (rerunOutputPortValid), so a default that the
// graph does not define is refused with ErrRerunPortIncompatible rather than
// silently stranding the rerun subtree.
func resolveRerunPatchPort(g *graph.Graph, nodeIdx int, explicit string, current *NodeSnapshot) string {
	if explicit != "" {
		return explicit
	}
	if current != nil &&
		(current.Status == types.NodeStatusSuccess || current.Status == types.NodeStatusPinned) &&
		current.Port != "" && rerunOutputPortValid(g, nodeIdx, current.Port) {
		return current.Port
	}
	return types.DefaultInputPort
}

// rerunOutputPortValid reports whether port is a real output port of the node
// in g. PortOuts is the compiled set of port names that carry outgoing data
// edges, i.e. exactly the ports a seeded unit can route through; a port outside
// it would produce zero active arrivals and strand the rerun subtree.
func rerunOutputPortValid(g *graph.Graph, nodeIdx int, port string) bool {
	if port == "" {
		return false
	}
	for _, candidate := range g.NodeAt(nodeIdx).PortOuts {
		if candidate == port {
			return true
		}
	}
	return false
}

// sortedPatchNames returns the patch's node names in deterministic order, both
// for error messages and for the immutable snapshot list.
func sortedPatchNames(patches map[string]PatchedNodeOutput) []string {
	if len(patches) == 0 {
		return nil
	}
	names := make([]string, 0, len(patches))
	for name := range patches {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// rerunResolution reads the parent's result for one unit and turns it into the
// resolution the new execution records.
//
// A validated patch wins over the parent's result, which is the whole point: it
// lets a caller rerun past an ancestor that failed or never ran. Otherwise
// required marks a unit in the closure: it is an input to the rerun, so a status
// that carries no result is an error. For a unit outside the rerun's path the
// same status resolves as skipped instead — the branch it belongs to is not part
// of this rerun, and the new execution must not wait for it.
//
// crossVersion additionally validates a copied ancestor's RECORDED port against
// the graph that will run: a port the new definition no longer defines cannot
// route the copied result, and silently accepting it would hang the rerun.
func (e *Engine) rerunResolution(ctx context.Context, parentID types.ExecutionID, g *graph.Graph, unitIdx int, required bool, patches map[string]rerunPatch, crossVersion bool) (SeedUnit, error) {
	nodeIdx := g.UnitNodeIndex(unitIdx)
	node := g.NodeAt(nodeIdx)
	unit := SeedUnit{
		UnitIdx:  unitIdx,
		NodeName: node.Name,
		NodeIdx:  nodeIdx,
		// Derived from the compiled graph, never from stored data: privacy is
		// graph policy, and a seeded unit must be as private as the node it
		// copies (entryAdmissionExitPrivateOutput fails closed for a name the
		// graph cannot resolve).
		PrivateOutput: entryAdmissionExitPrivateOutput(g, node.Name),
	}
	if patch, ok := patches[node.Name]; ok {
		unit.Status = types.NodeStatusSuccess
		unit.Port = patch.port
		unit.Output = patch.output
		unit.Downstream = downstreamArrivals(g, nodeIdx, patch.port)
		return unit, nil
	}

	current, err := e.state.GetNode(ctx, parentID, node.Name)
	if err != nil {
		return SeedUnit{}, fmt.Errorf("rerun %q: read node %q: %w", parentID, node.Name, err)
	}
	var status types.NodeStatus
	if current != nil {
		status = current.Status
	}
	switch status {
	case types.NodeStatusSuccess, types.NodeStatusPinned:
		if required && crossVersion && current.Port != "" && !rerunOutputPortValid(g, nodeIdx, current.Port) {
			return SeedUnit{}, fmt.Errorf("rerun %q: node %q recorded port %q, which the graph that will run does not define: %w",
				parentID, node.Name, current.Port, ErrRerunPortIncompatible)
		}
		output, err := e.state.GetOutput(ctx, parentID, node.Name)
		if err != nil {
			return SeedUnit{}, fmt.Errorf("rerun %q: read output %q: %w", parentID, node.Name, err)
		}
		unit.Status = types.NodeStatusSuccess
		unit.Port = current.Port
		unit.Output = cloneMap(output)
		unit.Downstream = downstreamArrivals(g, nodeIdx, current.Port)
		return unit, nil
	case types.NodeStatusSkipped:
		unit.Status = types.NodeStatusSkipped
		unit.Downstream = downstreamArrivals(g, nodeIdx, "")
		return unit, nil
	}
	if required {
		return SeedUnit{}, fmt.Errorf("rerun %q: node %q upstream of the rerun point is %q: %w",
			parentID, node.Name, status, ErrRerunUpstreamIncomplete)
	}
	unit.Status = types.NodeStatusSkipped
	unit.Downstream = downstreamArrivals(g, nodeIdx, "")
	return unit, nil
}

// rerunnableStatus is the status gate Rerun applies to its source.
func rerunnableStatus(status types.ExecutionStatus, includeSuccess bool) bool {
	switch status {
	case types.ExecutionStatusFailed, types.ExecutionStatusCanceled, types.ExecutionStatusTimeout:
		return true
	case types.ExecutionStatusSuccess:
		return includeSuccess
	}
	return false
}
