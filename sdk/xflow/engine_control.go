package xflow

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/types"
)

// Wait blocks until the execution reaches a terminal state or ctx is canceled.
//
// Backends that implement event watching wake promptly; otherwise Wait polls.
// The returned Result contains the final execution status and latest node
// outputs. In cyclic mode, repeated nodes expose only their latest output.
func (e *Engine) Wait(ctx context.Context, id types.ExecutionID) (types.Result, error) {
	if e.waiter != nil {
		// WaitDone provides prompt terminal-state notification, but its result is
		// a backend runtime view and can contain private node outputs. Always
		// rebuild the public result through the core inspector after it wakes.
		result, err := e.waiter.WaitDone(ctx, id)
		if err != nil {
			return result, err
		}
		detail, err := e.eng.Inspect(ctx, id)
		if err != nil {
			return types.Result{}, err
		}
		return resultFromDetail(detail), nil
	}
	// Fallback: poll StateStore. Check immediately once before entering the
	// ticker loop so an already-terminal execution returns without waiting a
	// full 500ms tick.
	const maxConsecutiveErrors = 5
	var consecutiveErrs int
	var lastErr error
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		snap, err := e.eng.State().GetExecution(ctx, id)
		if err != nil {
			consecutiveErrs++
			lastErr = err
			if consecutiveErrs >= maxConsecutiveErrors {
				return types.Result{}, fmt.Errorf("xflow: Wait: persistent backend error after %d attempts: %w", consecutiveErrs, lastErr)
			}
		} else {
			consecutiveErrs = 0
			if snap != nil && isTerminalStatus(snap.Status) {
				detail, err := e.eng.Inspect(ctx, id)
				if err != nil {
					return types.Result{}, err
				}
				return resultFromDetail(detail), nil
			}
			// A non-existent execution returns snap==nil with no error; we keep
			// polling (until ctx is canceled) because the caller may be waiting
			// for an execution that is about to be created.
		}
		select {
		case <-ctx.Done():
			return types.Result{}, ctx.Err()
		case <-ticker.C:
		}
	}
}

func resultFromDetail(detail engine.ExecutionDetail) types.Result {
	out := make(map[string]any, len(detail.Nodes))
	for _, n := range detail.Nodes {
		if n.Output != nil {
			out[n.Name] = n.Output
		}
	}
	if len(out) == 0 {
		out = nil
	}
	return types.Result{
		ExecutionID:  detail.ExecutionID,
		Status:       detail.Status,
		Output:       out,
		FinalOutput:  detail.Output,
		TerminalNode: detail.TerminalNode,
		Error:        detail.Error,
	}
}

// Signal delivers a named signal to a suspended node within the execution.
//
// Signal names are defined by suspending nodes. A built-in approval node in
// "any" mode listens on the shared name "NodeName/approval"; in "all" and
// "sequential" mode each approver answers on "NodeName/approval/approver", so
// one approver's delivery cannot displace another's. A definition that names
// force approvers additionally listens on "NodeName/approval/force", which one
// of them uses to pass the gate without the outstanding approvers. If a signal
// arrives before the node suspends, the backend stores it and consumes it when
// the node reaches the matching wait point.
func (e *Engine) Signal(ctx context.Context, id types.ExecutionID, name string, data map[string]any) error {
	if e.executionMode == ExecutionModeTransient {
		return ErrTransientSignalsUnsupported
	}
	return e.eng.DeliverSignal(ctx, id, name, data)
}

// SignalWithIdempotency is Signal with an Idempotency-Key. An exact retry
// returns the cached delivery outcome with Duplicate=true; the same key with a
// different signal name or payload fails with
// engine.ErrSignalIdempotencyConflict.
func (e *Engine) SignalWithIdempotency(ctx context.Context, id types.ExecutionID, name string, data map[string]any, key string) (engine.SignalDelivery, error) {
	if e.executionMode == ExecutionModeTransient {
		return engine.SignalDelivery{}, ErrTransientSignalsUnsupported
	}
	return e.eng.DeliverSignalResultWithOptions(ctx, id, name, data, engine.SignalWithIdempotency(key))
}

// RevokeSignal revokes a pre-delivered signal that has not yet been consumed.
//
// It cannot revoke a signal that already resumed a node. Use it for UI flows
// where a user retracts an early signal before the workflow reaches the wait
// point.
func (e *Engine) RevokeSignal(ctx context.Context, id types.ExecutionID, name string) error {
	if e.executionMode == ExecutionModeTransient {
		return ErrTransientSignalsUnsupported
	}
	return e.eng.RevokeSignal(ctx, id, name)
}

// Cancel cancels a running execution and releases suspended nodes.
//
// Cancel is best-effort for work already leased to a runner: the execution is
// marked canceled and suspended waits are released, while stale task commits are
// fenced by the engine/state store.
func (e *Engine) Cancel(ctx context.Context, id types.ExecutionID) error {
	return e.eng.Cancel(ctx, id)
}

// Pause suspends dispatch of a running execution.
//
// The execution's status becomes types.ExecutionStatusPaused and it keeps its
// concurrency slot: it is still holding the run it was admitted for, and giving
// the slot back would leave a resume with nowhere to return. Work already leased
// to a runner runs to completion and commits, so a pause is not an instant stop;
// what it stops is the dispatch of anything new. Suspended nodes stay suspended
// and arriving signals are still recorded, they just do not advance the run.
//
// Resume is the way back. Cancel also accepts a paused execution, which is the
// only escape from a pause that would otherwise hold its slot forever.
func (e *Engine) Pause(ctx context.Context, id types.ExecutionID) error {
	if e.executionMode == ExecutionModeTransient {
		return ErrTransientPauseUnsupported
	}
	return e.eng.Pause(ctx, id)
}

// Resume returns a paused execution to dispatch and queues what the pause held.
//
// The work is delivered as soon as this returns, so the caller can inspect the
// execution immediately afterwards and see it moving.
func (e *Engine) Resume(ctx context.Context, id types.ExecutionID) error {
	if e.executionMode == ExecutionModeTransient {
		return ErrTransientPauseUnsupported
	}
	return e.eng.Resume(ctx, id)
}

// Rerun derives a new execution from a terminal one, starting at fromNode.
//
// The new execution is not a retry of a node inside the old one: it is a new
// execution that copies every result upstream of fromNode and runs fromNode and
// everything downstream of it again. The execution it derives from is left
// exactly as it was, so its leases, its fences and its audit history stay
// intact, and the new execution carries parent_execution_id and rerun_from to
// say what it came from.
//
// Only a failed, canceled or timeout execution can be rerun; a successful one
// needs RerunIncludeSuccess. The new execution contends for its workflow's
// concurrency slot like any submission, so a reached limit comes back as
// engine.ErrConcurrencyLimit (a 429 at the HTTP layer), not as a failed rerun.
// Transient mode declines the operation outright: see
// ErrTransientRerunUnsupported.
func (e *Engine) Rerun(ctx context.Context, id types.ExecutionID, fromNode string, opts ...RerunOption) (engine.RerunResult, error) {
	if e.executionMode == ExecutionModeTransient {
		return engine.RerunResult{}, ErrTransientRerunUnsupported
	}
	if fromNode == "" {
		return engine.RerunResult{}, errors.New("xflow: rerun requires a from node")
	}
	req := engine.RerunRequest{ExecutionID: id, FromNode: fromNode}
	for _, opt := range opts {
		opt(&req)
	}
	return e.eng.Rerun(ctx, req)
}

// RerunWithOptions is Rerun for a caller that already holds a rerun request —
// including PatchNodeOutputs, OverrideParams and a cross-version TargetGraph.
// It is an embedded-engine surface only: a Remote caller reaches the same
// fields through the request's TargetWorkflowVersion, because the server
// compiles cross-version targets from its own registry.
func (e *Engine) RerunWithOptions(ctx context.Context, req engine.RerunRequest) (engine.RerunResult, error) {
	if e.executionMode == ExecutionModeTransient {
		return engine.RerunResult{}, ErrTransientRerunUnsupported
	}
	if req.FromNode == "" {
		return engine.RerunResult{}, errors.New("xflow: rerun requires a from node")
	}
	return e.eng.Rerun(ctx, req)
}

// RerunOption adjusts one rerun request.
type RerunOption func(*engine.RerunRequest)

// RerunIncludeSuccess accepts a successful execution as a rerun source. Failed,
// canceled and timeout executions are always accepted; a success is refused
// without this option, because re-running work that finished cleanly is a
// deliberate act rather than a recovery.
func RerunIncludeSuccess() RerunOption {
	return func(req *engine.RerunRequest) {
		req.IncludeSuccess = true
	}
}

// RerunIdempotencyKey makes this rerun safe to retry: a second Rerun with the
// same execution, from-node, include_success and key returns the rerun the first
// one created instead of deriving another.
//
// The key is scoped to the execution being rerun, so the same key on two
// different parents is two different reruns. The retry is answered through
// engine.RerunResult.Duplicate.
func RerunIdempotencyKey(key string) RerunOption {
	return func(req *engine.RerunRequest) {
		req.IdempotencyKey = key
	}
}

// RerunPatchNodeOutputs supplies results for strict ancestors of the rerun
// point (the controlled Patch-and-Resume half). The server requires the
// separate execution.rerun.patch scope, and the engine refuses approval, wait,
// trigger and private-output nodes regardless of any grant.
func RerunPatchNodeOutputs(patches map[string]engine.PatchedNodeOutput) RerunOption {
	return func(req *engine.RerunRequest) {
		req.PatchNodeOutputs = patches
	}
}

// RerunOverrideParams merges these keys onto a clone of the parent's submission
// params for the new execution. The parent is never modified. Like patches, it
// requires execution.rerun.patch on the server.
func RerunOverrideParams(params map[string]any) RerunOption {
	return func(req *engine.RerunRequest) {
		req.OverrideParams = params
	}
}

// RerunWorkflowVersion runs a specific published version of the parent's
// workflow instead of the graph the parent ran (cross-version patch-and-resume).
// The Remote sends the version label; the embedded Engine needs a compiled
// TargetGraph, which its caller supplies directly. Requires
// execution.rerun.patch on the server.
func RerunWorkflowVersion(version string) RerunOption {
	return func(req *engine.RerunRequest) {
		req.TargetWorkflowVersion = version
	}
}

// RerunAllowCyclicCheckpoint opts a cyclic graph into a checkpoint rerun. The
// engine refuses a cyclic rerun by default; with this option every predecessor
// outside the rerun subtree must have a terminal result or a patch, and the
// from-node is started explicitly when no seeded arrival can reach it. The
// server requires execution.rerun.patch.
func RerunAllowCyclicCheckpoint() RerunOption {
	return func(req *engine.RerunRequest) {
		req.AllowCyclicCheckpoint = true
	}
}

// Inspect returns execution and node status details for audit and UI flows.
//
// When nodeNames are omitted, Inspect loads the stored graph and returns every
// node's current status and latest output. In cyclic mode this is still a
// latest-state view, not a per-activation history.
func (e *Engine) Inspect(ctx context.Context, id types.ExecutionID, nodeNames ...string) (engine.ExecutionDetail, error) {
	if e.executionMode == ExecutionModeTransient {
		return engine.ExecutionDetail{}, ErrTransientInspectionUnavailable
	}
	return e.eng.Inspect(ctx, id, nodeNames...)
}

func isTerminalStatus(s types.ExecutionStatus) bool { return types.IsTerminalExecutionStatus(s) }
