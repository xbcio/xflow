package engine

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/xbcio/xflow/engine/graph"
	"github.com/xbcio/xflow/types"
)

// commitAcyclicTaskResult applies an ordinary (non-suspend) DAG result through
// the backend-owned atomic commit primitive. It deliberately leaves cyclic and
// suspend flows on their dedicated protocols: neither has static terminal
// counting semantics yet.
//
// The verdict sequence itself lives in commitTaskResultWithStrategy, shared
// with commitLegacyTaskResult; this function only names the three steps where
// the atomic path differs.
func (e *Engine) commitAcyclicTaskResult(ctx context.Context, lease *TaskLease, g *graph.Graph, result TaskResult) (CommitOutcome, error) {
	return e.commitTaskResultWithStrategy(ctx, lease, g, result, taskResultCommitStrategy{
		commitError: func(ctx context.Context, lease *TaskLease, meta graph.NodeMeta, privateOutput bool, systemErr error, output *types.Output, businessErr *types.Error) (CommitOutcome, error) {
			return e.commitAcyclicNodeError(ctx, lease, g, meta, privateOutput, systemErr, output, businessErr)
		},
		commitExpand: e.refuseAcyclicExpansion,
		commitNode: func(ctx context.Context, lease *TaskLease, privateOutput bool, status types.NodeStatus, output map[string]any, port, errMsg string, fatal bool) (CommitOutcome, error) {
			return e.commitAcyclicNode(ctx, lease, g, privateOutput, status, output, port, errMsg, fatal)
		},
	})
}

// refuseAcyclicExpansion is the acyclic path's commitExpand step: it has none.
// Expansion has a separate sub-execution protocol and must not be counted as an
// ordinary static DAG terminal node. CommitTaskResultWithOutcome routes an
// expanding success away from this path before it gets here (engine/commit.go,
// fencedByCommitNode), so this is a backstop, not a second independent decision
// about what expands.
//
// The backstop is reachable, not dead code: taskResultExpands answers "no" for
// a result whose Output is nil (engine/expand.go), while
// commitTaskResultWithStrategy's expandsIntoSubExecutions reads the node's body
// off the graph and answers "yes" — so a body-bearing node whose handler
// returned (nil, nil) routes here and lands on this refusal.
// engine/atomic_commit_backstop_test.go pins that trace.
func (e *Engine) refuseAcyclicExpansion(_ context.Context, lease *TaskLease, _ *graph.Graph, _ map[string]any) (CommitOutcome, error) {
	return CommitOutcomeTransientError, fmt.Errorf("atomic commit is not available for the expansion output of %q", lease.Task.NodeName)
}

// taskResultCommitStrategy carries the three — and only three — steps where the
// acyclic and the cyclic/legacy commit paths diverge. Everything else about
// applying a task result (the error branch, the error-port retry branch, the
// data extraction, the default port) is identical on both paths and therefore
// lives once, in commitTaskResultWithStrategy, rather than in two copies that
// drifted apart step by step and had to be re-aligned by hand.
//
//   - commitError: commitAcyclicNodeError on the acyclic path,
//     commitLegacyNodeError on the cyclic/legacy path. Both funnel into
//     commitNodeErrorOutcome and differ only in the terminal committer they
//     hand the classified failure to. It is a parameter and NOT collapsed to
//     the legacy one because commitLegacyNodeWithClassification opens with
//     loadActiveGraph — collapsing would put an execution-status probe back in
//     front of every acyclic commit, which the atomic path deliberately dropped
//     (guarded by TestAcyclicCommitDoesNotProbeExecutionStatus).
//
//   - commitExpand: the two sides mean genuinely different things here, and the
//     shared field name deliberately does not hide that. On the legacy path it
//     is the real expansion protocol — refuseAcyclicExpansion's counterpart
//     expandLegacyTaskResult claims the lease, short-circuits an already
//     terminal node, and runs expandLoopSplit. On the acyclic path it is
//     refuseAcyclicExpansion: a REFUSAL that returns
//     CommitOutcomeTransientError, because the atomic commit primitive has no
//     expansion semantics. Read refuseAcyclicExpansion before assuming this
//     field means "expand".
//
//   - commitNode: commitAcyclicNode vs. commitLegacyNode, the terminal success
//     transition. Same reasoning as commitError — the atomic commit primitive
//     and the legacy fenced scheduler are different backends, so this varies
//     rather than being a third copy of the function around it.
type taskResultCommitStrategy struct {
	commitError  func(ctx context.Context, lease *TaskLease, meta graph.NodeMeta, privateOutput bool, systemErr error, output *types.Output, businessErr *types.Error) (CommitOutcome, error)
	commitExpand func(ctx context.Context, lease *TaskLease, g *graph.Graph, data map[string]any) (CommitOutcome, error)
	commitNode   func(ctx context.Context, lease *TaskLease, privateOutput bool, status types.NodeStatus, output map[string]any, port, errMsg string, fatal bool) (CommitOutcome, error)
}

// commitTaskResultWithStrategy is the task-result verdict sequence shared by
// commitAcyclicTaskResult and commitLegacyTaskResult: error branch → error-port
// retry branch → data extraction → expansion branch → terminal success commit.
// The order is load-bearing (the expansion branch may only see a non-error,
// non-retrying result), and it is stated here once so the two entry points
// cannot disagree about it.
func (e *Engine) commitTaskResultWithStrategy(ctx context.Context, lease *TaskLease, g *graph.Graph, result TaskResult, strategy taskResultCommitStrategy) (CommitOutcome, error) {
	task := &lease.Task
	meta := g.NodeAt(task.NodeIdx)
	privateOutput := privateOutputForTask(g, task)

	if result.Error != nil || (result.Output != nil && result.Output.Error != nil) {
		var businessErr *types.Error
		if result.Output != nil {
			businessErr = result.Output.Error
		}
		// A runner-reported node timeout that lands once the execution's own
		// deadline is reached is the execution's timeout, not a failure on_error
		// may route around. Only the timeout code is judged: any other error
		// keeps its on_error semantics. Handled is answered as inactive, the
		// outcome of every commit that finds the execution already over.
		//
		// The lease says which budget the node was cut off at. It is the server's
		// own record of the lease it issued (the control plane commits against the
		// directory's copy, not the runner's echo), so a runner cannot claim the
		// execution deadline for itself.
		if isNodeTimeoutError(result.Error) {
			if handled, err := e.expireIfLeaseTimeoutReached(ctx, task.ExecutionID, g, time.Now(), lease.ExecutionDeadline); err != nil {
				return CommitOutcomeTransientError, err
			} else if handled {
				return CommitOutcomeExecutionInactive, nil
			}
		}
		return strategy.commitError(ctx, lease, meta, privateOutput, result.Error, result.Output, businessErr)
	}

	if retryErr := outputPortRetryError(result.Output); retryErr != nil {
		retried, err := e.tryRetryWithAttempt(ctx, task, meta, retryErr, lease.Attempt, lease.LeaseToken)
		if err != nil {
			return CommitOutcomeTransientError, fmt.Errorf("retry node %q/%q: %w", task.ExecutionID, task.NodeName, err)
		}
		if retried {
			// This receipt is exactly the drift the merge exists to prevent: it
			// was once published on the acyclic error-port retry branch and
			// missing from the cyclic one, so the runtime evidence buffer
			// silently dropped retry events for cyclic graphs until the two
			// copies were re-aligned by hand. With one copy there is no longer
			// a second place for it to go missing from.
			e.publishRetryReceipt(ctx, task, lease.Attempt)
			return CommitOutcomeAccepted, nil
		}
		// Retry budget exhausted: the explicit error-port output is a terminal
		// failure. Apply the node's OnError strategy rather than committing it
		// as a success on the error port.
		return strategy.commitError(ctx, lease, meta, privateOutput, retryErr, result.Output, nil)
	}

	data := make(map[string]any)
	if result.Output != nil && result.Output.Data != nil {
		data = result.Output.Data
	}
	// A node's private state is persisted inside its own output, so it is folded
	// in here -- the single point where a handler result becomes the map this
	// commit stores. Every read that feeds another node goes through
	// StripNodeState, so downstream never sees the slot.
	if result.Output != nil {
		data = withNodeState(data, result.Output.State)
	}
	// Deliberately expandsIntoSubExecutions and not taskResultExpands: by this
	// line the error and error-port branches have already returned, so the two
	// predicates differ only in how they treat result.Output == nil. Swapping
	// them would change both paths at once — it would make
	// refuseAcyclicExpansion unreachable and turn the legacy path's
	// claim-lease-then-expand on an empty payload into an ordinary success
	// commit.
	if expandsIntoSubExecutions(g, task.NodeIdx) {
		return strategy.commitExpand(ctx, lease, g, data)
	}

	port := "main"
	if result.Output != nil && result.Output.Port != "" {
		port = result.Output.Port
	}
	return strategy.commitNode(ctx, lease, privateOutput, types.NodeStatusSuccess, data, port, "", false)
}

func (e *Engine) commitAcyclicNodeError(ctx context.Context, lease *TaskLease, g *graph.Graph, meta graph.NodeMeta, privateOutput bool, systemErr error, output *types.Output, businessErr *types.Error) (CommitOutcome, error) {
	return e.commitNodeErrorOutcome(ctx, lease, meta, privateOutput, systemErr, output, businessErr, func(ctx context.Context, lease *TaskLease, privateOutput bool, status types.NodeStatus, output map[string]any, port, errMsg string, fatal bool, cls EffectiveClassification) (CommitOutcome, error) {
		return e.commitAcyclicNodeWithClassification(ctx, lease, g, privateOutput, status, output, port, errMsg, fatal, cls)
	})
}

// nodeErrorCommitFunc is the shape of the terminal-transition step that
// commitNodeErrorOutcome hands its classified result to: commitAcyclicNodeWithClassification
// on the acyclic path, commitLegacyNodeWithClassification on the cyclic/legacy
// path. The two committers differ (atomic commit vs. the legacy fenced
// scheduler), which is exactly why this is a parameter rather than a third
// copy of the function it varies.
type nodeErrorCommitFunc func(ctx context.Context, lease *TaskLease, privateOutput bool, status types.NodeStatus, output map[string]any, port, errMsg string, fatal bool, cls EffectiveClassification) (CommitOutcome, error)

// commitNodeErrorOutcome is the failure-handling pipeline shared by
// commitAcyclicNodeError and commitLegacyNodeError: retry → publishRetryReceipt
// → ApplyOnError → buildEffectiveClassification → hand off to the caller's
// terminal committer. engine/expansion_criterion_test.go documents that the
// acyclic and legacy paths must be convergent here — a failure routed through
// commitLegacyTaskResult and one routed through commitAcyclicTaskResult must
// run the identical retry/OnError/classification sequence.
//
// Both of those entry points now reach this pipeline through the single shared
// sequence in commitTaskResultWithStrategy, which decides WHEN a result is a
// failure; this function decides WHAT happens to one. Neither decision has a
// second copy, which is what keeps the convergence true rather than merely
// currently observed.
func (e *Engine) commitNodeErrorOutcome(ctx context.Context, lease *TaskLease, meta graph.NodeMeta, privateOutput bool, systemErr error, output *types.Output, businessErr *types.Error, commit nodeErrorCommitFunc) (CommitOutcome, error) {
	if retried, err := e.tryRetryWithAttempt(ctx, &lease.Task, meta, systemErr, lease.Attempt, lease.LeaseToken); err != nil {
		return CommitOutcomeTransientError, fmt.Errorf("retry node %q/%q: %w", lease.Task.ExecutionID, lease.Task.NodeName, err)
	} else if retried {
		e.publishRetryReceipt(ctx, &lease.Task, lease.Attempt)
		return CommitOutcomeAccepted, nil
	}

	outcome := ApplyOnError(meta.OnError, systemErr, businessErr, output)
	errorPort := outcome.RoutePort == "error" && businessErr == nil
	cls := buildEffectiveClassification(systemErr, businessErr, errorPort)
	return commit(ctx, lease, privateOutput, outcome.NodeStatus, outcome.Output, outcome.RoutePort, outcome.ErrorMessage, outcome.ExecFatal, cls)
}

// commitAcyclicNode is reached only from commitTaskResultWithStrategy's
// non-error result branch. That branch is the sole authority that a handler
// completed normally, which is stricter than NodeStatusSuccess: on_error output
// policies intentionally encode failed handlers as successful node statuses.
func (e *Engine) commitAcyclicNode(ctx context.Context, lease *TaskLease, g *graph.Graph, privateOutput bool, status types.NodeStatus, output map[string]any, port, errMsg string, fatal bool) (CommitOutcome, error) {
	return e.commitAcyclicNodeWithReclaimEligibility(ctx, lease, g, privateOutput, status, output, port, errMsg, fatal, EffectiveClassification{}, true)
}

// commitAcyclicNodeWithClassification is the classified-error and legacy
// redirect path. It deliberately never authorizes transient-output reclaim:
// its NodeStatusSuccess may represent an error routed by on_error.
func (e *Engine) commitAcyclicNodeWithClassification(ctx context.Context, lease *TaskLease, g *graph.Graph, privateOutput bool, status types.NodeStatus, output map[string]any, port, errMsg string, fatal bool, cls EffectiveClassification) (CommitOutcome, error) {
	return e.commitAcyclicNodeWithReclaimEligibility(ctx, lease, g, privateOutput, status, output, port, errMsg, fatal, cls, false)
}

// commitAcyclicNodeWithReclaimEligibility constructs the fenced request after
// the caller has classified the result path. normalHandlerSuccess must be true
// only for a direct, non-error handler result; terminal status alone is not
// sufficient because error_output and main_output intentionally use success.
func (e *Engine) commitAcyclicNodeWithReclaimEligibility(ctx context.Context, lease *TaskLease, g *graph.Graph, privateOutput bool, status types.NodeStatus, output map[string]any, port, errMsg string, fatal bool, cls EffectiveClassification, normalHandlerSuccess bool) (CommitOutcome, error) {
	task := &lease.Task
	// Acyclic downstream scheduling has two carriers, and the backend decides
	// which one this commit uses. A folding-capable backend takes the arrivals
	// and applies them inside the same fenced transition as the terminal write,
	// so no advance intent exists and no second round trip is spent consuming
	// one. A backend without the capability keeps the advance task, consumed by
	// HandleSystemTask's advance branch -- the pre-S4b behaviour.
	//
	// They are alternatives, not companions: CommitNodeRequest.Validate rejects
	// a request carrying both, because folding an arrival and then also running
	// the advance task would consume the same destination in-degree twice and
	// could schedule a unit from a branch the other path already resolved.
	foldArrivals := !fatal && !g.AllowCycles() && e.supportsArrivalFolding()
	var advanceTask *Task
	var arrivals []DownstreamArrival
	if !fatal {
		if foldArrivals {
			arrivals = downstreamArrivals(g, task.NodeIdx, port)
		} else {
			advanceTask = &Task{
				ExecutionID:  task.ExecutionID,
				NodeName:     task.NodeName,
				NodeIdx:      task.NodeIdx,
				UnitIdx:      task.UnitIdx,
				Type:         TaskTypeNodeAdvance,
				ActivationID: task.ActivationID,
				AutoDepth:    task.AutoDepth,
				// Carried so the advance branch does not read the node back to
				// learn the port we are about to write in the same commit.
				Port: &port,
			}
		}
	}
	// A source output may be released only after the supported sink's handler
	// completed normally. A failed, retried, continued, timed-out, or error-routed
	// terminal path can still need the handoff output for diagnostics or recovery,
	// so it retains normal transient-TTL ownership. In particular, on_error
	// error_output/main_output map failures to NodeStatusSuccess, hence both
	// provenance and status are required here.
	var reclaimOutputNames []string
	if normalHandlerSuccess && status == types.NodeStatusSuccess {
		reclaimOutputNames = transientOutputReclaimsForCommit(g, task.NodeIdx)
	}
	req := CommitNodeRequest{
		ExecutionID:        task.ExecutionID,
		NodeName:           task.NodeName,
		NodeIdx:            task.NodeIdx,
		UnitIdx:            task.UnitIdx,
		ActivationID:       task.ActivationID,
		AutoDepth:          task.AutoDepth,
		LeaseID:            lease.LeaseID,
		LeaseToken:         lease.LeaseToken,
		Attempt:            lease.Attempt,
		Status:             status,
		Output:             output,
		StoreOutput:        true,
		ReclaimOutputNames: reclaimOutputNames,
		PrivateOutput:      privateOutput,
		Port:               port,
		Error:              errMsg,
		// Rides the same fenced transition as Error. Emitting it separately
		// would leave a window in which the node is terminal with a message but
		// no detail — permanently, since nothing recomputes it.
		ErrorDetails: cls.Details,
		// The classification rides that same transition for the same reason.
		// An empty kind/code and a nil Retryable on a non-error commit are the
		// "not classified" state, which is what clears a previous attempt's
		// classification rather than leaving it to be misread as this one's.
		ErrorKind:   cls.Kind,
		ErrorCode:   cls.Code,
		Retryable:   cloneBoolPtr(cls.Retryable),
		Fatal:       fatal,
		AdvanceTask: advanceTask,
		Arrivals:    arrivals,
	}
	// A fired wait_any merge with on_others: cancel retires the branches that
	// have not reached it. The intent rides this same fenced transition as the
	// merge's terminal write, so a crash cannot land the merge without the
	// cancellation: the backend writes both or neither.
	//
	// The intent needs the folded-arrivals carrier on this commit as well:
	// Validate rejects MergeCancel beside AdvanceTask, and the advance task
	// here would be scheduling the MERGE's own successors, which must not be
	// dropped in favour of the cancellation. Both production backends declare
	// both capabilities, so the combination is the normal path; anything less
	// degrades to detach with one warning, which is the pre-feature behaviour.
	// MergeCancelsOthers is already false for cyclic graphs and wait_all, so
	// this gate needs no extra graph checks.
	if status == types.NodeStatusSuccess && !fatal && g.MergeCancelsOthers(task.NodeIdx) {
		if foldArrivals && e.supportsMergeCancel() {
			req.MergeCancel = &Task{
				ExecutionID:  task.ExecutionID,
				NodeName:     task.NodeName,
				NodeIdx:      task.NodeIdx,
				UnitIdx:      task.UnitIdx,
				Type:         TaskTypeMergeCancel,
				ActivationID: task.ActivationID,
			}
		} else if e.mergeCancelWarned.CompareAndSwap(false, true) {
			e.logWarn(ctx, "merge on_others: cancel degrades to detach; the state store does not commit merge-cancel intents on the folded-arrivals carrier",
				"execution_id", string(task.ExecutionID),
				"node_name", task.NodeName)
		}
	}
	// Observed before the fenced transition, not after it. CommitNode makes the
	// execution's terminal failed status visible to waiters — both backends
	// close their done channel inside that transition — so a consumer that
	// pairs WaitDone with this observer could otherwise read the failure in
	// between and see a failed execution with no observed fatal failure (the
	// group runtime reports FailedMember="" exactly that way). Emitting first
	// reorders only this side channel: an observation whose commit is not
	// applied belongs to an attempt that is retried or superseded, and a reader
	// that takes the last fatal failure only consults it when the execution
	// actually ended failed.
	if fatal && status == types.NodeStatusFailed && e.nodeFailureObserver != nil {
		e.nodeFailureObserver.ObserveNodeFailure(task.ExecutionID, ObservedNodeFailure{
			NodeName: task.NodeName,
			Err:      errors.New(errMsg),
			Attempt:  lease.Attempt,
			Fatal:    true,
			// Taken from cls, not from the error handed to the observer: that
			// error is rebuilt from the committed MESSAGE, so both the
			// ErrPermanent sentinel and the *ClassifiedError type are already
			// gone by this line. cls was derived one frame up from the original
			// error (buildEffectiveClassification), which is the last place the
			// classification still exists.
			Permanent: cls.Permanent != nil && *cls.Permanent,
		})
	}
	result, err := e.commitNode(ctx, req)
	if err != nil {
		return CommitOutcomeTransientError, fmt.Errorf("atomic commit node %q/%q: %w", task.ExecutionID, task.NodeName, err)
	}
	// Debug, not Info: this is one line per node commit, and the outcome is
	// already carried by the commit metrics. It exists so an operator debugging
	// a single execution can correlate the store verdict with the ctx's
	// namespace/trace fields without turning on store-level logging.
	e.logDebug(ctx, "node commit applied",
		"execution_id", string(task.ExecutionID),
		"node_name", task.NodeName,
		"status", string(req.Status),
		"outcome", string(result.Outcome))
	e.publishCommitReceipt(ctx, req, result, cls)
	// When the downstream work rode the commit, this transition IS the advance
	// the separate AdvanceNode call used to perform, so the advance receipt and
	// the skip report are published from its result. A fallback commit publishes
	// neither here, because its advance task publishes them when
	// HandleSystemTask consumes it.
	//
	// The advance receipt is gated on the transition APPLYING, not on the
	// OutboxIDs hint. OutboxIDs is a candidate hint, not a write log, and it is
	// legitimately empty for a commit with no outbox work — a leaf node with no
	// out-edges is the common case (see CommitNodeResult.OutboxIDs). The legacy
	// advance-task path publishes its receipt from AdvanceNode for exactly that
	// leaf, so a len(OutboxIDs) > 0 gate withheld the receipt precisely where
	// the folded and legacy paths were supposed to agree, and the folded path
	// read as "no advance happened".
	//
	// !ExecutionDone is the other half of that parity, not extra caution. A
	// commit that finalizes the execution cannot schedule anything, and the
	// backends suppress its advance intent for that reason, so the legacy path
	// has no AdvanceNode call to mirror — a receipt here would report an advance
	// that could not and did not happen. The engine already relies on the same
	// boundary in afterAtomicCommit's flush gate, which uses the outcome rather
	// than the hint.
	//
	// Only the commit's own result is reported. Every skipped unit is reported
	// exactly once, by the transition that resolved it: the skip intent this
	// commit may write is consumed later through handleSystemTask, and that
	// commit reports the NEXT layer from its own result.
	if foldArrivals && result.Outcome == CommitOutcomeAccepted {
		if result.Applied && !result.ExecutionDone {
			e.publishAdvanceReceipt(ctx, task, AdvanceNodeResult{Applied: true, OutboxIDs: result.OutboxIDs})
		}
		e.notifySkip(ctx, flowAdvance, result.Skipped)
	}
	return e.finishAtomicCommit(ctx, req, result)
}

// publishCommitReceipt publishes a read-only commit evidence event after the
// authoritative CommitNode mutation returned. Non-blocking; never changes the
// commit outcome. cls is the EffectiveClassification bound to this commit
// request (empty for non-error commits).
func (e *Engine) publishCommitReceipt(ctx context.Context, req CommitNodeRequest, result CommitNodeResult, cls EffectiveClassification) {
	if e.evidenceBuffer == nil {
		return
	}
	if cls.Source == "" {
		cls.Source = ErrorSourceUnclassified
	}
	publishRuntimeEvidence(e.evidenceBuffer, RuntimeEvidenceEvent{
		Version:       1,
		EventID:       newRuntimeEventID(),
		Type:          RuntimeEvidenceCommit,
		ExecutionID:   req.ExecutionID,
		NodeName:      req.NodeName,
		NodeIdx:       req.NodeIdx,
		ActivationID:  req.ActivationID,
		Attempt:       req.Attempt,
		CommitOutcome: result.Outcome,
		Applied:       result.Applied,
		OutboxIDs:     result.OutboxIDs,
		ErrorSource:   cls.Source,
		Classified:    cls.Classified,
		ErrorKind:     cls.Kind,
		Retryable:     cls.Retryable,
		Permanent:     cls.Permanent,
		ErrorCode:     cls.Code,
		NodeStatus:    req.Status,
		RoutePort:     req.Port,
	})
}

func (e *Engine) commitAcyclicFailure(ctx context.Context, lease *TaskLease, g *graph.Graph, privateOutput bool, failure error) error {
	if failure == nil {
		failure = fmt.Errorf("task failed")
	}
	task := &lease.Task
	req := CommitNodeRequest{
		ExecutionID:   task.ExecutionID,
		NodeName:      task.NodeName,
		NodeIdx:       task.NodeIdx,
		UnitIdx:       task.UnitIdx,
		ActivationID:  task.ActivationID,
		AutoDepth:     task.AutoDepth,
		LeaseID:       lease.LeaseID,
		LeaseToken:    lease.LeaseToken,
		Attempt:       lease.Attempt,
		Status:        types.NodeStatusFailed,
		StoreOutput:   true,
		PrivateOutput: privateOutput,
		Error:         failure.Error(),
		Fatal:         true,
	}
	result, err := e.commitNode(ctx, req)
	if err != nil {
		return fmt.Errorf("atomic fail node %q/%q: %w", task.ExecutionID, task.NodeName, err)
	}
	e.publishCommitReceipt(ctx, req, result, EffectiveClassification{})
	outcome, err := e.finishAtomicCommit(ctx, req, result)
	if err != nil {
		return err
	}
	if outcome == CommitOutcomeStaleToken {
		return ErrInvalidLeaseToken
	}
	return nil
}

func (e *Engine) finishAtomicCommit(ctx context.Context, req CommitNodeRequest, result CommitNodeResult) (CommitOutcome, error) {
	switch result.Outcome {
	case CommitOutcomeAccepted, CommitOutcomeDuplicateTerminal:
		if result.Outcome == CommitOutcomeAccepted {
			// The terminal write applied. Observe it before delivery: a failed
			// outbox flush below does not un-commit the node, so the event must
			// not be withheld with it.
			e.streamNodeEvent(ctx, ExecutionStreamEventNodeCommitted, req.ExecutionID, req.NodeName,
				req.Status, req.Attempt, req.Port, req.Error, req.ErrorKind, req.ErrorCode, req.Retryable)
		}
		if result.ExecutionDone {
			e.streamExecutionStatus(ctx, req.ExecutionID, result.ExecutionStatus, req.Error)
		}
		// A delivery failure here is reported alongside the outcome the commit
		// itself earned, not as CommitOutcomeTransientError. The state
		// transition already applied — that is what makes the outcome one of
		// these two — and TransientError means "storage or scheduling failed
		// before classification completed" (types.go). Downgrading conflated
		// "the commit did not happen" with "the commit happened and its
		// delivery did not", and the caller that releases the runner's leased
		// capacity (service/control) keys off exactly that distinction: a
		// transient_error never releases, so an applied commit whose outbox
		// flush failed held its capacity until the runner's own retry
		// succeeded, or forever once its lease index expired.
		if err := e.afterAtomicCommit(ctx, req, result); err != nil {
			return result.Outcome, fmt.Errorf("deliver atomic commit outbox for %q/%q: %w", req.ExecutionID, req.NodeName, err)
		}
		return result.Outcome, nil
	case CommitOutcomeStaleToken:
		return result.Outcome, ErrInvalidLeaseToken
	case CommitOutcomeExecutionInactive:
		return result.Outcome, nil
	default:
		return CommitOutcomeTransientError, fmt.Errorf("atomic commit node %q/%q returned %q", req.ExecutionID, req.NodeName, result.Outcome)
	}
}

// tryRetryWithAttempt is the retry path used once a lease was already
// validated by the caller. It never rereads lease state and therefore cannot
// turn a backend read failure into a spurious attempt count.
func (e *Engine) tryRetryWithAttempt(ctx context.Context, task *Task, meta graph.NodeMeta, cause error, attempt int, token LeaseToken) (bool, error) {
	if cause == nil {
		return false, nil
	}
	settings := retryFor(meta)
	if settings == nil || types.IsPermanent(cause) || attempt >= settings.MaxAttempts {
		return false, nil
	}
	return e.scheduleRetry(ctx, task, attempt, settings, token)
}
