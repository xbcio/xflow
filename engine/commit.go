package engine

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/xbcio/xflow/engine/graph"
	"github.com/xbcio/xflow/types"
)

// CommitTaskResult validates a runner lease token, persists the task result,
// and advances scheduling. Stale tokens are rejected so an older assignment
// cannot overwrite or advance state after a newer lease has been issued.
func (e *Engine) CommitTaskResult(ctx context.Context, lease *TaskLease, result TaskResult) error {
	_, err := e.CommitTaskResultWithOutcome(ctx, lease, result)
	return err
}

// CommitTaskResultWithOutcome validates a runner lease token, persists the
// task result, advances scheduling, and returns a structured outcome for
// control-plane cleanup.
func (e *Engine) CommitTaskResultWithOutcome(ctx context.Context, lease *TaskLease, result TaskResult) (outcome CommitOutcome, err error) {
	defer func() {
		e.notifyCommitOutcome(ctx, outcome)
		// Every internal inactive return — a missing graph, the pre-commit
		// liveness probe, the acyclic/legacy/suspend commits, and the batch
		// delegation to CommitSubgraphResult — funnels through this one
		// classification, so the discard is observed exactly once here rather
		// than at each return site.
		if outcome == CommitOutcomeExecutionInactive {
			e.notifyCommitDiscarded(ctx, CommitDiscardKindNode, outcome, lease)
		}
		if outcome == CommitOutcomeAccepted && lease != nil && lease.SubgraphPayload == nil && lease.Task.Type != TaskTypeGroupExec {
			// Opt-in and best effort: no store call at all unless diagnostics
			// are enabled. A batch's items and a group's members have their own
			// execution records, so the node-level history here would duplicate
			// (and misattribute) them.
			e.captureDiagnosticAttempt(ctx, lease, result)
		}
	}()

	if lease == nil {
		return CommitOutcomeStaleToken, ErrInvalidLeaseToken
	}
	// A batch lease commits through the expansion barrier, not the node path:
	// the node path terminalizes the map node on the first batch and fires
	// downstream while the rest are still in flight.
	if lease.SubgraphPayload != nil {
		return e.CommitSubgraphResult(ctx, lease, result)
	}
	// A group lease must commit through CommitGroupResult, never through this
	// method: a group unit leases through its own state (group:<unitIdx>:
	// status/meta), not through its entry node's (see CommitTaskTimeout's
	// identical guard below for the full explanation). Without this guard, a
	// caller that reaches here with a group lease anyway — e.g. the gRPC
	// transport dropping GroupResult and falling back to reporting the
	// group's TaskResult as if it were an ordinary node result — fell through
	// to the acyclic node commit path, which fenced against a node that never
	// entered "running" and returned a misleading CommitOutcomeStaleToken
	// instead of a clear diagnostic. The zero-value outcome ("") this returns
	// deliberately does NOT release the runner's leased capacity (see
	// CommitOutcome.ReleasesLeasedCapacity): the report was never classified,
	// matching CommitGroupResult's own validation-failure returns
	// (e.g. "unknown group outcome %q") rather than StaleToken's "yes,
	// release" semantics, which would wrongly treat a malformed report as a
	// settled lease.
	if lease.Task.Type == TaskTypeGroupExec {
		return "", ErrGroupLeaseNotSupported
	}
	t := &lease.Task
	g, err := e.loadGraph(ctx, t.ExecutionID)
	if err != nil {
		return CommitOutcomeTransientError, err
	}
	if g == nil {
		return CommitOutcomeExecutionInactive, nil
	}

	// The acyclic node commit is fenced server-side: CommitNode re-reads the
	// execution status inside the same transition that would write, and answers
	// execution_inactive for a terminal one and for one whose status key is gone
	// — the same verdict, from the same key, that a probe here would produce, and
	// one round trip later instead of one round trip earlier. Asking first only
	// buys an earlier "no" on the rare terminal commit, at the cost of a round
	// trip on every ordinary one.
	//
	// Every other path below still probes. The suspend and cyclic commits do not
	// go through CommitNode, so nothing downstream of them re-decides liveness.
	fencedByCommitNode := !g.AllowCycles() && result.Suspend == nil && !taskResultExpands(g, lease, result)
	if !fencedByCommitNode {
		active, err := e.executionActive(ctx, t.ExecutionID)
		if err != nil {
			return CommitOutcomeTransientError, err
		}
		if !active {
			e.EvictExecution(t.ExecutionID)
			return CommitOutcomeExecutionInactive, nil
		}
	}

	if result.Suspend != nil && e.suspendDisabled {
		if err := e.CommitTaskFailure(ctx, lease, e.suspendDisabledErr); err != nil {
			return CommitOutcomeTransientError, err
		}
		return CommitOutcomeAccepted, nil
	}

	if fencedByCommitNode {
		outcome, err := e.commitAcyclicTaskResult(ctx, lease, g, result)
		if outcome == CommitOutcomeExecutionInactive {
			// The eviction loadActiveGraph used to do here. Without it a finished
			// execution's graph would sit in the cache until something else
			// cleared it, and every later commit for it would re-reach this line.
			e.EvictExecution(t.ExecutionID)
		}
		return outcome, err
	}
	if result.Suspend != nil {
		return e.commitSuspendedTaskResult(ctx, lease, g, result)
	}
	return e.commitLegacyTaskResult(ctx, lease, g, result)
}

// CommitTaskTimeout terminates a leased task that ran past its execution
// deadline, applying the node's OnError strategy exactly as a runner-reported
// timeout would.
//
// It deliberately does NOT reuse CommitTaskFailure. That path exists to fail an
// execution outright without consulting OnError, which is right for its one
// caller (a workflow that declares suspend on a deployment that disables it is
// a configuration error and must not be swallowed by on_error: continue). Using
// it here would mean the same timeout produced a different workflow outcome
// depending on whether the runner or the server noticed first.
//
// The cause must be Permanent (types.NewPermanentError) so the retry
// short-circuit in tryRetryWithAttempt declines to re-run it. A timeout is a
// verdict, not a transient failure.
//
// Both graph shapes apply the node's OnError strategy. Acyclic timeout goes
// through commitAcyclicNodeError; a cyclic timeout is expressed as a normal
// TaskResult{Error: cause} and routed through commitLegacyTaskResult, whose
// shared failure pipeline runs retry → ApplyOnError exactly as a
// runner-reported timeout does. The cause is permanent, so the retry step
// declines without re-running the node.
//
// KNOWN LIMIT: group leases are NOT covered. A group unit leases through its
// own state (group:<unitIdx>:status/meta), not through the entry node's; the
// node commit path fences against a node that never entered "running" and
// would return a misleading stale-token error. This guard refuses group leases
// explicitly so the backstop cannot strand a group unit on the node path. A
// group-aware timeout commit would be a separate path; today no group lease
// carries ExecutionDeadline, so the renewLease backstop never reaches this
// method with one. The guard makes that invariant a deliberate refusal rather
// than a load-bearing accident. CommitTaskResultWithOutcome carries the
// identical guard for the same reason: a gRPC runner that drops GroupResult
// and reports a group's TaskResult as an ordinary node result hit this exact
// stale-token misdiagnosis on the result-reporting path, not just the
// timeout backstop.
func (e *Engine) CommitTaskTimeout(ctx context.Context, lease *TaskLease, cause error) error {
	if lease == nil {
		return ErrInvalidLeaseToken
	}
	if lease.Task.Type == TaskTypeGroupExec {
		return ErrGroupLeaseNotSupported
	}
	if cause == nil {
		cause = types.NewPermanentError(types.NodeTimeoutErrorCode, "node execution exceeded its deadline")
	}
	t := &lease.Task
	g, active, err := e.loadActiveGraph(ctx, t.ExecutionID)
	if err != nil {
		return err
	}
	if !active {
		return nil
	}
	// A node timeout that lands once the execution's own deadline is reached is
	// the execution's timeout, not a node failure on_error may route around.
	// The caller gets nil, as for an inactive execution: it was handled.
	if handled, err := e.expireIfExecutionDeadlineReached(ctx, t.ExecutionID, g, time.Now()); err != nil || handled {
		return err
	}
	if g.AllowCycles() {
		// Express the timeout as an ordinary task failure so the cyclic path
		// applies the node's on_error policy. This is deliberately not
		// CommitTaskFailure: that method exists for configuration errors that
		// must not be swallowed, and it bypasses ApplyOnError by design.
		outcome, err := e.commitLegacyTaskResult(ctx, lease, g, TaskResult{Error: cause})
		if err != nil {
			return err
		}
		if outcome == CommitOutcomeStaleToken {
			return ErrInvalidLeaseToken
		}
		return nil
	}
	meta := g.NodeAt(t.NodeIdx)
	outcome, err := e.commitAcyclicNodeError(ctx, lease, g, meta, privateOutputForTask(g, t), cause, nil, nil)
	if err != nil {
		return err
	}
	if outcome == CommitOutcomeStaleToken {
		return ErrInvalidLeaseToken
	}
	return nil
}

// CommitTaskFailure forces a leased task to fail the whole execution without
// applying the node's OnError strategy. Backend adapters use this for runtime
// failures that make the execution mode itself incompatible with the task.
func (e *Engine) CommitTaskFailure(ctx context.Context, lease *TaskLease, failure error) error {
	if lease == nil {
		return ErrInvalidLeaseToken
	}
	if failure == nil {
		failure = errors.New("task failed")
	}
	t := &lease.Task
	g, active, err := e.loadActiveGraph(ctx, t.ExecutionID)
	if err != nil {
		return err
	}
	if !active {
		return nil
	}
	privateOutput := privateOutputForTask(g, t)
	if !g.AllowCycles() {
		return e.commitAcyclicFailure(ctx, lease, g, privateOutput, failure)
	}
	outcome, err := e.commitLegacyNode(ctx, lease, privateOutput, types.NodeStatusFailed, nil, "", failure.Error(), true)
	if err != nil {
		return err
	}
	if outcome == CommitOutcomeStaleToken {
		return ErrInvalidLeaseToken
	}
	return nil
}

// commitLegacyTaskResult handles cyclic and experimental loop/split outputs.
// Ordinary terminal transitions use a backend-owned token fence directly,
// avoiding a long-lived committing state. Suspend and expansion retain the
// explicit claim protocol because they have additional coordination state.
//
// The verdict sequence itself lives in commitTaskResultWithStrategy, shared
// with commitAcyclicTaskResult; this function only names the three steps where
// the legacy path differs.
func (e *Engine) commitLegacyTaskResult(ctx context.Context, lease *TaskLease, g *graph.Graph, result TaskResult) (CommitOutcome, error) {
	return e.commitTaskResultWithStrategy(ctx, lease, g, result, taskResultCommitStrategy{
		commitError:  e.commitLegacyNodeError,
		commitExpand: e.expandLegacyTaskResult,
		commitNode:   e.commitLegacyNode,
	})
}

// expandLegacyTaskResult is the legacy path's commitExpand step, and unlike its
// acyclic counterpart (refuseAcyclicExpansion) it is the real protocol: claim
// the lease, short-circuit a node a prior attempt already terminalized, then
// hand the payload to expandLoopSplit. The parent node is deliberately NOT
// committed terminal here — the expansion barrier does that once the children
// finish.
func (e *Engine) expandLegacyTaskResult(ctx context.Context, lease *TaskLease, g *graph.Graph, data map[string]any) (CommitOutcome, error) {
	node, claimed, err := e.state.ClaimTaskLease(ctx, lease)
	if err != nil {
		return CommitOutcomeTransientError, err
	}
	if !claimed {
		return CommitOutcomeStaleToken, ErrInvalidLeaseToken
	}
	if types.IsTerminalNodeStatus(node.Status) {
		return CommitOutcomeDuplicateTerminal, nil
	}
	if err := e.expandLoopSplit(ctx, lease, g, data); err != nil {
		return CommitOutcomeTransientError, err
	}
	return CommitOutcomeAccepted, nil
}

func (e *Engine) commitLegacyNodeError(ctx context.Context, lease *TaskLease, meta graph.NodeMeta, privateOutput bool, systemErr error, output *types.Output, businessErr *types.Error) (CommitOutcome, error) {
	return e.commitNodeErrorOutcome(ctx, lease, meta, privateOutput, systemErr, output, businessErr, e.commitLegacyNodeWithClassification)
}

func (e *Engine) commitLegacyNode(ctx context.Context, lease *TaskLease, privateOutput bool, status types.NodeStatus, output map[string]any, port, errMsg string, fatal bool) (CommitOutcome, error) {
	return e.commitLegacyNodeWithClassification(ctx, lease, privateOutput, status, output, port, errMsg, fatal, EffectiveClassification{})
}

// commitLegacyNodeWithClassification applies a fenced terminal transition for a
// cyclic (or experimental loop/split) node and its deterministic downstream
// intent in one backend transaction. cls is the EffectiveClassification bound
// to this commit (empty for non-error commits); it is only carried on the
// read-only commit receipt and never changes control flow.
func (e *Engine) commitLegacyNodeWithClassification(ctx context.Context, lease *TaskLease, privateOutput bool, status types.NodeStatus, output map[string]any, port, errMsg string, fatal bool, cls EffectiveClassification) (CommitOutcome, error) {
	task := &lease.Task
	g, active, err := e.loadActiveGraph(ctx, task.ExecutionID)
	if err != nil {
		return CommitOutcomeTransientError, err
	}
	if !active {
		return CommitOutcomeExecutionInactive, nil
	}
	// The graph was reloaded from the authoritative execution state above. Do
	// not let a caller or a runner-provided marker declassify its output.
	privateOutput = privateOutputForTask(g, task)

	// Experimental Loop/Split workflows may be acyclic even though their parent
	// reaches an intermediate waiting state. Once the fenced child generation
	// completes, use the normal atomic commit/outbox path so downstream work is
	// not left to the legacy direct scheduler.
	//
	// cls is forwarded, not dropped. This redirect used to call the
	// empty-classification wrapper, so a graph that is acyclic but reaches the
	// legacy entry point (a loop/split parent, or a pre-upgrade outbox entry)
	// committed its failure with no classification and — once ErrorDetails
	// started riding on cls — with no structured detail either. Same failure,
	// different readback depending on which commit entry point the graph type
	// happened to route through.
	if !g.AllowCycles() {
		return e.commitAcyclicNodeWithClassification(ctx, lease, g, privateOutput, status, output, port, errMsg, fatal, cls)
	}

	committer, ok := e.state.(LegacyNodeCommitter)
	if !ok {
		return CommitOutcomeTransientError, ErrAtomicCommitUnsupported
	}

	// Compute the cyclic downstream intent deterministically BEFORE the commit
	// so the terminal transition and its downstream delivery intents (or the
	// execution finalization) are persisted in ONE fenced transaction. This
	// closes the #7 window where a crash between the terminal commit and a
	// separate queue.Enqueue permanently lost downstream cyclic tasks.
	//
	// A fatal abort of a cyclic node has no downstream: the whole execution
	// fails. Express that failure through the cyclic-completion mechanism
	// (CyclicComplete + finalStatus=failed) so the terminal node write AND the
	// execution finalization land in ONE fenced transition, exactly like the
	// acyclic Fatal path. This code is only reached for genuinely cyclic graphs
	// — acyclic and experimental loop/split graphs are redirected to
	// commitAcyclicNode above, where Fatal is already finalized atomically.
	//
	// Previously a fatal cyclic node committed terminal here and the engine
	// finalized the execution with a SEPARATE UpdateExecutionStatus below. A
	// crash (or error) between the two left the execution stuck Running with a
	// terminal failed node; the lease sweeper only scans non-terminal nodes, so
	// nothing could ever recover it (H1). Folding the finalization into the
	// fenced commit makes it atomic and makes crash recovery idempotent (a
	// replay observes DuplicateTerminal with the execution already failed).
	var plan cyclicPlan
	if fatal {
		plan = cyclicPlan{complete: true, finalStatus: types.ExecutionStatusFailed, finalError: errMsg}
	} else {
		plan = e.planCyclicDownstream(g, &lease.Task, port)
	}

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
		Status:        status,
		Output:        output,
		StoreOutput:   true,
		PrivateOutput: privateOutput,
		Port:          port,
		Error:         errMsg,
		// Same fenced transition as Error, for the same reason as the acyclic
		// committer: nothing recomputes this after the commit.
		ErrorDetails: cls.Details,
		ErrorKind:    cls.Kind,
		ErrorCode:    cls.Code,
		Retryable:    cloneBoolPtr(cls.Retryable),
		// The graph is cyclic by construction here — the !AllowCycles redirect
		// near the top of this function sent every acyclic graph to
		// commitAcyclicNode. Naming the redirect rather than its line number:
		// the number this comment used to carry had been wrong for three
		// refactors. Stating AllowCycles explicitly is what keeps the backend
		// from having to reload the graph and guess.
		AllowCycles: true,
		// Fatal is intentionally NOT set for the cyclic path: the backend cyclic
		// finalization is driven by CyclicComplete (above), and the Fatal flag is
		// the acyclic-path finalization signal. Carrying the fatal intent via
		// CyclicComplete keeps the whole transition inside one fenced commit.
		Fatal:             false,
		CyclicOutbox:      plan.entries,
		CyclicComplete:    plan.complete,
		CyclicFinalStatus: plan.finalStatus,
		CyclicFinalError:  plan.finalError,
	}
	result, err := committer.CommitLeasedNode(ctx, req)
	if err != nil {
		return CommitOutcomeTransientError, err
	}
	// Publish read-only runtime evidence receipts for the accepted terminal
	// case, mirroring the acyclic atomic path (Tasks 3/4). Non-blocking and
	// nil-buffer-safe; never changes commit control flow or return values. The
	// cyclic "advance" is the activation of the downstream cyclic task: the
	// durable outbox entry persisted within this same fenced commit IS the
	// advance, so an advance receipt is published when downstream intents were
	// actually applied (result.OutboxIDs carries the cyclic outbox entry IDs
	// because the cyclic request sets no AdvanceTask).
	if result.Outcome == CommitOutcomeAccepted {
		e.publishCommitReceipt(ctx, req, result, cls)
		if result.Applied && len(result.OutboxIDs) > 0 {
			e.publishAdvanceReceipt(ctx, task, AdvanceNodeResult{Applied: true, OutboxIDs: result.OutboxIDs})
		}
	}
	switch result.Outcome {
	case CommitOutcomeAccepted:
		e.streamNodeEvent(ctx, ExecutionStreamEventNodeCommitted, task.ExecutionID, task.NodeName,
			status, req.Attempt, port, errMsg, cls.Kind, cls.Code, cls.Retryable)
		e.notifyNodeComplete(ctx, task.ExecutionID, task.NodeName, status)
		if result.ExecutionDone {
			// The cyclic branch terminated (fatal abort, natural completion, or
			// MaxAutoDepth) and the backend finalized the execution status in the
			// SAME fenced transition as the terminal node write. Yield the
			// completion notification to an in-flight Cancel, matching
			// completeExecution's cancel-aware behavior.
			if !e.isCancelingOrCanceled(ctx, task.ExecutionID) {
				e.streamExecutionStatus(ctx, task.ExecutionID, result.ExecutionStatus, errMsg)
				e.notifyExecutionComplete(ctx, task.ExecutionID, result.ExecutionStatus)
				e.EvictExecution(task.ExecutionID)
			}
			return CommitOutcomeAccepted, nil
		}
		// Downstream intents are durably persisted; deliver them now. A crash
		// before this flush is recovered by the outbox dispatcher. A failed
		// flush keeps the commit's own classification: the terminal write
		// applied, so the caller must still release the runner's capacity for
		// it. Returning CommitOutcomeTransientError here told the caller the
		// commit had not happened, and the capacity was never released.
		if err := e.FlushOutbox(ctx, task.ExecutionID); err != nil {
			return CommitOutcomeAccepted, err
		}
		return CommitOutcomeAccepted, nil
	case CommitOutcomeDuplicateTerminal:
		// The node was already committed terminal by a prior attempt that may
		// have crashed before delivering its downstream intents. Replay the
		// outbox so those intents are not stranded (fixes the retry-does-not-
		// re-enqueue gap in #7). FlushOutbox is a no-op when nothing is pending.
		// As above, a failed replay does not un-terminate the node, so the
		// duplicate classification — and the capacity release it earns —
		// survives the error.
		if err := e.FlushOutbox(ctx, task.ExecutionID); err != nil {
			return CommitOutcomeDuplicateTerminal, err
		}
		return CommitOutcomeDuplicateTerminal, nil
	case CommitOutcomeStaleToken:
		return CommitOutcomeStaleToken, ErrInvalidLeaseToken
	case CommitOutcomeExecutionInactive:
		return CommitOutcomeExecutionInactive, nil
	default:
		return CommitOutcomeTransientError, fmt.Errorf("commit legacy node %q/%q returned %q", task.ExecutionID, task.NodeName, result.Outcome)
	}
}

// commitSuspendedTaskResult claims the active lease, then delegates the full
// output/signal/status transition to a token-fenced state-store primitive.
func (e *Engine) commitSuspendedTaskResult(ctx context.Context, lease *TaskLease, g *graph.Graph, result TaskResult) (CommitOutcome, error) {
	node, claimed, err := e.state.ClaimTaskLease(ctx, lease)
	if err != nil {
		return CommitOutcomeTransientError, err
	}
	if !claimed {
		return CommitOutcomeStaleToken, ErrInvalidLeaseToken
	}
	if types.IsTerminalNodeStatus(node.Status) {
		return CommitOutcomeDuplicateTerminal, nil
	}

	storeOutput := true
	var output map[string]any
	oldSignalName := ""
	if result.Output != nil && result.Output.Resuspend {
		// A resuspend that carries only private state -- nil Data -- still has
		// something to store: the state itself. Treating Data as the sole
		// signal would drop the update and leave the node resuming against the
		// state it had before it decided anything.
		storeOutput = result.Output.Data != nil || result.Output.State != nil
		output = withNodeState(result.Output.Data, result.Output.State)
		if lease.Task.Payload == nil {
			return CommitOutcomeTransientError, fmt.Errorf("resuspend result for %s without resume payload", lease.Task.NodeName)
		}
		oldSignalName = lease.Task.Payload.Name
	} else if lease.Input == nil && result.Suspend != nil {
		// A control plane may persist the lease without its input to keep the
		// record small. The stored output is what the resumption re-enters
		// with, so rebuild it rather than suspend the node on an empty one.
		input, err := e.buildInput(ctx, &lease.Task, g)
		if err != nil {
			if errors.Is(err, ErrExecutionInactive) {
				return CommitOutcomeExecutionInactive, nil
			}
			return CommitOutcomeTransientError, fmt.Errorf("rebuild input for suspension of %s: %w", lease.Task.NodeName, err)
		}
		output = cloneMap(input.Data)
		for _, key := range result.Suspend.StripFromOutput {
			delete(output, key)
		}
	} else if lease.Input != nil {
		// A first suspension stores the input as the node's output, so the
		// resumption re-enters with the same data. No state is folded in: state
		// is written by a resumption (Output.State), and this is the commit that
		// creates the wait a resumption resumes from.
		output = cloneMap(lease.Input.Data)
		// The node may name keys it publishes itself. Dropping them from the
		// stored copy keeps a same-named upstream value from reading as the
		// node's own while it waits. The clone above is what is trimmed, so
		// lease.Input is left as it arrived.
		if result.Suspend != nil {
			for _, key := range result.Suspend.StripFromOutput {
				delete(output, key)
			}
		}
	}

	suspender, ok := e.state.(DurableLeaseSuspender)
	if !ok {
		return CommitOutcomeTransientError, ErrAtomicCommitUnsupported
	}
	privateOutput := privateOutputForTask(g, &lease.Task)
	committed, err := suspender.SuspendTaskLeaseWithOutbox(ctx, lease, output, storeOutput, privateOutput, result.Suspend, oldSignalName)
	if err != nil {
		return CommitOutcomeTransientError, err
	}
	if !committed {
		return CommitOutcomeStaleToken, ErrInvalidLeaseToken
	}
	// The suspend is durable at this point, so the notification is emitted
	// before delivery, matching the atomic path's ordering (hooks, then flush).
	// A failed flush below therefore still reports an accepted suspend rather
	// than withholding both the notification and the classification.
	e.notifyNodeSuspended(ctx, &lease.Task)
	e.streamNodeEvent(ctx, ExecutionStreamEventNodeSuspended, lease.Task.ExecutionID, lease.Task.NodeName,
		types.NodeStatusSuspended, lease.Attempt, "", "", "", "", nil)
	if err := e.FlushOutbox(ctx, lease.Task.ExecutionID); err != nil {
		return CommitOutcomeAccepted, fmt.Errorf("deliver suspend continuation for %q/%q: %w", lease.Task.ExecutionID, lease.Task.NodeName, err)
	}
	return CommitOutcomeAccepted, nil
}

func outputPortRetryError(output *types.Output) error {
	if output == nil || output.Port != "error" || output.Error != nil {
		return nil
	}
	if output.Data != nil {
		if msg, ok := output.Data["error"].(string); ok && msg != "" {
			return errors.New(msg)
		}
	}
	return errors.New("node returned error port")
}
