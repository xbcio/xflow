package engine

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/xbcio/xflow/engine/graph"
	"github.com/xbcio/xflow/types"
)

var _ AtomicStateStore = (*fakeState)(nil)
var _ ArrivalFoldingCommitter = (*fakeState)(nil)
var _ LegacyNodeCommitter = (*fakeState)(nil)
var _ DurableLeaseSuspender = (*fakeState)(nil)

// FoldsArrivalsIntoCommit declares the arrival-folding capability that
// fakeState.CommitNode implements below. The engine only sends Arrivals to a
// store carrying this explicit marker, so removing it would silently move every
// fold-path engine test onto the AdvanceTask fallback.
func (f *fakeState) FoldsArrivalsIntoCommit() bool { return true }

func (f *fakeState) CommitLeasedNode(ctx context.Context, req CommitNodeRequest) (CommitNodeResult, error) {
	return f.CommitNode(ctx, req)
}

var _ LeaseSuspender = (*fakeState)(nil)

func (f *fakeState) SuspendTaskLease(_ context.Context, lease *TaskLease, output map[string]any, storeOutput bool, privateOutput bool, spec *types.SuspendSpec, oldSignalName string) (*types.SignalPayload, bool, error) {
	if lease == nil || spec == nil {
		return nil, false, ErrInvalidLeaseToken
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	key := string(lease.Task.ExecutionID) + "/" + lease.Task.NodeName
	node := f.nodes[key]
	if node == nil || node.Status != types.NodeStatusCommitting || node.LeaseID != lease.LeaseID || node.LeaseToken != lease.LeaseToken || node.Attempt != lease.Attempt || node.ActivationID != lease.Task.ActivationID {
		return nil, false, nil
	}
	if storeOutput {
		f.outputs[key] = cloneMap(output)
	}
	privateOutput = privateOutput || node.PrivateOutput
	delete(f.resumed, key)
	if oldSignalName != "" {
		delete(f.suspended, key)
	}

	var payload *types.SignalPayload
	if spec.Mode == types.ModeMultiSignal {
		for _, signalName := range spec.Signals {
			signalKey := string(lease.Task.ExecutionID) + "/" + signalName
			data, found := f.signals[signalKey]
			if !found {
				continue
			}
			delete(f.signals, signalKey)
			if ready := f.addMultiSignalLocked(lease.Task.ExecutionID, lease.Task.NodeName, signalName, data, spec); ready != nil {
				payload = ready
				delete(f.signalSets, key)
				break
			}
		}
	} else {
		for _, signalName := range spec.Signals {
			signalKey := string(lease.Task.ExecutionID) + "/" + signalName
			if data, found := f.signals[signalKey]; found {
				delete(f.signals, signalKey)
				payload = &types.SignalPayload{Triggered: types.SignalReceived, Name: signalName, Data: cloneMap(data)}
				break
			}
		}
	}
	if payload == nil {
		f.suspended[key] = spec
	} else {
		delete(f.suspended, key)
	}
	copy := *node
	copy.Status = types.NodeStatusSuspended
	copy.LeaseID = ""
	copy.LeaseToken = ""
	copy.LeaseIssuedAt = time.Time{}
	copy.LeaseTTL = 0
	copy.LeaseTaskType = TaskTypeNodeExec
	copy.LeasePayload = nil
	copy.LeaseGeneration = 0
	copy.PrivateOutput = privateOutput
	if privateOutput {
		copy.Output = nil
	}
	f.nodes[key] = &copy
	for _, entry := range SuspendOutboxEntries(lease, spec, payload, time.Now().UTC()) {
		f.putAtomicOutboxLocked(lease.Task.ExecutionID, entry.ID, entry.Task, entry.AvailableAt)
	}
	return cloneFakeLeasePayload(payload), true, nil
}

func (f *fakeState) SuspendTaskLeaseWithOutbox(ctx context.Context, lease *TaskLease, output map[string]any, storeOutput bool, privateOutput bool, spec *types.SuspendSpec, oldSignalName string) (bool, error) {
	_, committed, err := f.SuspendTaskLease(ctx, lease, output, storeOutput, privateOutput, spec, oldSignalName)
	return committed, err
}

func (f *fakeState) CreateExecutionWithOutbox(_ context.Context, execution *ExecutionSnapshot, entries []OutboxEntry) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.createExecutionLocked(execution)
	for _, entry := range entries {
		f.putAtomicOutboxLocked(execution.ID, entry.ID, entry.Task, entry.AvailableAt)
	}
	return nil
}

var _ ConcurrencyLimitedStateStore = (*fakeState)(nil)

// CreateExecutionWithConcurrency is the test reference implementation of slot
// admission: the limit check, the slot charge, the execution write and its
// initial outbox all happen under one mutex acquisition, which is the same
// atomicity the production backends get from a single Lua script.
func (f *fakeState) CreateExecutionWithConcurrency(_ context.Context, execution *ExecutionSnapshot, entries []OutboxEntry, admission ConcurrencyAdmission) (ConcurrencyAdmissionResult, error) {
	if admission.Mode == types.ConcurrencyModeQueue {
		return ConcurrencyAdmissionResult{}, ErrConcurrencyQueueUnsupported
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	key := graph.ConcurrencyKey(admission.Namespace, admission.Workflow)
	if len(f.concurrencySlots[key]) >= admission.Limit {
		return ConcurrencyAdmissionResult{}, ErrConcurrencyLimit
	}
	if f.concurrencySlots[key] == nil {
		f.concurrencySlots[key] = make(map[types.ExecutionID]bool)
	}
	f.concurrencySlots[key][execution.ID] = true
	f.concurrencyHolders[execution.ID] = key
	f.createExecutionLocked(execution)
	for _, entry := range entries {
		f.putAtomicOutboxLocked(execution.ID, entry.ID, entry.Task, entry.AvailableAt)
	}
	return ConcurrencyAdmissionResult{}, nil
}

func (f *fakeState) ResetNodeForRetryWithOutbox(_ context.Context, id types.ExecutionID, nodeName string, token LeaseToken, entry OutboxEntry) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := string(id) + "/" + nodeName
	node := f.nodes[key]
	if node == nil || (node.Status != types.NodeStatusRunning && node.Status != types.NodeStatusCommitting && node.Status != types.NodeStatusWaiting) || token == "" || node.LeaseToken != token {
		return false, nil
	}
	copy := *node
	copy.Status = types.NodeStatusPending
	copy.LeaseID = ""
	copy.LeaseToken = ""
	copy.LeaseIssuedAt = time.Time{}
	copy.LeaseTTL = 0
	copy.LeaseTaskType = TaskTypeNodeExec
	copy.LeasePayload = nil
	copy.LeaseGeneration = 0
	f.nodes[key] = &copy
	f.putAtomicOutboxLocked(id, entry.ID, entry.Task, entry.AvailableAt)
	return true, nil
}

func (f *fakeState) RevokeLeaseWithOutbox(_ context.Context, id types.ExecutionID, nodeName string, token LeaseToken, entry OutboxEntry) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := string(id) + "/" + nodeName
	node := f.nodes[key]
	if node == nil || (node.Status != types.NodeStatusRunning && node.Status != types.NodeStatusCommitting && node.Status != types.NodeStatusWaiting) || token == "" || node.LeaseToken != token {
		return false, nil
	}
	copy := *node
	copy.Status = types.NodeStatusPending
	copy.LeaseID = ""
	copy.LeaseToken = ""
	copy.LeaseIssuedAt = time.Time{}
	copy.LeaseTTL = 0
	copy.LeaseTaskType = TaskTypeNodeExec
	copy.LeasePayload = nil
	copy.LeaseGeneration = 0
	f.nodes[key] = &copy
	f.putAtomicOutboxLocked(id, entry.ID, entry.Task, entry.AvailableAt)
	return true, nil
}

// CommitNode is the test reference implementation of the atomic commit
// contract. It keeps the same fence, duplicate, terminal-count, and outbox
// semantics as production backends while using fakeState's single mutex as
// its transaction boundary.
func (f *fakeState) CommitNode(_ context.Context, req CommitNodeRequest) (CommitNodeResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	exec := f.executions[req.ExecutionID]
	if exec == nil {
		return CommitNodeResult{Outcome: CommitOutcomeExecutionInactive}, nil
	}
	key := string(req.ExecutionID) + "/" + req.NodeName
	current := f.nodes[key]
	if current != nil && types.IsTerminalNodeStatus(current.Status) {
		if current.ActivationID == req.ActivationID {
			if req.System && current.Status == req.Status {
				return CommitNodeResult{Outcome: CommitOutcomeDuplicateTerminal}, nil
			}
			if !req.System && req.LeaseToken != "" && current.CommittedLeaseToken == req.LeaseToken {
				return CommitNodeResult{Outcome: CommitOutcomeDuplicateTerminal}, nil
			}
		}
		return CommitNodeResult{Outcome: CommitOutcomeStaleToken}, nil
	}
	if types.IsTerminalExecutionStatus(exec.Status) {
		return CommitNodeResult{Outcome: CommitOutcomeExecutionInactive}, nil
	}

	if req.System && req.Status == types.NodeStatusCanceled {
		// The fourth system-commit shape, mirroring the real backends' fence:
		// a node retired by a merge's on_others: cancel. It is decided ahead of
		// the three shapes below because those refuse Canceled by construction.
		//
		// Note the marker is keyed by UnitIdx in the real backends but by
		// NodeIdx in this fake's counter space (see applyArrivalsLocked); the
		// two coincide for every ungrouped definition these tests compile.
		marker := f.atomicSchedule[fakeAtomicCounterKey(req.ExecutionID, req.NodeIdx)]
		if !f.cancelFenceAdmitsLocked(req, current, marker) {
			return CommitNodeResult{Outcome: CommitOutcomeStaleToken}, nil
		}
	} else if req.System {
		// Same three legal shapes as the real backends' CommitNode fence:
		// pinned without a skip marker (pin_data served on an execute-scheduled
		// unit), skipped without one (a definition-disabled node), and skipped
		// with one (the skip cascade).
		marker := f.atomicSchedule[fakeAtomicCounterKey(req.ExecutionID, req.NodeIdx)]
		skipMarked := marker == "skip"
		pinned := req.Status == types.NodeStatusPinned
		skipped := req.Status == types.NodeStatusSkipped
		if (pinned && skipMarked) || (!pinned && !skipped && !skipMarked) {
			return CommitNodeResult{Outcome: CommitOutcomeStaleToken}, nil
		}
		if current != nil && current.Status != types.NodeStatusPending {
			return CommitNodeResult{Outcome: CommitOutcomeStaleToken}, nil
		}
	} else if current == nil || (current.Status != types.NodeStatusRunning && current.Status != types.NodeStatusCommitting && current.Status != types.NodeStatusWaiting) || current.LeaseID != req.LeaseID || current.LeaseToken != req.LeaseToken || current.Attempt != req.Attempt || current.ActivationID != req.ActivationID {
		return CommitNodeResult{Outcome: CommitOutcomeStaleToken}, nil
	}

	privateOutput := req.PrivateOutput || (current != nil && current.PrivateOutput)
	node := &NodeSnapshot{
		ExecutionID:         req.ExecutionID,
		Name:                req.NodeName,
		NodeIdx:             req.NodeIdx,
		Status:              req.Status,
		Attempt:             req.Attempt,
		ActivationID:        req.ActivationID,
		AutoDepth:           req.AutoDepth,
		PrivateOutput:       privateOutput,
		Port:                req.Port,
		Error:               req.Error,
		ErrorDetails:        cloneMap(req.ErrorDetails),
		ErrorKind:           req.ErrorKind,
		ErrorCode:           req.ErrorCode,
		Retryable:           cloneBoolPtr(req.Retryable),
		CommittedLeaseToken: req.LeaseToken,
		CommittedAttempt:    req.Attempt,
	}
	if !privateOutput {
		node.Output = cloneMap(req.Output)
	}
	if req.System && current != nil {
		node.Attempt = current.Attempt
		node.AutoDepth = current.AutoDepth
	}
	// Mirrors the real backends: the child a waiting node ran outlives its
	// commit, so the drill-down survives the conclusion of the wait.
	if current != nil {
		node.ChildExecutionID = current.ChildExecutionID
	}
	f.nodes[key] = node
	if req.StoreOutput {
		f.outputs[key] = cloneMap(req.Output)
	}

	// A canceled node can have been parked. Its waiter spec and any partial
	// multi-signal set are retired in the same critical section, mirroring the
	// real backends, so a signal that arrives later finds no waiter and cannot
	// write a resume for a terminal node.
	if req.System && req.Status == types.NodeStatusCanceled {
		delete(f.suspended, key)
		delete(f.signalSets, key)
	}

	result := CommitNodeResult{Outcome: CommitOutcomeAccepted, Applied: true}
	if exec.Graph != nil && !exec.Graph.AllowCycles() {
		remaining := 0
		hasFailed := false
		for i := 0; i < exec.Graph.NodeCount(); i++ {
			meta := exec.Graph.NodeAt(i)
			snapshot := f.nodes[string(req.ExecutionID)+"/"+meta.Name]
			if snapshot == nil || !types.IsTerminalNodeStatus(snapshot.Status) {
				remaining++
				continue
			}
			if snapshot.Status == types.NodeStatusFailed {
				hasFailed = true
			}
		}
		if req.Fatal || remaining == 0 {
			status := types.ExecutionStatusSuccess
			if req.Fatal || hasFailed {
				status = types.ExecutionStatusFailed
			}
			exec.Status = status
			f.publishLocked(ExecutionEvent{ExecutionID: req.ExecutionID, Status: status, Error: req.Error})
			result.ExecutionDone = true
			result.ExecutionStatus = status
		}
	}

	if req.AdvanceTask != nil && !req.Fatal && !result.ExecutionDone {
		entryID := fmt.Sprintf("advance/%s/%s/%d", req.ExecutionID, req.NodeName, req.ActivationID)
		if f.putAtomicOutboxLocked(req.ExecutionID, entryID, *req.AdvanceTask, time.Time{}) {
			result.OutboxIDs = append(result.OutboxIDs, entryID)
		}
	}

	// The merge-cancel intent takes the advance intent's place in the commit,
	// under the same guards as the real backends: not fatal, the execution did
	// not just finalize, and not canceling — the execution-wide cancel retires
	// the suspended branches itself, and a merge-cancel scan racing that
	// teardown would only add a second writer.
	if req.MergeCancel != nil && !req.Fatal && !result.ExecutionDone && exec.Status != types.ExecutionStatusCanceling {
		entryID := fmt.Sprintf("mergecancel/%s/%s/%d", req.ExecutionID, req.NodeName, req.ActivationID)
		if f.putAtomicOutboxLocked(req.ExecutionID, entryID, *req.MergeCancel, time.Time{}) {
			result.OutboxIDs = append(result.OutboxIDs, entryID)
		}
	}

	// Folded arrivals: the same counter rules the separate AdvanceNode path
	// applies, in the same mutex-guarded transition as the terminal node write.
	// The gate mirrors both real backends' — acyclic, not fatal, the execution
	// did not just finalize, and not canceling. Scheduling downstream work for a
	// finished execution would leave intents nothing can consume, and scheduling
	// it during a Cancel races the teardown cleanup.
	if !req.AllowCycles && !req.Fatal && !result.ExecutionDone && exec.Status != types.ExecutionStatusCanceling {
		outboxIDs, skipped := f.applyArrivalsLocked(req.ExecutionID, req.ActivationID, req.AutoDepth, req.Arrivals)
		result.OutboxIDs = append(result.OutboxIDs, outboxIDs...)
		result.Skipped = skipped
	}

	// Reference mirror of the production cyclic path (#7): persist the
	// engine-computed downstream intents, or finalize the execution when the
	// active branch terminated, in the same mutex-guarded transition.
	if exec.Graph != nil && exec.Graph.AllowCycles() && !req.Fatal && !result.ExecutionDone {
		if len(req.CyclicOutbox) > 0 {
			for _, oe := range req.CyclicOutbox {
				if f.putAtomicOutboxLocked(req.ExecutionID, oe.ID, oe.Task, oe.AvailableAt) {
					result.OutboxIDs = append(result.OutboxIDs, oe.ID)
				}
			}
		} else if req.CyclicComplete {
			// Cancel-aware finalization fence, mirroring commitNodeLua: a
			// concurrent Cancel may have moved the execution to canceling/
			// canceled (or another terminal) while this cyclic node was
			// completing. The terminal node write above still lands, but the
			// execution finalization must NOT clobber that cancel/terminal.
			if !isCancelOrTerminalExecStatus(exec.Status) {
				exec.Status = req.CyclicFinalStatus
				f.publishLocked(ExecutionEvent{ExecutionID: req.ExecutionID, Status: req.CyclicFinalStatus, Error: req.CyclicFinalError})
				result.ExecutionDone = true
				result.ExecutionStatus = req.CyclicFinalStatus
			}
		}
	}
	return result, nil
}

// isCancelOrTerminalExecStatus reports whether an execution status is in the
// canceling/terminal set that a fenced finalization must not overwrite. It
// mirrors the guard in commitNodeLua (canceling/canceled/timeout/success/
// failed).
func isCancelOrTerminalExecStatus(s types.ExecutionStatus) bool {
	switch s {
	case types.ExecutionStatusCanceling, types.ExecutionStatusCanceled,
		types.ExecutionStatusTimeout, types.ExecutionStatusSuccess,
		types.ExecutionStatusFailed:
		return true
	}
	return false
}

// cancelFenceAdmitsLocked decides the canceled system-commit shape from the
// same two facts the real backends see: the node row's status and the unit's
// scheduling marker. Callers hold f.mu, and a terminal row has already been
// answered (duplicate or stale) before this runs.
//
//	row                              marker        verdict
//	Suspended / Running / Committing not "skip"    admit
//	none or Pending                  "execute"     admit (scheduled, never leased)
//	none or Pending                  none/skip/seed refuse
//	Waiting (or any other status)    any           refuse
func (f *fakeState) cancelFenceAdmitsLocked(req CommitNodeRequest, current *NodeSnapshot, marker string) bool {
	if current != nil {
		switch current.Status {
		case types.NodeStatusSuspended, types.NodeStatusRunning, types.NodeStatusCommitting:
			return marker != "skip"
		case types.NodeStatusPending:
		default:
			return false
		}
	}
	return marker == "execute"
}

func (f *fakeState) AdvanceNode(_ context.Context, req AdvanceNodeRequest) (AdvanceNodeResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	exec := f.executions[req.ExecutionID]
	if exec == nil || types.IsTerminalExecutionStatus(exec.Status) {
		return AdvanceNodeResult{}, nil
	}
	source := f.nodes[string(req.ExecutionID)+"/"+req.NodeName]
	if source == nil || !types.IsTerminalNodeStatus(source.Status) || source.ActivationID != req.ActivationID {
		return AdvanceNodeResult{}, nil
	}
	advanceKey := fmt.Sprintf("advance/%s/%s/%d", req.ExecutionID, req.NodeName, req.ActivationID)
	if f.atomicAdvanced[advanceKey] {
		return AdvanceNodeResult{}, nil
	}
	f.atomicAdvanced[advanceKey] = true

	result := AdvanceNodeResult{Applied: true}
	result.OutboxIDs, result.Skipped = f.applyArrivalsLocked(req.ExecutionID, req.ActivationID, req.AutoDepth, req.Arrivals)
	return result, nil
}

// applyArrivalsLocked converts one scheduling transition's downstream arrivals
// into execute/skip intents. Callers must hold f.mu.
//
// CommitNode and AdvanceNode share it for the same reason the two real backends
// do: one set of counter rules for both carriers keeps a folded commit from
// drifting away from the advance it replaced. The counter key is the
// destination's NodeIdx here because that is the keyspace this fake seeds in
// createExecutionLocked/InitInDegrees; the production backends key by UnitIdx.
// Tests that need unit-keyed counting drive drivingState instead.
func (f *fakeState) applyArrivalsLocked(id types.ExecutionID, activationID, autoDepth int, arrivals []DownstreamArrival) (outboxIDs []string, skipped []SkippedUnit) {
	for _, arrival := range arrivals {
		if arrival.ArrivalCount <= 0 {
			continue
		}
		counterKey := fakeAtomicCounterKey(id, arrival.NodeIdx)
		activeBefore := f.activeIns[counterKey]
		f.inDegrees[counterKey] -= arrival.ArrivalCount
		if arrival.ActiveCount > 0 {
			f.activeIns[counterKey] += arrival.ActiveCount
		}
		if f.atomicSchedule[counterKey] != "" {
			continue
		}

		action := ""
		if arrival.MergeMode == "wait_any" && arrival.ActiveCount > 0 && activeBefore == 0 {
			action = "execute"
		} else if f.inDegrees[counterKey] <= 0 {
			if f.activeIns[counterKey] > 0 {
				action = "execute"
			} else {
				action = "skip"
			}
		}
		if action == "" {
			continue
		}
		f.atomicSchedule[counterKey] = action
		taskType := arrival.ExecTaskType
		if taskType == 0 {
			taskType = TaskTypeNodeExec
		}
		entryID := fmt.Sprintf("execute/%s/%s/%d", id, arrival.NodeName, activationID)
		if action == "skip" {
			taskType = TaskTypeNodeSkip
			entryID = fmt.Sprintf("skip/%s/%s/%d", id, arrival.NodeName, activationID)
		}
		if f.putAtomicOutboxLocked(id, entryID, Task{
			ExecutionID:  id,
			NodeName:     arrival.NodeName,
			NodeIdx:      arrival.NodeIdx,
			UnitIdx:      arrival.UnitIdx,
			Type:         taskType,
			ActivationID: activationID,
			AutoDepth:    autoDepth,
		}, time.Time{}) {
			outboxIDs = append(outboxIDs, entryID)
			// Reported only when the intent was written, exactly as both real
			// backends do: a redelivered transition whose intent already exists
			// applied nothing new and must not report a second skip.
			if action == "skip" {
				skipped = append(skipped, SkippedUnit{NodeName: arrival.NodeName, Count: 1})
			}
		}
	}
	return outboxIDs, skipped
}

// ListOutbox deliberately does not take the delivery lease a real store takes.
// These tests drive one flush at a time, so leasing would only add a clock the
// assertions would have to wind forward. Lease behaviour is pinned on the
// backends themselves, in the shared state-store contract.
func (f *fakeState) ListOutbox(_ context.Context, id types.ExecutionID, before time.Time, limit int) ([]OutboxEntry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if limit <= 0 {
		return nil, nil
	}
	// A paused execution's ready set is held, at any horizon. This fake is the
	// store the engine's pause tests drive, and it is deliberately NOT an
	// OutboxLeaser: claimOutbox therefore falls back to this method, which is
	// how the engine's fallback branch gets covered by the pause too.
	if e, ok := f.executions[id]; ok && e.Status == types.ExecutionStatusPaused {
		return nil, nil
	}
	entries := f.atomicOutbox[id]
	ids := make([]string, 0, len(entries))
	for entryID, entry := range entries {
		if entry.AvailableAt.IsZero() || !entry.AvailableAt.After(before) {
			ids = append(ids, entryID)
		}
	}
	sort.Strings(ids)
	if len(ids) > limit {
		ids = ids[:limit]
	}
	out := make([]OutboxEntry, 0, len(ids))
	for _, entryID := range ids {
		entry := entries[entryID]
		entry.Task = cloneAtomicTask(entry.Task)
		out = append(out, entry)
	}
	return out, nil
}

func (f *fakeState) AckOutbox(_ context.Context, id types.ExecutionID, entryID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if entries := f.atomicOutbox[id]; entries != nil {
		delete(entries, entryID)
		if len(entries) == 0 {
			delete(f.atomicOutbox, id)
		}
	}
	return nil
}

func (f *fakeState) ListOutboxExecutions(_ context.Context, limit int) ([]types.ExecutionID, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ids := make([]types.ExecutionID, 0, len(f.atomicOutbox))
	for id, entries := range f.atomicOutbox {
		if len(entries) > 0 {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	if limit > 0 && len(ids) > limit {
		ids = ids[:limit]
	}
	return ids, nil
}

func (f *fakeState) putAtomicOutboxLocked(id types.ExecutionID, entryID string, task Task, availableAt time.Time) bool {
	entries := f.atomicOutbox[id]
	if entries == nil {
		entries = make(map[string]OutboxEntry)
		f.atomicOutbox[id] = entries
	}
	if _, exists := entries[entryID]; exists {
		return false
	}
	entries[entryID] = OutboxEntry{ID: entryID, Task: cloneAtomicTask(task), AvailableAt: availableAt}
	return true
}

func fakeAtomicCounterKey(id types.ExecutionID, nodeIdx int) string {
	return fmt.Sprintf("%s/%d", id, nodeIdx)
}

func cloneAtomicTask(task Task) Task {
	copy := task
	if task.Payload == nil {
		return copy
	}
	payload := *task.Payload
	payload.Data = cloneMap(task.Payload.Data)
	if task.Payload.All != nil {
		payload.All = make(map[string]map[string]any, len(task.Payload.All))
		for name, data := range task.Payload.All {
			payload.All[name] = cloneMap(data)
		}
	}
	copy.Payload = &payload
	return copy
}

var _ ExecutionPauser = (*fakeState)(nil)

// PauseExecution mirrors the backends' dispatch hold so the engine's own pause
// path can be driven here. The store-level semantics — idempotence, the refused
// statuses, the deadlines a resume preserves — are pinned once, against both
// real backends, in backend/internal/statestoretest; this exists so the engine
// test can make the store hold and release, not to restate that contract.
func (f *fakeState) PauseExecution(_ context.Context, id types.ExecutionID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	e, ok := f.executions[id]
	if !ok {
		return ErrExecutionNotPausable
	}
	switch e.Status {
	case types.ExecutionStatusPaused:
		return nil
	case types.ExecutionStatusRunning:
		// The held ready set is the status: ListOutbox refuses while it stands,
		// so nothing is moved and a resume reconstructs nothing.
		e.Status = types.ExecutionStatusPaused
		return nil
	default:
		return ErrExecutionNotPausable
	}
}

// ResumeExecution is the mirror image: only a paused execution can be resumed,
// and the status is again the whole of the release.
func (f *fakeState) ResumeExecution(_ context.Context, id types.ExecutionID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	e, ok := f.executions[id]
	if !ok || e.Status != types.ExecutionStatusPaused {
		return ErrExecutionNotPaused
	}
	e.Status = types.ExecutionStatusRunning
	return nil
}
