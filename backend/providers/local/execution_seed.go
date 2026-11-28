package local

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/types"
)

var _ engine.ExecutionSeeder = (*memoryState)(nil)

// seedScheduledMarker is what the scheduling marker says for a unit a seed
// resolved. It occupies the same slot an execute/skip decision does, because
// that is what it is: the decision for this unit is made and nothing may make
// it again. A third value rather than an invented one — "skip" would claim the
// unit was skipped and "execute" that it is due.
const seedScheduledMarker = "seed"

// stampCyclicSeedActivationLocked gives the tasks a cyclic seed just scheduled
// a fresh activation. A cyclic acquire refuses activation <= 0, and a seeded
// execution starts its activation sequence at 1 exactly like a cyclic
// submission's start task. Without this, every arrival the seed applies would
// persist a task the runner's acquire refuses.
func (s *memoryState) stampCyclicSeedActivationLocked(id types.ExecutionID, outboxIDs []string) {
	for _, outboxID := range outboxIDs {
		held, ok := s.outbox[id][outboxID]
		if !ok || held.entry.Task.ActivationID != 0 {
			continue
		}
		if held.entry.Task.Type == engine.TaskTypeNodeExec {
			held.entry.Task.ActivationID = 1
			s.outbox[id][outboxID] = held
		}
	}
}

// stampCyclicSeedEntries is the entries half of
// stampCyclicSeedActivationLocked.
func stampCyclicSeedEntries(entries []engine.OutboxEntry) []engine.OutboxEntry {
	out := make([]engine.OutboxEntry, len(entries))
	copy(out, entries)
	for i := range out {
		if out[i].Task.Type == engine.TaskTypeNodeExec && out[i].Task.ActivationID == 0 {
			out[i].Task.ActivationID = 1
		}
	}
	return out
}

// SeedExecution implements engine.ExecutionSeeder: an execution created around
// units whose outcome is already decided, admitted and scheduled in one
// critical section.
//
// It is the submission path plus a recorded prefix. The execution is created
// with the same helpers a submission uses (chargeOrParkLocked,
// createExecutionLocked, putOutboxEntryLocked) so a seeded execution's
// concurrency accounting, counters and intents are not a parallel
// implementation that can drift from them.
//
// Every resolved unit is written as terminal AND marked resolved before any
// arrival is applied. The order is load-bearing: an arrival from one resolved
// unit reaches another resolved unit's counters, and the marker is what stops
// that arrival from scheduling work whose result the new execution was built
// on. Marking as we go would let the first unit's arrivals schedule the second.
func (s *memoryState) SeedExecution(ctx context.Context, req engine.SeedExecutionRequest) (engine.SeedExecutionResponse, error) {
	resp, err := s.seedExecution(ctx, req)
	if err != nil {
		return resp, err
	}
	// Best-effort, matching rstate.projectSeededRerun: this path never calls
	// CreateExecution, so without the projection a seeded execution would have
	// no durable row at all. The projection is the create-pending work; the
	// release closes the gate and unparks whatever the seed held.
	s.mirrorSeededExecution(ctx, req)
	s.releaseInitialMirrorHold(req.Execution.ID)
	s.pruneTransientSkipAfterTerminal(req.Execution.ID)
	s.flushOrphanProjections(ctx)
	return resp, nil
}

// seedExecution is the locked body of SeedExecution. The projection reads the
// final status from the execution entry after the transition rather than the
// value observed here.
func (s *memoryState) seedExecution(ctx context.Context, req engine.SeedExecutionRequest) (engine.SeedExecutionResponse, error) {
	if req.Execution == nil {
		return engine.SeedExecutionResponse{}, errors.New("seed execution: no execution snapshot")
	}
	for _, unit := range req.Units {
		if unit.Status != types.NodeStatusSuccess && unit.Status != types.NodeStatusSkipped {
			return engine.SeedExecutionResponse{}, fmt.Errorf(
				"seed execution %q: unit %q has status %q, want %q or %q",
				req.Execution.ID, unit.NodeName, unit.Status,
				types.NodeStatusSuccess, types.NodeStatusSkipped)
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	id := req.Execution.ID

	// Step 1: admission. A refusal leaves nothing behind — no execution, no
	// counters, no intents — so a caller whose seed was refused still owns the
	// work it was going to seed.
	pending := false
	if req.Admission != nil {
		var err error
		pending, err = s.chargeOrParkLocked(id, *req.Admission)
		if err != nil {
			return engine.SeedExecutionResponse{}, err
		}
	}

	// Step 2: create. A parked admission is created queued in the same critical
	// section that took its place in line, so it is never observable running
	// without a slot.
	admitted := *req.Execution
	admitted.Status = types.ExecutionStatusRunning
	if pending {
		admitted.Status = types.ExecutionStatusQueued
	}
	s.noteMirrorModeLocked(ctx, &admitted)
	s.markMirrorCreatePendingLocked(id)
	s.createExecutionLocked(&admitted)

	// Step 3: mark every resolved unit, before applying a single arrival.
	for _, unit := range req.Units {
		key := memoryNodeKey(id, unit.NodeName)
		privateOutput := s.preserveOutputPrivacyLocked(key, unit.PrivateOutput)
		node := &engine.NodeSnapshot{
			ExecutionID:   id,
			Name:          unit.NodeName,
			NodeIdx:       unit.NodeIdx,
			UnitIdx:       unit.UnitIdx,
			Status:        unit.Status,
			Port:          unit.Port,
			PrivateOutput: privateOutput,
		}
		if !privateOutput {
			node.Output = cloneData(unit.Output)
		}
		s.nodes[key] = node
		// The stored output is written even for a private unit: privacy gates what
		// the public projections show (the marker does that), not what a
		// downstream expression resolves. A seed is not the place to re-decide
		// that — it copies what the parent execution had.
		s.outputs[key] = cloneData(unit.Output)
		s.scheduled[memoryCounterKey(id, unit.UnitIdx)] = seedScheduledMarker
	}

	// Step 4: count the resolutions. Every seeded unit is resolved, which is what
	// makes "remaining" the number of units this execution still has to run.
	if req.Execution.Graph != nil && !req.Execution.Graph.AllowCycles() {
		s.remaining[id] -= len(req.Units)
	}

	// Step 5: apply the arrivals, which schedules whatever the resolutions made
	// ready. This is the same transition a commit's fan-in runs, and it is what
	// decides execute vs skip for each successor.
	var result engine.SeedExecutionResponse
	cyclic := req.Execution.Graph != nil && req.Execution.Graph.AllowCycles()
	for _, unit := range req.Units {
		outboxIDs, skipped := s.applyGroupDownstreamLocked(id, unit.Downstream)
		result.Skipped = append(result.Skipped, skipped...)
		if cyclic {
			s.stampCyclicSeedActivationLocked(id, outboxIDs)
		}
	}

	// Step 6: the caller's own entries, for units no arrival can reach.
	entries := req.Entries
	if cyclic {
		entries = stampCyclicSeedEntries(entries)
	}
	s.writeInitialIntentsLocked(id, entries, time.Time{})

	// Step 7: an execution with nothing left to run completes here rather than
	// sitting at zero remaining with nothing queued.
	if req.Execution.Graph != nil && !req.Execution.Graph.AllowCycles() {
		if entry := s.executions[id]; entry != nil && s.remaining[id] <= 0 {
			status := types.ExecutionStatusSuccess
			if s.failed[id] > 0 {
				status = types.ExecutionStatusFailed
			}
			s.finishExecutionLocked(id, entry, status, "")
		}
	}

	// Step 8: hold the ready work of a parked admission. The intents were written
	// the way a running execution's are, so holding them is one pass rather than a
	// flag threaded through every writer.
	if entry := s.executions[id]; entry != nil && entry.snap.Status == types.ExecutionStatusQueued {
		result.QueuePosition = s.queuePositionLocked(id)
		result.Queued = result.QueuePosition > 0
		if result.Queued {
			s.holdOutboxLocked(id)
		}
	}

	// Step 9: hold the ready work while the required seed insert is in flight.
	// The seed wrote its intents through the same helpers a running execution
	// uses, so nothing distinguishes them from deliverable work; the hold is
	// what keeps a dispatcher from running side effects for a row the store may
	// still refuse. A terminal seed has nothing left to dispatch.
	if s.mirrorCreatePending[id] {
		if entry := s.executions[id]; entry != nil && !isTerminalStatus(entry.snap.Status) {
			s.holdOutboxLocked(id)
		}
	}

	return result, nil
}
