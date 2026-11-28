package engine

import (
	"context"
	"fmt"
	"hash/fnv"
	"time"

	"github.com/xbcio/xflow/engine/graph"
	"github.com/xbcio/xflow/types"
)

// retryBackoffCap caps a single delay between retries. Exponential growth
// stops climbing once it hits this ceiling.
const retryBackoffCap = 5 * time.Minute

// retryBackoff returns the delay to wait before the next retry attempt.
// Exponential (or constant for the fixed strategy) with deterministic jitter derived from the (execution, node,
// attempt) tuple — we cannot use math/rand because workflow scripts run in a
// determinism-locked sandbox and we want callers to be able to reason about
// timing. Jitter is bounded to ±20%.
func retryBackoff(attempt int, settings *types.RetrySettings, execID types.ExecutionID, nodeName string) time.Duration {
	base := time.Second
	multiplier := 2.0
	if settings != nil {
		if settings.InitialInterval > 0 {
			base = time.Duration(settings.InitialInterval) * time.Millisecond
		}
		if settings.Multiplier > 0 {
			multiplier = settings.Multiplier
		}
	}
	if attempt < 0 {
		attempt = 0
	}
	// Compute base * multiplier^attempt as float64, then clamp.
	// Comparison is done in float64 domain to avoid int64 overflow when d
	// exceeds math.MaxInt64 (which would wrap negative and bypass the cap).
	capF := float64(retryBackoffCap)
	d := float64(base)
	fixed := settings != nil && settings.Strategy == types.RetryStrategyFixed
	for i := 0; !fixed && i < attempt && i < 32; i++ {
		d *= multiplier
		if d >= capF {
			d = capF
			break
		}
	}
	if d >= capF {
		d = capF
	}
	out := time.Duration(d)
	if settings != nil && settings.MaxInterval > 0 {
		maxD := time.Duration(settings.MaxInterval) * time.Millisecond
		if out > maxD {
			out = maxD
		}
	}
	if out > retryBackoffCap {
		out = retryBackoffCap
	}
	// ±20% deterministic jitter so concurrent retries don't all line up.
	jitter := jitterFor(execID, nodeName, attempt, out)
	return out + jitter
}

// jitterFor returns a ±20% deterministic jitter derived from a stable hash of
// (execID, nodeName, attempt). No global RNG, no Math.random.
func jitterFor(execID types.ExecutionID, nodeName string, attempt int, d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(execID))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(nodeName))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte{byte(attempt), byte(attempt >> 8), byte(attempt >> 16), byte(attempt >> 24)})
	span := int64(d / 5) // 20% on either side
	if span <= 0 {
		return 0
	}
	// Map the hash into [-span, +span).
	v := int64(h.Sum64() % uint64(2*span))
	return time.Duration(v - span)
}

// retryFor returns the effective RetrySettings for a node, or nil when retries
// are disabled. The compiler already resolved per-node vs workflow defaults
// into NodeMeta.Retry.
func retryFor(meta graph.NodeMeta) *types.RetrySettings {
	if meta.Retry.IsEnabled() {
		return meta.Retry
	}
	return nil
}

// scheduleRetry resets a current attempt and records the next task. Atomic
// StateStores make the reset and durable delayed intent one transition; legacy
// stores retain the historical direct queue fallback.
func (e *Engine) scheduleRetry(ctx context.Context, task *Task, attempt int, settings *types.RetrySettings, token LeaseToken) (scheduled bool, err error) {
	// One span per retry decision rather than per attempt: the delay, the
	// fence, and the durability of the redelivery intent are what an operator
	// diagnosing "why did this node retry" needs, and they are all decided
	// here. The attempt number is the current (failed) one; attempt+1 is the
	// run this call schedules, which the next task/execute span carries.
	ctx, span := e.startExecutionSpan(ctx, task.ExecutionID, "xflow.engine.retry",
		"execution_id", string(task.ExecutionID),
		"node_name", task.NodeName,
		"attempt", attempt,
	)
	defer span.End()
	defer func() {
		if err != nil {
			span.RecordError(err)
		}
	}()
	delay := retryBackoff(attempt, settings, task.ExecutionID, task.NodeName)
	span.Set("delay_ms", int64(delay/time.Millisecond))
	// A retry re-enters the same node, so an engine-owned node keeps its task
	// type: a sub-workflow retry scheduled as TaskTypeNodeExec would be routed
	// to a runner that cannot run it, and would come back as a no-handler
	// failure instead of the child execution the retry exists to start. Every
	// other task type retries as a plain node execution, exactly as before.
	retryType := TaskTypeNodeExec
	generation := 0
	if task.Type == TaskTypeSubWorkflow {
		retryType = TaskTypeSubWorkflow
		// The retry wants the NEXT child generation. Carrying the current one
		// would make the redelivery resume the child the failed attempt left
		// behind; advancing it is what turns "retry = start a new child" into a
		// property of the task rather than of the store's counters, which a
		// reclaim also moves. See Task.Generation.
		generation = subWorkflowGeneration(task.Generation) + 1
	}
	retryTask := Task{
		ExecutionID:  task.ExecutionID,
		NodeName:     task.NodeName,
		NodeIdx:      task.NodeIdx,
		UnitIdx:      task.UnitIdx,
		Type:         retryType,
		ActivationID: task.ActivationID,
		AutoDepth:    task.AutoDepth,
		Generation:   generation,
	}

	if state, ok := e.state.(AtomicStateStore); ok {
		availableAt := time.Now().UTC().Add(delay)
		scheduled, err := state.ResetNodeForRetryWithOutbox(ctx, task.ExecutionID, task.NodeName, token, OutboxEntry{
			ID:          retryOutboxID(task.ExecutionID, task.NodeName, task.ActivationID, attempt),
			Task:        retryTask,
			AvailableAt: availableAt,
		})
		if err != nil {
			return false, fmt.Errorf("reset retry state for %q/%q: %w", task.ExecutionID, task.NodeName, err)
		}
		if !scheduled {
			return false, fmt.Errorf("%w: retry state for %q/%q is no longer active", ErrInvalidLeaseToken, task.ExecutionID, task.NodeName)
		}
		e.streamNodeEvent(ctx, ExecutionStreamEventNodeRetried, task.ExecutionID, task.NodeName,
			types.NodeStatusPending, attempt, "", "", "", "", nil)
		e.notifyNodeRetry(ctx, task.ExecutionID, task.NodeName, attempt, delay)
		if err := e.FlushOutbox(ctx, task.ExecutionID); err != nil {
			return true, fmt.Errorf("deliver retry outbox for %q/%q: %w", task.ExecutionID, task.NodeName, err)
		}
		return true, nil
	}

	released, err := e.state.RevokeLease(ctx, task.ExecutionID, task.NodeName, token)
	if err != nil {
		return false, fmt.Errorf("reset retry lease %q/%q: %w", task.ExecutionID, task.NodeName, err)
	}
	if !released {
		return false, fmt.Errorf("%w: retry lease for %q/%q is no longer active", ErrInvalidLeaseToken, task.ExecutionID, task.NodeName)
	}
	if err := e.queue.EnqueueDelayed(ctx, &retryTask, delay); err != nil {
		// RevokeLease succeeded but enqueue failed — the node is Pending with no
		// in-flight task AND no active lease, so the lease sweeper cannot
		// rediscover it (ListExpiredLeases only returns leased non-terminal
		// nodes). This legacy (non-AtomicStateStore) path has no automatic
		// recovery; atomic backends persist the retry redelivery intent durably
		// (see the outbox branch above). Surface the stuck state to the caller.
		return true, fmt.Errorf("re-enqueue retry task %q/%q (node left pending, not auto-recoverable): %w", task.ExecutionID, task.NodeName, err)
	}
	e.streamNodeEvent(ctx, ExecutionStreamEventNodeRetried, task.ExecutionID, task.NodeName,
		types.NodeStatusPending, attempt, "", "", "", "", nil)
	e.notifyNodeRetry(ctx, task.ExecutionID, task.NodeName, attempt, delay)
	return true, nil
}
