package engine

import (
	"context"
	"time"

	"github.com/xbcio/xflow/types"
)

// StreamExecutionEvents exposes the StateStore's resumable execution event log
// through the engine.
//
// It exists so callers (the HTTP SSE endpoint, the SDK) can depend on *Engine
// rather than on the concrete backend, and so "this store cannot stream" is one
// sentinel (ErrStreamingUnsupported) at one layer instead of a capability
// assertion in every caller.
func (e *Engine) StreamExecutionEvents(ctx context.Context, id types.ExecutionID, lastEventID string) (<-chan ExecutionStreamEvent, error) {
	if e == nil || e.state == nil {
		return nil, ErrStreamingUnsupported
	}
	streamer, ok := e.state.(ExecutionEventStreamer)
	if !ok {
		return nil, ErrStreamingUnsupported
	}
	return streamer.StreamExecutionEvents(ctx, id, lastEventID)
}

// appendExecutionStreamEvent records one best-effort stream event.
//
// Streaming is an observation surface, never a scheduling input: a missing
// capability, a store outage or a rejected append must not fail the lease,
// commit, retry or status transition that produced the event. The error is
// therefore deliberately dropped rather than logged on the hot path — the SSE
// client observes the gap by the stream ending or by a missing event, and the
// execution's authoritative state is unaffected.
func (e *Engine) appendExecutionStreamEvent(ctx context.Context, event ExecutionStreamEvent) {
	if e == nil || e.state == nil {
		return
	}
	streamer, ok := e.state.(ExecutionEventStreamer)
	if !ok {
		return
	}
	if event.Timestamp.IsZero() {
		event.Timestamp = time.Now().UTC()
	}
	_, _ = streamer.AppendExecutionEvent(ctx, event)
}

// streamNodeEvent is the shared constructor for node lifecycle events. It
// never carries output, state or credentials: a node's output may be private
// and may hold secrets, so the stream only reports the transition.
func (e *Engine) streamNodeEvent(
	ctx context.Context,
	typ ExecutionStreamEventType,
	id types.ExecutionID,
	node string,
	status types.NodeStatus,
	attempt int,
	port string,
	errMsg string,
	kind types.ErrorKind,
	code string,
	retryable *bool,
) {
	e.appendExecutionStreamEvent(ctx, ExecutionStreamEvent{
		Type:        typ,
		ExecutionID: id,
		Node:        node,
		Status:      string(status),
		Attempt:     attempt,
		Port:        port,
		Error:       errMsg,
		ErrorKind:   kind,
		ErrorCode:   code,
		Retryable:   cloneBoolPtr(retryable),
	})
}

// streamExecutionStatus records an execution lifecycle transition.
func (e *Engine) streamExecutionStatus(ctx context.Context, id types.ExecutionID, status types.ExecutionStatus, errMsg string) {
	e.appendExecutionStreamEvent(ctx, ExecutionStreamEvent{
		Type:        ExecutionStreamEventExecutionStatus,
		ExecutionID: id,
		Status:      string(status),
		Error:       errMsg,
	})
}

// updateExecutionStatus writes a status transition through the StateStore and,
// only when the write succeeded, records the stream event. It is the single
// point every direct execution-status write funnels through, so a new caller
// cannot forget the event or emit one for a write the store refused.
func (e *Engine) updateExecutionStatus(ctx context.Context, id types.ExecutionID, status types.ExecutionStatus, errMsg string) error {
	if err := e.state.UpdateExecutionStatus(ctx, id, status, errMsg); err != nil {
		return err
	}
	e.streamExecutionStatus(ctx, id, status, errMsg)
	return nil
}
