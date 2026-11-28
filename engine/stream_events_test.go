package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/xbcio/xflow/types"
)

// streamingFakeState is fakeState plus the optional ExecutionEventStreamer
// capability. It records every event the engine appends so a test can assert
// the observation surface without a real backend.
type streamingFakeState struct {
	*fakeState
	mu        sync.Mutex
	events    []ExecutionStreamEvent
	appendErr error
}

func (s *streamingFakeState) AppendExecutionEvent(_ context.Context, event ExecutionStreamEvent) (string, error) {
	if s.appendErr != nil {
		return "", s.appendErr
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, event)
	return fmt.Sprintf("1700000000000-%d", len(s.events)), nil
}

func (s *streamingFakeState) StreamExecutionEvents(_ context.Context, _ types.ExecutionID, _ string) (<-chan ExecutionStreamEvent, error) {
	ch := make(chan ExecutionStreamEvent)
	close(ch)
	return ch, nil
}

func (s *streamingFakeState) recorded() []ExecutionStreamEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]ExecutionStreamEvent(nil), s.events...)
}

func (s *streamingFakeState) recordedTypes() []ExecutionStreamEventType {
	var types []ExecutionStreamEventType
	for _, event := range s.recorded() {
		types = append(types, event.Type)
	}
	return types
}

func requireEventType(t *testing.T, state *streamingFakeState, want ExecutionStreamEventType) {
	t.Helper()
	for _, event := range state.recorded() {
		if event.Type == want {
			return
		}
	}
	t.Fatalf("events = %v, want one of type %q", state.recordedTypes(), want)
}

// TestEngineStreamExecutionEventsUnsupported pins the clean sentinel: a store
// without the capability cannot stream, and the engine does not pretend it can.
func TestEngineStreamExecutionEventsUnsupported(t *testing.T) {
	eng := New(newFakeState(), &fakeQueue{})
	ch, err := eng.StreamExecutionEvents(context.Background(), "exec-x", "")
	if ch != nil {
		t.Fatalf("channel = %v, want nil", ch)
	}
	if !errors.Is(err, ErrStreamingUnsupported) {
		t.Fatalf("StreamExecutionEvents() error = %v, want ErrStreamingUnsupported", err)
	}
}

// TestEngineStreamsLifecycleEvents proves the engine emits creation, claim and
// commit events, without ever including node output.
func TestEngineStreamsLifecycleEvents(t *testing.T) {
	ctx := context.Background()
	state := &streamingFakeState{fakeState: newFakeState()}
	queue := &fakeQueue{}
	eng := New(state, queue)

	id, err := eng.Submit(ctx, compileCommitProbeGraph(t), nil)
	if err != nil {
		t.Fatalf("Submit() error = %v", err)
	}
	if err := eng.FlushOutbox(ctx, id); err != nil {
		t.Fatalf("FlushOutbox() error = %v", err)
	}
	requireEventType(t, state, ExecutionStreamEventExecutionStatus)

	tasks := queue.Drain()
	if len(tasks) == 0 {
		t.Fatal("no queued task")
	}
	lease, err := eng.BuildTaskLease(ctx, tasks[0])
	if err != nil {
		t.Fatalf("BuildTaskLease() error = %v", err)
	}
	requireEventType(t, state, ExecutionStreamEventNodeClaimed)

	if _, err := eng.CommitTaskResultWithOutcome(ctx, lease, TaskResult{
		Output: &types.Output{Data: map[string]any{"secret": "s3cr3t", "out": 1}},
	}); err != nil {
		t.Fatalf("CommitTaskResultWithOutcome() error = %v", err)
	}
	requireEventType(t, state, ExecutionStreamEventNodeCommitted)

	for _, event := range state.recorded() {
		encoded, err := json.Marshal(event)
		if err != nil {
			t.Fatalf("marshal event: %v", err)
		}
		if strings.Contains(string(encoded), "s3cr3t") {
			t.Fatalf("event leaked node output: %s", encoded)
		}
	}
}

// TestEngineEventAppendFailureIsBestEffort proves an append failure never
// fails submission, lease acquisition or commit.
func TestEngineEventAppendFailureIsBestEffort(t *testing.T) {
	ctx := context.Background()
	state := &streamingFakeState{fakeState: newFakeState(), appendErr: errors.New("stream down")}
	queue := &fakeQueue{}
	eng := New(state, queue)

	id, err := eng.Submit(ctx, compileCommitProbeGraph(t), nil)
	if err != nil {
		t.Fatalf("Submit() with failing stream error = %v", err)
	}
	if err := eng.FlushOutbox(ctx, id); err != nil {
		t.Fatalf("FlushOutbox() with failing stream error = %v", err)
	}
	tasks := queue.Drain()
	if len(tasks) == 0 {
		t.Fatal("no queued task")
	}
	lease, err := eng.BuildTaskLease(ctx, tasks[0])
	if err != nil {
		t.Fatalf("BuildTaskLease() with failing stream error = %v", err)
	}
	if _, err := eng.CommitTaskResultWithOutcome(ctx, lease, TaskResult{
		Output: &types.Output{Data: map[string]any{"out": 1}},
	}); err != nil {
		t.Fatalf("CommitTaskResultWithOutcome() with failing stream error = %v", err)
	}
}

// TestEngineStreamsNodeRetried pins the retry event. scheduleRetry is the one
// path every retry decision funnels through.
func TestEngineStreamsNodeRetried(t *testing.T) {
	ctx := context.Background()
	state := &streamingFakeState{fakeState: newFakeState()}
	queue := &fakeQueue{}
	eng := New(state, queue)

	id, err := eng.Submit(ctx, compileCommitProbeGraph(t), nil)
	if err != nil {
		t.Fatalf("Submit() error = %v", err)
	}
	if err := eng.FlushOutbox(ctx, id); err != nil {
		t.Fatalf("FlushOutbox() error = %v", err)
	}
	tasks := queue.Drain()
	if len(tasks) == 0 {
		t.Fatal("no queued task")
	}
	lease, err := eng.BuildTaskLease(ctx, tasks[0])
	if err != nil {
		t.Fatalf("BuildTaskLease() error = %v", err)
	}
	scheduled, err := eng.scheduleRetry(ctx, &lease.Task, 1, &types.RetrySettings{MaxAttempts: 3, InitialInterval: 1}, lease.LeaseToken)
	if err != nil {
		t.Fatalf("scheduleRetry() error = %v", err)
	}
	if !scheduled {
		t.Fatal("scheduleRetry() = false, want true")
	}
	requireEventType(t, state, ExecutionStreamEventNodeRetried)
}

// TestEngineStreamExecutionStatusOnCancel pins the status event on the Cancel
// path, which writes its status through updateExecutionStatus rather than a
// commit.
func TestEngineStreamExecutionStatusOnCancel(t *testing.T) {
	ctx := context.Background()
	state := &streamingFakeState{fakeState: newFakeState()}
	eng := New(state, &fakeQueue{})

	id, err := eng.Submit(ctx, compileCommitProbeGraph(t), nil)
	if err != nil {
		t.Fatalf("Submit() error = %v", err)
	}
	if err := eng.Cancel(ctx, id); err != nil {
		t.Fatalf("Cancel() error = %v", err)
	}
	var canceled bool
	for _, event := range state.recorded() {
		if event.Type == ExecutionStreamEventExecutionStatus && event.Status == string(types.ExecutionStatusCanceled) {
			canceled = true
		}
	}
	if !canceled {
		t.Fatalf("events = %v, want a canceled execution.status event", state.recordedTypes())
	}
}
