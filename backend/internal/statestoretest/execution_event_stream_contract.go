package statestoretest

import (
	"context"
	"testing"
	"time"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/engine/graph"
	"github.com/xbcio/xflow/types"
)

// ExecutionEventStreamBackend is one backend's execution event stream plus the
// execution store used to create the fixture execution and drive status
// transitions. Both real backends satisfy it with the same concrete value.
type ExecutionEventStreamBackend struct {
	Store    engine.StateStore
	Streamer engine.ExecutionEventStreamer
}

const executionEventStreamTailCap = 200

// RunExecutionEventStreamContract is the shared contract for
// engine.ExecutionEventStreamer. It pins the behaviours GET
// /v1/executions/{id}/events depends on for BOTH backends:
//
//   - an initial replay from the oldest retained event;
//   - live tailing of events appended after the stream opened;
//   - Last-Event-ID resume strictly after the named event, with no duplicate;
//   - a clean channel close once the terminal execution event is delivered;
//   - the bounded tail (MAXLEN ~ 200 / ring cap).
func RunExecutionEventStreamContract(t *testing.T, manifest *Manifest, open func(t *testing.T) ExecutionEventStreamBackend) {
	t.Helper()
	if manifest == nil {
		t.Fatal("statestoretest: nil capability manifest")
	}
	if !manifest.SkipUnlessDeclared(t, CapabilityExecutionEventStreamer) {
		return
	}

	t.Run("initial replay", func(t *testing.T) {
		b := open(t)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		id := createExecutionEventFixture(t, ctx, b.Store)

		want := appendNodeEvents(t, ctx, b.Streamer, id, 3)
		got := collectEvents(t, ctx, mustStream(t, ctx, b.Streamer, id, ""), len(want))
		assertEventIDs(t, got, want)
	})

	t.Run("live tail", func(t *testing.T) {
		b := open(t)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		id := createExecutionEventFixture(t, ctx, b.Store)

		ch := mustStream(t, ctx, b.Streamer, id, "")
		want := appendNodeEvents(t, ctx, b.Streamer, id, 2)
		got := collectEvents(t, ctx, ch, len(want))
		assertEventIDs(t, got, want)
	})

	t.Run("Last-Event-ID replay has no duplicate", func(t *testing.T) {
		b := open(t)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		id := createExecutionEventFixture(t, ctx, b.Store)

		appended := appendNodeEvents(t, ctx, b.Streamer, id, 4)
		ch := mustStream(t, ctx, b.Streamer, id, appended[1].ID)
		got := collectEvents(t, ctx, ch, 2)
		assertEventIDs(t, got, appended[2:])
		for _, event := range got {
			if event.ID == appended[1].ID {
				t.Fatalf("resume after %q replayed the same event", appended[1].ID)
			}
		}
	})

	t.Run("terminal event closes the stream", func(t *testing.T) {
		b := open(t)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		id := createExecutionEventFixture(t, ctx, b.Store)

		before := appendNodeEvents(t, ctx, b.Streamer, id, 1)
		terminalID, err := b.Streamer.AppendExecutionEvent(ctx, engine.ExecutionStreamEvent{
			Type:        engine.ExecutionStreamEventExecutionStatus,
			ExecutionID: id,
			Status:      string(types.ExecutionStatusSuccess),
		})
		if err != nil {
			t.Fatalf("AppendExecutionEvent(terminal) error = %v", err)
		}

		ch := mustStream(t, ctx, b.Streamer, id, "")
		got := collectUntilClosed(t, ctx, ch, 2)
		if len(got) != 2 {
			t.Fatalf("collected %d events before close, want 2", len(got))
		}
		assertEventIDs(t, got, append(before, engine.ExecutionStreamEvent{ID: terminalID}))
		if !got[len(got)-1].IsTerminalExecution() {
			t.Fatalf("last event = %+v, want a terminal execution.status event", got[len(got)-1])
		}
	})

	t.Run("bounded tail", func(t *testing.T) {
		b := open(t)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		id := createExecutionEventFixture(t, ctx, b.Store)

		appended := appendNodeEvents(t, ctx, b.Streamer, id, executionEventStreamTailCap+50)
		ch := mustStream(t, ctx, b.Streamer, id, "")
		got := collectAvailable(t, ctx, ch, 300*time.Millisecond)
		if len(got) > executionEventStreamTailCap {
			t.Fatalf("retained %d events, want at most %d (MAXLEN/ring cap)", len(got), executionEventStreamTailCap)
		}
		if len(got) == 0 {
			t.Fatal("retained no events")
		}
		if got[len(got)-1].ID != appended[len(appended)-1].ID {
			t.Fatalf("newest retained event = %q, want %q", got[len(got)-1].ID, appended[len(appended)-1].ID)
		}
		if got[0].ID == appended[0].ID {
			t.Fatalf("oldest event %q is still retained; the log is not bounded", appended[0].ID)
		}
	})
}

func createExecutionEventFixture(t *testing.T, ctx context.Context, state engine.StateStore) types.ExecutionID {
	t.Helper()
	g, err := graph.Compile(&types.WorkflowDef{
		Name:  "event-stream-contract",
		Nodes: []types.NodeDef{{Name: "start", Type: "test.echo"}},
	})
	if err != nil {
		t.Fatalf("compile fixture graph: %v", err)
	}
	id := types.ExecutionID("exec-event-stream-" + t.Name())
	if err := state.CreateExecution(ctx, &engine.ExecutionSnapshot{
		ID:     id,
		Status: types.ExecutionStatusRunning,
		Graph:  g,
	}); err != nil {
		t.Fatalf("CreateExecution() error = %v", err)
	}
	return id
}

func appendNodeEvents(t *testing.T, ctx context.Context, streamer engine.ExecutionEventStreamer, id types.ExecutionID, count int) []engine.ExecutionStreamEvent {
	t.Helper()
	events := make([]engine.ExecutionStreamEvent, 0, count)
	for i := 0; i < count; i++ {
		events = append(events, engine.ExecutionStreamEvent{
			Type:        engine.ExecutionStreamEventNodeClaimed,
			ExecutionID: id,
			Node:        "start",
			Status:      string(types.NodeStatusRunning),
			Attempt:     i + 1,
			Timestamp:   time.Now().UTC(),
		})
	}
	appended := make([]engine.ExecutionStreamEvent, 0, count)
	for i := range events {
		streamID, err := streamer.AppendExecutionEvent(ctx, events[i])
		if err != nil {
			t.Fatalf("AppendExecutionEvent(%d) error = %v", i, err)
		}
		event := events[i]
		event.ID = streamID
		appended = append(appended, event)
	}
	return appended
}

func mustStream(t *testing.T, ctx context.Context, streamer engine.ExecutionEventStreamer, id types.ExecutionID, lastEventID string) <-chan engine.ExecutionStreamEvent {
	t.Helper()
	ch, err := streamer.StreamExecutionEvents(ctx, id, lastEventID)
	if err != nil {
		t.Fatalf("StreamExecutionEvents() error = %v", err)
	}
	return ch
}

func collectEvents(t *testing.T, ctx context.Context, ch <-chan engine.ExecutionStreamEvent, want int) []engine.ExecutionStreamEvent {
	t.Helper()
	got := make([]engine.ExecutionStreamEvent, 0, want)
	deadline := time.After(3 * time.Second)
	for len(got) < want {
		select {
		case event, ok := <-ch:
			if !ok {
				t.Fatalf("stream closed after %d events, want %d", len(got), want)
			}
			got = append(got, event)
		case <-deadline:
			t.Fatalf("timed out after %d events, want %d", len(got), want)
		case <-ctx.Done():
			t.Fatalf("context ended after %d events, want %d", len(got), want)
		}
	}
	return got
}

func collectUntilClosed(t *testing.T, ctx context.Context, ch <-chan engine.ExecutionStreamEvent, limit int) []engine.ExecutionStreamEvent {
	t.Helper()
	got := make([]engine.ExecutionStreamEvent, 0, limit)
	deadline := time.After(3 * time.Second)
	for {
		select {
		case event, ok := <-ch:
			if !ok {
				return got
			}
			got = append(got, event)
			if len(got) > limit {
				t.Fatalf("stream sent %d events without closing, limit %d", len(got), limit)
			}
		case <-deadline:
			t.Fatalf("stream did not close after %d events", len(got))
		case <-ctx.Done():
			t.Fatalf("context ended before the stream closed")
		}
	}
}

func collectAvailable(t *testing.T, ctx context.Context, ch <-chan engine.ExecutionStreamEvent, idle time.Duration) []engine.ExecutionStreamEvent {
	t.Helper()
	got := make([]engine.ExecutionStreamEvent, 0, executionEventStreamTailCap)
	timer := time.NewTimer(idle)
	defer timer.Stop()
	for {
		select {
		case event, ok := <-ch:
			if !ok {
				return got
			}
			got = append(got, event)
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(idle)
		case <-timer.C:
			return got
		case <-ctx.Done():
			return got
		}
	}
}

func assertEventIDs(t *testing.T, got, want []engine.ExecutionStreamEvent) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d events, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].ID == "" {
			t.Fatalf("event %d has an empty stream id", i)
		}
		if got[i].ID != want[i].ID {
			t.Fatalf("event %d id = %q, want %q", i, got[i].ID, want[i].ID)
		}
	}
}
