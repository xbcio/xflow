package local

import (
	"context"
	"errors"
	"testing"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/types"
)

func TestMemorySignalIdempotency(t *testing.T) {
	ctx := context.Background()
	state := newMemoryState()
	id := types.ExecutionID("signal-idem")
	if err := state.CreateExecution(ctx, &engine.ExecutionSnapshot{
		ID: id, Status: types.ExecutionStatusRunning,
	}); err != nil {
		t.Fatalf("CreateExecution() error = %v", err)
	}

	first, err := state.DeliverSignalWithOutboxIdempotent(ctx, id, "approval",
		map[string]any{"by": "alice"}, engine.ResumeIntent{}, "key-1")
	if err != nil {
		t.Fatalf("first delivery error = %v", err)
	}
	if first.Outcome != engine.SignalOutcomeBuffered || first.Duplicate {
		t.Fatalf("first delivery = %+v, want buffered/not-duplicate", first)
	}

	replay, err := state.DeliverSignalWithOutboxIdempotent(ctx, id, "approval",
		map[string]any{"by": "alice"}, engine.ResumeIntent{}, "key-1")
	if err != nil {
		t.Fatalf("replay error = %v", err)
	}
	if !replay.Duplicate || replay.Outcome != engine.SignalOutcomeBuffered {
		t.Fatalf("replay = %+v, want cached buffered/duplicate", replay)
	}

	_, err = state.DeliverSignalWithOutboxIdempotent(ctx, id, "approval",
		map[string]any{"by": "mallory"}, engine.ResumeIntent{}, "key-1")
	if !errors.Is(err, engine.ErrSignalIdempotencyConflict) {
		t.Fatalf("different payload error = %v, want ErrSignalIdempotencyConflict", err)
	}

	_, err = state.DeliverSignalWithOutboxIdempotent(ctx, id, "other",
		map[string]any{"by": "alice"}, engine.ResumeIntent{}, "key-1")
	if !errors.Is(err, engine.ErrSignalIdempotencyConflict) {
		t.Fatalf("different name error = %v, want ErrSignalIdempotencyConflict", err)
	}

	// A distinct key is a distinct signal.
	other, err := state.DeliverSignalWithOutboxIdempotent(ctx, id, "approval",
		map[string]any{"by": "bob"}, engine.ResumeIntent{}, "key-2")
	if err != nil {
		t.Fatalf("second key error = %v", err)
	}
	if other.Duplicate {
		t.Fatalf("second key = %+v, want not-duplicate", other)
	}
}

func TestMemorySignalIdempotencyInactiveExecution(t *testing.T) {
	ctx := context.Background()
	state := newMemoryState()
	id := types.ExecutionID("signal-idem-inactive")
	if err := state.CreateExecution(ctx, &engine.ExecutionSnapshot{
		ID: id, Status: types.ExecutionStatusSuccess,
	}); err != nil {
		t.Fatalf("CreateExecution() error = %v", err)
	}
	got, err := state.DeliverSignalWithOutboxIdempotent(ctx, id, "approval", nil, engine.ResumeIntent{}, "key")
	if err != nil {
		t.Fatalf("delivery error = %v", err)
	}
	if got.Outcome != engine.SignalOutcomeInactive {
		t.Fatalf("outcome = %q, want inactive", got.Outcome)
	}
}
