package rstate

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/engine/graph"
	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/types"
)

func signalIdemGraph(t *testing.T) *graph.Graph {
	t.Helper()
	g, err := graph.Compile(&types.WorkflowDef{
		Name:  "signal-idempotency",
		Nodes: []types.NodeDef{{Name: "start", Type: "test.echo"}},
	})
	if err != nil {
		t.Fatalf("Compile() error = %v", err)
	}
	return g
}

func TestRedisSignalIdempotency(t *testing.T) {
	state, srv, rdb := newTestRedisState(t)
	ctx := context.Background()
	id := types.ExecutionID("signal-idem")
	g := signalIdemGraph(t)
	if err := state.CreateExecution(ctx, &engine.ExecutionSnapshot{
		ID: id, Status: types.ExecutionStatusRunning, Graph: g,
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

	key := signalIdemKey(namespace.Default, id, "key-1")
	if _, err := rdb.Get(ctx, key).Result(); err != nil {
		t.Fatalf("signal idempotency key %q was not written: %v", key, err)
	}
	if ttl := srv.TTL(key); ttl <= 0 || ttl > time.Minute+time.Second {
		t.Fatalf("signal idempotency key TTL = %v, want about the execution TTL", ttl)
	}
	if member, err := rdb.SIsMember(ctx, signalIdemIndexKey(namespace.Default, id), key).Result(); err != nil || !member {
		t.Fatalf("signal idempotency index member = %v err=%v, want true", member, err)
	}

	replay, err := state.DeliverSignalWithOutboxIdempotent(ctx, id, "approval",
		map[string]any{"by": "alice"}, engine.ResumeIntent{}, "key-1")
	if err != nil {
		t.Fatalf("replay error = %v", err)
	}
	if !replay.Duplicate || replay.Outcome != engine.SignalOutcomeBuffered {
		t.Fatalf("replay = %+v, want cached buffered/duplicate", replay)
	}

	if _, err := state.DeliverSignalWithOutboxIdempotent(ctx, id, "approval",
		map[string]any{"by": "mallory"}, engine.ResumeIntent{}, "key-1"); !errors.Is(err, engine.ErrSignalIdempotencyConflict) {
		t.Fatalf("different payload error = %v, want ErrSignalIdempotencyConflict", err)
	}
	if _, err := state.DeliverSignalWithOutboxIdempotent(ctx, id, "other",
		map[string]any{"by": "alice"}, engine.ResumeIntent{}, "key-1"); !errors.Is(err, engine.ErrSignalIdempotencyConflict) {
		t.Fatalf("different name error = %v, want ErrSignalIdempotencyConflict", err)
	}

	// A distinct key starts its own claim.
	other, err := state.DeliverSignalWithOutboxIdempotent(ctx, id, "approval",
		map[string]any{"by": "bob"}, engine.ResumeIntent{}, "key-2")
	if err != nil {
		t.Fatalf("second key error = %v", err)
	}
	if other.Duplicate {
		t.Fatalf("second key = %+v, want not-duplicate", other)
	}

	// Rollback must remove the dynamic keys through the index.
	state.cleanupCreatedExecution(ctx, &engine.ExecutionSnapshot{ID: id, Graph: g})
	for _, k := range []string{
		signalIdemKey(namespace.Default, id, "key-1"),
		signalIdemKey(namespace.Default, id, "key-2"),
		signalIdemIndexKey(namespace.Default, id),
	} {
		if srv.Exists(k) {
			t.Errorf("cleanupCreatedExecution left %q", k)
		}
	}
}

func TestRedisSignalIdempotencyInactiveExecution(t *testing.T) {
	state, _, _ := newTestRedisState(t)
	ctx := context.Background()
	id := types.ExecutionID("signal-idem-inactive")
	g := signalIdemGraph(t)
	if err := state.CreateExecution(ctx, &engine.ExecutionSnapshot{
		ID: id, Status: types.ExecutionStatusSuccess, Graph: g,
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
