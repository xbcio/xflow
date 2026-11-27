package engine

import (
	"context"
	"errors"
	"testing"

	"github.com/xbcio/xflow/engine/graph"
	"github.com/xbcio/xflow/types"
)

// idemFakeState adds the durable + idempotent signal capabilities to the
// package's fakeState so the engine's keyed path (not just the legacy path)
// can be exercised here.
type idemFakeState struct {
	*fakeState
	claims map[string]idemFakeClaim
}

type idemFakeClaim struct {
	fingerprint string
	outcome     SignalOutcome
}

func (f *idemFakeState) PeekResumeTarget(context.Context, types.ExecutionID, string) (string, error) {
	return "", nil
}

func (f *idemFakeState) DeliverSignalWithOutbox(ctx context.Context, id types.ExecutionID, name string, data map[string]any, _ ResumeIntent) (string, *types.SignalPayload, bool, error) {
	_, _, err := f.DeliverSignal(ctx, id, name, data)
	return "", nil, false, err
}

func (f *idemFakeState) DeliverSignalWithOutboxIdempotent(ctx context.Context, id types.ExecutionID, name string, data map[string]any, _ ResumeIntent, key string) (SignalDelivery, error) {
	claimKey := string(id) + "/" + key
	fingerprint := SignalIdempotencyFingerprint(name, data)
	if claim, ok := f.claims[claimKey]; ok {
		if claim.fingerprint != fingerprint {
			return SignalDelivery{}, ErrSignalIdempotencyConflict
		}
		return SignalDelivery{Outcome: claim.outcome, Duplicate: true}, nil
	}
	if _, _, err := f.DeliverSignal(ctx, id, name, data); err != nil {
		return SignalDelivery{}, err
	}
	f.claims[claimKey] = idemFakeClaim{fingerprint: fingerprint, outcome: SignalOutcomeBuffered}
	return SignalDelivery{Outcome: SignalOutcomeBuffered}, nil
}

func TestDeliverSignalIdempotency(t *testing.T) {
	g, err := graph.Compile(&types.WorkflowDef{
		Name:  "signal-idempotency",
		Nodes: []types.NodeDef{{Name: "wait", Type: "test.suspend"}},
	})
	if err != nil {
		t.Fatalf("Compile() error = %v", err)
	}
	state := &idemFakeState{fakeState: newFakeState(), claims: make(map[string]idemFakeClaim)}
	eng := newTestEngine(t, state, &fakeQueue{}, &fakeRegistry{})
	ctx := context.Background()
	id, err := eng.Submit(ctx, g, nil)
	if err != nil {
		t.Fatalf("Submit() error = %v", err)
	}

	first, err := eng.DeliverSignalResultWithOptions(ctx, id, "approval", map[string]any{"by": "alice"},
		SignalWithIdempotency("key-1"))
	if err != nil {
		t.Fatalf("first delivery error = %v", err)
	}
	if first.Outcome != SignalOutcomeBuffered || first.Duplicate {
		t.Fatalf("first delivery = %+v, want buffered/not-duplicate", first)
	}

	replay, err := eng.DeliverSignalResultWithOptions(ctx, id, "approval", map[string]any{"by": "alice"},
		SignalWithIdempotency("key-1"))
	if err != nil {
		t.Fatalf("replay error = %v", err)
	}
	if !replay.Duplicate || replay.Outcome != SignalOutcomeBuffered {
		t.Fatalf("replay = %+v, want cached buffered/duplicate", replay)
	}

	if _, err := eng.DeliverSignalResultWithOptions(ctx, id, "approval", map[string]any{"by": "mallory"},
		SignalWithIdempotency("key-1")); !errors.Is(err, ErrSignalIdempotencyConflict) {
		t.Fatalf("different payload error = %v, want ErrSignalIdempotencyConflict", err)
	}

	// The context carrier is the path the HTTP handler uses.
	keyedCtx := WithSignalIdempotencyKey(ctx, "key-2")
	if _, err := eng.DeliverSignalResult(keyedCtx, id, "approval", map[string]any{"by": "alice"}); err != nil {
		t.Fatalf("context-key delivery error = %v", err)
	}
}

func TestDeliverSignalIdempotencyUnsupportedWithoutCapability(t *testing.T) {
	g, err := graph.Compile(&types.WorkflowDef{
		Name:  "signal-idempotency-unsupported",
		Nodes: []types.NodeDef{{Name: "wait", Type: "test.suspend"}},
	})
	if err != nil {
		t.Fatalf("Compile() error = %v", err)
	}
	// fakeState alone has no durable delivery, so a keyed signal must fail
	// closed rather than silently dropping the key.
	state := newFakeState()
	eng := newTestEngine(t, state, &fakeQueue{}, &fakeRegistry{})
	id, err := eng.Submit(context.Background(), g, nil)
	if err != nil {
		t.Fatalf("Submit() error = %v", err)
	}
	_, err = eng.DeliverSignalResultWithOptions(context.Background(), id, "approval", nil,
		SignalWithIdempotency("key-1"))
	if !errors.Is(err, ErrIdempotencyUnsupported) {
		t.Fatalf("keyed signal on incapable store error = %v, want ErrIdempotencyUnsupported", err)
	}
}
