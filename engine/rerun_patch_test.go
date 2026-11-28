package engine

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/xbcio/xflow/engine/graph"
	"github.com/xbcio/xflow/types"
)

// chainGraph builds start -> mid -> tail. It is the smallest shape with a
// single strict ancestor, so a patch case can name exactly one node and a
// cross-version case has exactly one recorded port to reconcile.
func chainGraph(t *testing.T, name string, start *types.NodeDef) *graph.Graph {
	t.Helper()
	startDef := types.NodeDef{Name: "start", Type: "test.echo"}
	if start != nil {
		startDef = *start
	}
	return rerunGraph(t, &types.WorkflowDef{
		Name: name,
		Nodes: []types.NodeDef{
			startDef,
			{Name: "mid", Type: "test.echo"},
			{Name: "tail", Type: "test.echo"},
		},
		Connections: types.Connections{
			"start": {"main": {Targets: []types.Connection{{Node: "mid", Input: "main"}}}},
			"mid":   {"main": {Targets: []types.Connection{{Node: "tail", Input: "main"}}}},
		},
	})
}

// TestRerunPatchSuppliesAFailedAncestor is the feature's happy path: the parent
// never produced a result for start, and the caller supplies one. The seeded
// unit must be a SUCCESS with the patched data and port, the rerun point must be
// scheduled by the resulting arrivals, and the fabricated result must be
// recorded immutably on the new snapshot.
func TestRerunPatchSuppliesAFailedAncestor(t *testing.T) {
	ctx := context.Background()
	g := chainGraph(t, "rerun-patch", nil)
	state := newFakeState()
	parent := rerunParent(t, state, g, types.ExecutionStatusFailed, map[string]rerunNode{
		"start": {status: types.NodeStatusFailed, port: "error"},
		"mid":   {status: types.NodeStatusFailed, port: "error"},
	})
	seeder := &seedRecorder{fakeState: state}
	eng := New(seeder, &fakeQueue{})

	res, err := eng.Rerun(ctx, RerunRequest{
		ExecutionID: parent,
		FromNode:    "mid",
		PatchNodeOutputs: map[string]PatchedNodeOutput{
			"start": {Port: "main", Output: map[string]any{"order_id": "o-1"}},
		},
		OverrideParams: map[string]any{"retry": true},
	})
	if err != nil {
		t.Fatalf("Rerun() error = %v", err)
	}
	req := seeder.lastRequest(t)

	resolved := resolvedNames(req.Units)
	start, ok := resolved["start"]
	if !ok {
		t.Fatalf("resolved units = %v, want the patched start", namesOf(resolved))
	}
	if start.Status != types.NodeStatusSuccess {
		t.Fatalf("patched start status = %q, want %q: a patch is a result", start.Status, types.NodeStatusSuccess)
	}
	if start.Port != "main" {
		t.Fatalf("patched start port = %q, want main", start.Port)
	}
	if start.Output["order_id"] != "o-1" {
		t.Fatalf("patched start output = %#v, want the supplied data", start.Output)
	}
	if len(start.Downstream) == 0 || start.Downstream[0].ActiveCount != 1 {
		t.Fatalf("patched start arrivals = %+v, want an active arrival at mid", start.Downstream)
	}
	if _, ok := resolved["mid"]; ok {
		t.Fatal("the rerun point was seeded: it is the unit the new execution runs")
	}

	if got, want := req.Execution.PatchedNodes, []string{"start"}; len(got) != 1 || got[0] != want[0] {
		t.Fatalf("snapshot PatchedNodes = %v, want %v", got, want)
	}
	if got, want := res.PatchedNodes, []string{"start"}; len(got) != 1 || got[0] != want[0] {
		t.Fatalf("result PatchedNodes = %v, want %v", got, want)
	}
	if req.Execution.Params["input"] != "parent" || req.Execution.Params["retry"] != true {
		t.Fatalf("seeded params = %#v, want the parent's params plus the override", req.Execution.Params)
	}

	// The parent is untouched: the fabricated result exists only on the new
	// execution, which is the reason a rerun creates rather than rewrites.
	parentSnap, err := state.GetExecution(ctx, parent)
	if err != nil {
		t.Fatalf("GetExecution(parent) error = %v", err)
	}
	if parentSnap.Status != types.ExecutionStatusFailed || len(parentSnap.PatchedNodes) != 0 {
		t.Fatalf("parent after patched rerun = status %q patches %v, want it untouched", parentSnap.Status, parentSnap.PatchedNodes)
	}
}

// TestRerunPatchRefusesWhatMayNotBeFabricated is the anti-bypass table. Each
// case names a node an operator might want to "just supply" and pins that the
// engine refuses it in code — independent of the API scope — and seeds nothing.
func TestRerunPatchRefusesWhatMayNotBeFabricated(t *testing.T) {
	ctx := context.Background()

	cases := []struct {
		name    string
		graph   func(t *testing.T) *graph.Graph
		nodes   map[string]rerunNode
		patch   string
		output  PatchedNodeOutput
		wantErr error
	}{
		{
			name: "approval",
			graph: func(t *testing.T) *graph.Graph {
				return chainGraph(t, "rerun-patch-approval", &types.NodeDef{Name: "start", Type: "xflow.approval"})
			},
			nodes:   map[string]rerunNode{"start": {status: types.NodeStatusFailed, port: "error"}},
			patch:   "start",
			output:  PatchedNodeOutput{Port: "main", Output: map[string]any{"approved": true}},
			wantErr: ErrRerunPatchForbidden,
		},
		{
			name: "wait",
			graph: func(t *testing.T) *graph.Graph {
				return chainGraph(t, "rerun-patch-wait", &types.NodeDef{Name: "start", Type: "xflow.wait"})
			},
			nodes:   map[string]rerunNode{"start": {status: types.NodeStatusFailed, port: "error"}},
			patch:   "start",
			output:  PatchedNodeOutput{Port: "main", Output: map[string]any{"ok": true}},
			wantErr: ErrRerunPatchForbidden,
		},
		{
			name: "trigger",
			graph: func(t *testing.T) *graph.Graph {
				return chainGraph(t, "rerun-patch-trigger", &types.NodeDef{
					Name: "start", Type: "xflow.trigger.webhook", Kind: types.NodeKindTrigger,
				})
			},
			nodes:   map[string]rerunNode{"start": {status: types.NodeStatusFailed, port: "error"}},
			patch:   "start",
			output:  PatchedNodeOutput{Port: "main", Output: map[string]any{"event": "forged"}},
			wantErr: ErrRerunPatchForbidden,
		},
		{
			name: "graph-private output",
			graph: func(t *testing.T) *graph.Graph {
				return chainGraph(t, "rerun-patch-private", &types.NodeDef{
					Name: "start", Type: "test.echo",
					Output: &types.NodeOutputPolicy{Private: true},
				})
			},
			nodes:   map[string]rerunNode{"start": {status: types.NodeStatusFailed, port: "error"}},
			patch:   "start",
			output:  PatchedNodeOutput{Port: "main", Output: map[string]any{"secret": "leak"}},
			wantErr: ErrRerunPatchForbidden,
		},
		{
			name:  "recorded-private output",
			graph: func(t *testing.T) *graph.Graph { return chainGraph(t, "rerun-patch-recorded-private", nil) },
			nodes: map[string]rerunNode{"start": {status: types.NodeStatusFailed, port: "error"}},
			patch: "start", output: PatchedNodeOutput{Port: "main", Output: map[string]any{"secret": "leak"}},
			wantErr: ErrRerunPatchForbidden,
		},
		{
			name:    "downstream node",
			graph:   func(t *testing.T) *graph.Graph { return chainGraph(t, "rerun-patch-downstream", nil) },
			nodes:   map[string]rerunNode{"start": {status: types.NodeStatusFailed, port: "error"}},
			patch:   "tail",
			output:  PatchedNodeOutput{Port: "main", Output: map[string]any{"v": 1}},
			wantErr: ErrRerunPatchInvalid,
		},
		{
			name:    "from node itself",
			graph:   func(t *testing.T) *graph.Graph { return chainGraph(t, "rerun-patch-from", nil) },
			nodes:   map[string]rerunNode{"start": {status: types.NodeStatusFailed, port: "error"}},
			patch:   "mid",
			output:  PatchedNodeOutput{Port: "main", Output: map[string]any{"v": 1}},
			wantErr: ErrRerunPatchInvalid,
		},
		{
			name:    "unknown node",
			graph:   func(t *testing.T) *graph.Graph { return chainGraph(t, "rerun-patch-unknown", nil) },
			nodes:   map[string]rerunNode{"start": {status: types.NodeStatusFailed, port: "error"}},
			patch:   "nope",
			output:  PatchedNodeOutput{Port: "main", Output: map[string]any{"v": 1}},
			wantErr: ErrRerunPatchInvalid,
		},
		{
			name:    "port not in graph",
			graph:   func(t *testing.T) *graph.Graph { return chainGraph(t, "rerun-patch-bad-port", nil) },
			nodes:   map[string]rerunNode{"start": {status: types.NodeStatusFailed, port: "error"}},
			patch:   "start",
			output:  PatchedNodeOutput{Port: "nope", Output: map[string]any{"v": 1}},
			wantErr: ErrRerunPortIncompatible,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			g := tc.graph(t)
			state := newFakeState()
			parent := rerunParent(t, state, g, types.ExecutionStatusFailed, tc.nodes)
			if tc.name == "recorded-private output" {
				// The parent execution recorded the marker itself (a private
				// node's output is redacted at runtime). UpsertNode's terminal
				// CAS would ignore a second write, so set it on the stored
				// snapshot directly.
				state.mu.Lock()
				state.nodes[string(parent)+"/start"].PrivateOutput = true
				state.mu.Unlock()
			}
			seeder := &seedRecorder{fakeState: state}
			eng := New(seeder, &fakeQueue{})

			_, err := eng.Rerun(ctx, RerunRequest{
				ExecutionID:      parent,
				FromNode:         "mid",
				PatchNodeOutputs: map[string]PatchedNodeOutput{tc.patch: tc.output},
			})
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Rerun(patch %q) error = %v, want %v", tc.patch, err, tc.wantErr)
			}
			if len(seeder.requests) != 0 {
				t.Fatal("a refused patch seeded an execution")
			}
		})
	}
}

// TestRerunCrossVersionTargetGraph pins the cross-version shape: the caller
// supplies a compiled target graph (the API layer resolves it from the
// registry), and the engine plans against it, stamps its identity, and refuses a
// recorded port the new definition no longer defines.
func TestRerunCrossVersionTargetGraph(t *testing.T) {
	ctx := context.Background()

	parentGraph := chainGraph(t, "rerun-cross-version", nil)
	// v2 keeps the same node names but adds a parameter, so the compiled graph
	// is a different definition with the same topology.
	v2 := rerunGraph(t, &types.WorkflowDef{
		Name:    "rerun-cross-version",
		Version: "v2",
		Nodes: []types.NodeDef{
			{Name: "start", Type: "test.echo", Parameters: map[string]any{"v": 2}},
			{Name: "mid", Type: "test.echo", Parameters: map[string]any{"v": 2}},
			{Name: "tail", Type: "test.echo", Parameters: map[string]any{"v": 2}},
		},
		Connections: types.Connections{
			"start": {"main": {Targets: []types.Connection{{Node: "mid", Input: "main"}}}},
			"mid":   {"main": {Targets: []types.Connection{{Node: "tail", Input: "main"}}}},
		},
	})

	t.Run("accepted", func(t *testing.T) {
		state := newFakeState()
		parent := rerunParent(t, state, parentGraph, types.ExecutionStatusFailed, map[string]rerunNode{
			"start": {status: types.NodeStatusSuccess, port: "main", output: map[string]any{"n": 1}},
			"mid":   {status: types.NodeStatusFailed, port: "error"},
		})
		seeder := &seedRecorder{fakeState: state}
		eng := New(seeder, &fakeQueue{})

		_, err := eng.Rerun(ctx, RerunRequest{
			ExecutionID:           parent,
			FromNode:              "mid",
			TargetGraph:           v2,
			TargetWorkflowVersion: "v2",
			TargetDefinitionHash:  "runtime-sha256:v2",
		})
		if err != nil {
			t.Fatalf("Rerun(cross-version) error = %v", err)
		}
		req := seeder.lastRequest(t)
		if req.Execution.Graph != v2 {
			t.Fatal("seeded graph is not the target graph: the new execution must run the version the caller named")
		}
		if req.Execution.WorkflowVersion != "v2" {
			t.Fatalf("seeded workflow version = %q, want v2", req.Execution.WorkflowVersion)
		}
		if req.Execution.DefinitionHash != "runtime-sha256:v2" {
			t.Fatalf("seeded definition hash = %q, want runtime-sha256:v2", req.Execution.DefinitionHash)
		}
	})

	t.Run("recorded port no longer exists", func(t *testing.T) {
		// The new definition routes start through a renamed port, so the
		// parent's recorded "main" cannot carry the copied result.
		renamed := rerunGraph(t, &types.WorkflowDef{
			Name:    "rerun-cross-version",
			Version: "v3",
			Nodes: []types.NodeDef{
				{Name: "start", Type: "test.echo"},
				{Name: "mid", Type: "test.echo"},
				{Name: "tail", Type: "test.echo"},
			},
			Connections: types.Connections{
				"start": {"alt": {Targets: []types.Connection{{Node: "mid", Input: "main"}}}},
				"mid":   {"main": {Targets: []types.Connection{{Node: "tail", Input: "main"}}}},
			},
		})
		state := newFakeState()
		parent := rerunParent(t, state, parentGraph, types.ExecutionStatusFailed, map[string]rerunNode{
			"start": {status: types.NodeStatusSuccess, port: "main", output: map[string]any{"n": 1}},
			"mid":   {status: types.NodeStatusFailed, port: "error"},
		})
		seeder := &seedRecorder{fakeState: state}
		eng := New(seeder, &fakeQueue{})

		_, err := eng.Rerun(ctx, RerunRequest{
			ExecutionID:           parent,
			FromNode:              "mid",
			TargetGraph:           renamed,
			TargetWorkflowVersion: "v3",
			TargetDefinitionHash:  "runtime-sha256:v3",
		})
		if !errors.Is(err, ErrRerunPortIncompatible) {
			t.Fatalf("Rerun(port mismatch) error = %v, want %v", err, ErrRerunPortIncompatible)
		}
		if len(seeder.requests) != 0 {
			t.Fatal("a refused cross-version rerun seeded an execution")
		}

		// An explicit patch supplies the new port, so the same rerun is
		// recoverable without touching the parent.
		_, err = eng.Rerun(ctx, RerunRequest{
			ExecutionID:           parent,
			FromNode:              "mid",
			TargetGraph:           renamed,
			TargetWorkflowVersion: "v3",
			TargetDefinitionHash:  "runtime-sha256:v3",
			PatchNodeOutputs: map[string]PatchedNodeOutput{
				"start": {Port: "alt", Output: map[string]any{"n": 1}},
			},
		})
		if err != nil {
			t.Fatalf("Rerun(port mismatch, patched) error = %v", err)
		}
	})
}

// fingerprintClaimStore is a stateful first-writer-wins claim store over the
// fake state. The recorder in idempotency_submit_test.go answers a fixed state;
// a conflict case needs the second request to see the first one's fingerprint.
type fingerprintClaimStore struct {
	*seedRecorder
	mu    sync.Mutex
	byID  map[string]IdempotencyFingerprint
	token map[string]string
}

func (s *fingerprintClaimStore) ClaimIdempotency(_ context.Context, req IdempotencyClaimRequest) (IdempotencyClaim, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.byID == nil {
		s.byID = map[string]IdempotencyFingerprint{}
		s.token = map[string]string{}
	}
	key := string(req.ExecutionID)
	existing, ok := s.byID[key]
	switch {
	case !ok:
		s.byID[key] = req.Fingerprint
		s.token[key] = req.Token
		return IdempotencyClaim{State: IdempotencyClaimAccepted}, nil
	case existing == req.Fingerprint:
		return IdempotencyClaim{State: IdempotencyClaimDuplicate}, nil
	default:
		return IdempotencyClaim{State: IdempotencyClaimConflict}, nil
	}
}

func (s *fingerprintClaimStore) ConfirmIdempotency(_ context.Context, _ types.ExecutionID, _ string) error {
	return nil
}

func (s *fingerprintClaimStore) ReleaseIdempotency(_ context.Context, _ types.ExecutionID, _ string) error {
	return nil
}

// TestRerunIdempotencyConflictOnDifferentPatches pins that a reused key with a
// different request is a conflict, not a replay: patches and overrides change
// what the rerun does, so returning the first execution would hand the caller a
// result it did not ask for. The same key with the same request stays a
// duplicate.
func TestRerunIdempotencyConflictOnDifferentPatches(t *testing.T) {
	ctx := context.Background()
	g := chainGraph(t, "rerun-patch-idem", nil)
	base := newFakeState()
	parent := rerunParent(t, base, g, types.ExecutionStatusFailed, map[string]rerunNode{
		"start": {status: types.NodeStatusFailed, port: "error"},
	})
	state := &fingerprintClaimStore{seedRecorder: &seedRecorder{fakeState: base}}
	eng := New(state, &fakeQueue{})

	first := RerunRequest{
		ExecutionID: parent, FromNode: "mid", IdempotencyKey: "rerun-patch-1",
		PatchNodeOutputs: map[string]PatchedNodeOutput{
			"start": {Port: "main", Output: map[string]any{"n": 1}},
		},
	}
	if _, err := eng.Rerun(ctx, first); err != nil {
		t.Fatalf("first Rerun() error = %v", err)
	}

	// Same key, same request: a duplicate, not a new execution.
	again, err := eng.Rerun(ctx, first)
	if err != nil {
		t.Fatalf("replayed Rerun() error = %v", err)
	}
	if !again.Duplicate {
		t.Fatalf("replayed Rerun() = %+v, want Duplicate", again)
	}

	// Same key, different patch: a conflict.
	second := first
	second.PatchNodeOutputs = map[string]PatchedNodeOutput{
		"start": {Port: "main", Output: map[string]any{"n": 2}},
	}
	if _, err := eng.Rerun(ctx, second); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("Rerun(different patch) error = %v, want %v", err, ErrIdempotencyConflict)
	}

	// Same key, different overrides: also a conflict.
	third := first
	third.OverrideParams = map[string]any{"retry": true}
	if _, err := eng.Rerun(ctx, third); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("Rerun(different overrides) error = %v, want %v", err, ErrIdempotencyConflict)
	}

	// Same key, different target version: also a conflict.
	fourth := first
	fourth.TargetGraph = g
	fourth.TargetWorkflowVersion = "v2"
	fourth.TargetDefinitionHash = "runtime-sha256:v2"
	if _, err := eng.Rerun(ctx, fourth); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("Rerun(different version) error = %v, want %v", err, ErrIdempotencyConflict)
	}
}
