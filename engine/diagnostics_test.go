package engine

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/xbcio/xflow/engine/graph"
	"github.com/xbcio/xflow/types"
)

type diagnosticTestState struct {
	*fakeState
	mu      sync.Mutex
	inputs  map[string]map[string]any
	history map[string][]NodeAttemptSummary
}

func newDiagnosticTestState() *diagnosticTestState {
	return &diagnosticTestState{
		fakeState: newFakeState(),
		inputs:    make(map[string]map[string]any),
		history:   make(map[string][]NodeAttemptSummary),
	}
}

func (s *diagnosticTestState) SaveNodeInput(_ context.Context, id types.ExecutionID, name string, input map[string]any) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.inputs[string(id)+"/"+name] = SanitizeResolvedInput(input)
	return nil
}

func (s *diagnosticTestState) AppendNodeAttempt(_ context.Context, id types.ExecutionID, name string, attempt NodeAttemptSummary) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := string(id) + "/" + name
	s.history[key] = CapNodeAttemptHistory(append(s.history[key], attempt))
	return nil
}

func (s *diagnosticTestState) GetNodeInput(_ context.Context, id types.ExecutionID, name string) (map[string]any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.inputs[string(id)+"/"+name], nil
}

func (s *diagnosticTestState) GetNodeAttemptHistory(_ context.Context, id types.ExecutionID, name string) ([]NodeAttemptSummary, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.history[string(id)+"/"+name], nil
}

func compileDiagnosticGraph(t *testing.T) *graph.Graph {
	t.Helper()
	g, err := graph.Compile(&types.WorkflowDef{
		Name: "diagnostics",
		Nodes: []types.NodeDef{
			{Name: "secret", Type: "test.echo", Output: &types.NodeOutputPolicy{Private: true}},
			{Name: "public", Type: "test.echo"},
			{Name: "downstream", Type: "test.echo"},
		},
		Connections: types.Connections{
			// public is a root (no private ancestor); downstream has BOTH a
			// parent and a private ancestor, which is the fail-closed case.
			"secret": {"main": {Targets: []types.Connection{{Node: "downstream", Input: "main"}}}},
			"public": {"main": {Targets: []types.Connection{{Node: "downstream", Input: "main"}}}},
		},
	})
	if err != nil {
		t.Fatalf("Compile() error = %v", err)
	}
	return g
}

func TestSanitizeResolvedInputScrubsSecretsAndURLQueries(t *testing.T) {
	input := map[string]any{
		"rawURL":        "https://user:pass@example.com/call?api_key=secret&x=1#frag",
		"headers":       map[string]any{"Authorization": "Bearer x"},
		"apiKey":        "x",
		"client_secret": "x",
		"nested":        map[string]any{"password": "x", "plain": "https://example.com/path?token=x"},
		"plain":         "kept",
		"list":          []any{"https://example.com/a?token=x", "text"},
	}
	clean := SanitizeResolvedInput(input)
	encoded, err := json.Marshal(clean)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	for _, secret := range []string{"user:pass", "api_key", "secret", "Authorization", "password"} {
		if strings.Contains(string(encoded), secret) {
			t.Errorf("sanitized input still contains %q: %s", secret, encoded)
		}
	}
	if clean["plain"] != "kept" {
		t.Errorf("plain = %v, want kept", clean["plain"])
	}
	if _, ok := input["headers"]; !ok {
		t.Error("SanitizeResolvedInput mutated its input")
	}
}

func TestBoundResolvedInputReplacesOversizePayload(t *testing.T) {
	input := map[string]any{"blob": strings.Repeat("x", MaxDiagnosticSnapshotBytes+1)}
	bounded := BoundResolvedInput(input)
	if truncated, _ := bounded["_truncated"].(bool); !truncated {
		t.Fatalf("BoundResolvedInput = %v, want truncation summary", bounded)
	}
	if _, ok := bounded["blob"]; ok {
		t.Error("oversize payload kept its original field")
	}
}

func TestCapNodeAttemptHistoryKeepsNewestFive(t *testing.T) {
	var history []NodeAttemptSummary
	for i := 1; i <= 9; i++ {
		history = append(history, NodeAttemptSummary{Attempt: i, Status: types.NodeStatusFailed})
	}
	capped := CapNodeAttemptHistory(history)
	if len(capped) != MaxDiagnosticAttempts {
		t.Fatalf("len = %d, want %d", len(capped), MaxDiagnosticAttempts)
	}
	if capped[0].Attempt != 5 || capped[len(capped)-1].Attempt != 9 {
		t.Errorf("attempts = %d..%d, want 5..9", capped[0].Attempt, capped[len(capped)-1].Attempt)
	}
}

func TestInspectWithOptionsProjectsDiagnosticsOnlyWhenAsked(t *testing.T) {
	ctx := context.Background()
	state := newDiagnosticTestState()
	eng := New(state, &fakeQueue{}, WithDiagnosticSnapshots(true))
	g := compileDiagnosticGraph(t)
	id := types.ExecutionID("exec-diagnostics")
	if err := state.CreateExecution(ctx, &ExecutionSnapshot{ID: id, Graph: g, Status: types.ExecutionStatusSuccess}); err != nil {
		t.Fatalf("CreateExecution: %v", err)
	}
	for _, name := range []string{"secret", "public", "downstream"} {
		if err := state.UpsertNode(ctx, &NodeSnapshot{ExecutionID: id, Name: name, Status: types.NodeStatusSuccess}); err != nil {
			t.Fatalf("UpsertNode(%s): %v", name, err)
		}
		if err := state.SaveNodeInput(ctx, id, name, map[string]any{"value": name}); err != nil {
			t.Fatalf("SaveNodeInput(%s): %v", name, err)
		}
		if err := state.AppendNodeAttempt(ctx, id, name, NodeAttemptSummary{Attempt: 1, Status: types.NodeStatusSuccess}); err != nil {
			t.Fatalf("AppendNodeAttempt(%s): %v", name, err)
		}
	}

	defaultDetail, err := eng.Inspect(ctx, id)
	if err != nil {
		t.Fatalf("Inspect: %v", err)
	}
	for _, node := range defaultDetail.Nodes {
		if node.ResolvedInput != nil || node.AttemptHistory != nil {
			t.Errorf("default Inspect projected diagnostics for %q", node.Name)
		}
	}

	onlyPublic, err := eng.InspectWithOptions(ctx, id, InspectOptions{
		IncludeInputs: true, IncludeHistory: true, Nodes: []string{"public"},
	})
	if err != nil {
		t.Fatalf("InspectWithOptions(public): %v", err)
	}
	if len(onlyPublic.Nodes) != 1 {
		t.Fatalf("nodes = %d, want 1", len(onlyPublic.Nodes))
	}
	if onlyPublic.Nodes[0].ResolvedInput == nil {
		t.Error("public node ResolvedInput = nil, want the saved input")
	}
	if len(onlyPublic.Nodes[0].AttemptHistory) != 1 {
		t.Errorf("public node history = %v, want 1 entry", onlyPublic.Nodes[0].AttemptHistory)
	}

	downstream, err := eng.InspectWithOptions(ctx, id, InspectOptions{
		IncludeInputs: true, IncludeHistory: true, Nodes: []string{"downstream"},
	})
	if err != nil {
		t.Fatalf("InspectWithOptions(downstream): %v", err)
	}
	if downstream.Nodes[0].ResolvedInput != nil {
		t.Error("downstream ResolvedInput = non-nil, want fail-closed hide (private ancestor)")
	}

	secret, err := eng.InspectWithOptions(ctx, id, InspectOptions{
		IncludeInputs: true, IncludeHistory: true, Nodes: []string{"secret"},
	})
	if err != nil {
		t.Fatalf("InspectWithOptions(secret): %v", err)
	}
	if secret.Nodes[0].ResolvedInput != nil || secret.Nodes[0].AttemptHistory != nil {
		t.Error("private node projected diagnostics, want none")
	}
}

func TestInspectWithOptionsDisabledEngineProjectsNothing(t *testing.T) {
	ctx := context.Background()
	state := newDiagnosticTestState()
	eng := New(state, &fakeQueue{}) // default OFF
	g := compileDiagnosticGraph(t)
	id := types.ExecutionID("exec-diagnostics-off")
	if err := state.CreateExecution(ctx, &ExecutionSnapshot{ID: id, Graph: g, Status: types.ExecutionStatusSuccess}); err != nil {
		t.Fatalf("CreateExecution: %v", err)
	}
	if err := state.UpsertNode(ctx, &NodeSnapshot{ExecutionID: id, Name: "public", Status: types.NodeStatusSuccess}); err != nil {
		t.Fatalf("UpsertNode: %v", err)
	}
	if err := state.SaveNodeInput(ctx, id, "public", map[string]any{"value": "x"}); err != nil {
		t.Fatalf("SaveNodeInput: %v", err)
	}
	detail, err := eng.InspectWithOptions(ctx, id, InspectOptions{IncludeInputs: true, IncludeHistory: true})
	if err != nil {
		t.Fatalf("InspectWithOptions: %v", err)
	}
	for _, node := range detail.Nodes {
		if node.ResolvedInput != nil || node.AttemptHistory != nil {
			t.Errorf("disabled engine projected diagnostics for %q", node.Name)
		}
	}
}

func TestDiagnosticCaptureUsesResolvedParams(t *testing.T) {
	ctx := context.Background()
	state := newDiagnosticTestState()
	eng := New(state, &fakeQueue{}, WithDiagnosticSnapshots(true))
	g := compileDiagnosticGraph(t)
	id := types.ExecutionID("exec-diagnostics-capture")
	if err := state.CreateExecution(ctx, &ExecutionSnapshot{ID: id, Graph: g, Status: types.ExecutionStatusRunning}); err != nil {
		t.Fatalf("CreateExecution: %v", err)
	}
	eng.captureDiagnosticInput(ctx, &Task{ExecutionID: id, NodeName: "public"}, g, &types.Input{
		Params: map[string]any{"url": "https://example.com?token=x", "api_key": "secret", "ok": 1},
	})
	got, err := state.GetNodeInput(ctx, id, "public")
	if err != nil {
		t.Fatalf("GetNodeInput: %v", err)
	}
	if got["ok"] != 1 {
		t.Errorf("ok = %v, want 1", got["ok"])
	}
	if _, ok := got["api_key"]; ok {
		t.Error("captured input kept api_key")
	}
	if url, _ := got["url"].(string); strings.Contains(url, "token") {
		t.Errorf("captured url = %q, want query stripped", url)
	}

	lease := &TaskLease{Task: Task{ExecutionID: id, NodeName: "public"}, Attempt: 2, IssuedAt: time.Now().Add(-time.Second)}
	eng.captureDiagnosticAttempt(ctx, lease, TaskResult{Error: types.NewTransientError("http.timeout", "timed out")})
	history, err := state.GetNodeAttemptHistory(ctx, id, "public")
	if err != nil {
		t.Fatalf("GetNodeAttemptHistory: %v", err)
	}
	if len(history) != 1 || history[0].Attempt != 2 || history[0].ErrorCode != "http.timeout" {
		t.Fatalf("history = %+v, want one classified attempt 2", history)
	}
}
