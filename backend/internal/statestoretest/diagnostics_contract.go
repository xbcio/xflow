package statestoretest

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/types"
)

// RunDiagnosticSnapshotContract exercises the opt-in diagnostic storage
// capability: scrubbed input round-trip, the 32 KiB truncation summary, the
// bounded attempt history, and the absence rules. Capture-time scrubbing is the
// engine's job; this contract asserts the backend does not undo it and enforces
// the same bounds on the read side.
func RunDiagnosticSnapshotContract(t *testing.T, manifest *Manifest, state engine.StateStore) {
	t.Helper()
	if !manifest.SkipUnlessDeclared(t, CapabilityDiagnosticSnapshotStore) {
		return
	}
	store, ok := state.(engine.DiagnosticSnapshotStore)
	if !ok {
		t.Fatalf("manifest declares %s but %T does not implement engine.DiagnosticSnapshotStore", CapabilityDiagnosticSnapshotStore, state)
	}

	ctx := namespace.WithNamespace(context.Background(), namespace.Default)
	id := types.ExecutionID(fmt.Sprintf("exec-diag-%d", time.Now().UnixNano()))
	if err := state.CreateExecution(ctx, &engine.ExecutionSnapshot{ID: id, Status: types.ExecutionStatusRunning}); err != nil {
		t.Fatalf("CreateExecution() error = %v", err)
	}

	input := map[string]any{
		"url":           "https://user:pass@example.com/path?token=secret#frag",
		"headers":       map[string]any{"Authorization": "Bearer secret"},
		"api_key":       "secret",
		"client_secret": "secret",
		"ordinary":      "kept",
		"nested":        map[string]any{"password": "secret", "value": 7},
	}
	if err := store.SaveNodeInput(ctx, id, "node", input); err != nil {
		t.Fatalf("SaveNodeInput() error = %v", err)
	}
	got, err := store.GetNodeInput(ctx, id, "node")
	if err != nil {
		t.Fatalf("GetNodeInput() error = %v", err)
	}
	if got == nil {
		t.Fatal("GetNodeInput() = nil, want the saved input")
	}
	for _, secret := range []string{"headers", "api_key", "client_secret", "password"} {
		if _, ok := got[secret]; ok {
			t.Errorf("GetNodeInput() leaked key %q", secret)
		}
	}
	if got["ordinary"] != "kept" {
		t.Errorf("GetNodeInput().ordinary = %v, want kept", got["ordinary"])
	}
	if url, _ := got["url"].(string); strings.Contains(url, "?") || strings.Contains(url, "user:pass") {
		t.Errorf("GetNodeInput().url = %q, want userinfo and query stripped", url)
	}

	big := map[string]any{"blob": strings.Repeat("x", engine.MaxDiagnosticSnapshotBytes+1024)}
	if err := store.SaveNodeInput(ctx, id, "big", big); err != nil {
		t.Fatalf("SaveNodeInput(big) error = %v", err)
	}
	bigGot, err := store.GetNodeInput(ctx, id, "big")
	if err != nil {
		t.Fatalf("GetNodeInput(big) error = %v", err)
	}
	if truncated, _ := bigGot["_truncated"].(bool); !truncated {
		t.Errorf("GetNodeInput(big) = %v, want a _truncated summary", bigGot)
	}

	for i := 1; i <= engine.MaxDiagnosticAttempts+3; i++ {
		if err := store.AppendNodeAttempt(ctx, id, "node", engine.NodeAttemptSummary{
			Attempt: i, Status: types.NodeStatusFailed, Error: "boom",
		}); err != nil {
			t.Fatalf("AppendNodeAttempt(%d) error = %v", i, err)
		}
	}
	history, err := store.GetNodeAttemptHistory(ctx, id, "node")
	if err != nil {
		t.Fatalf("GetNodeAttemptHistory() error = %v", err)
	}
	if len(history) != engine.MaxDiagnosticAttempts {
		t.Fatalf("history length = %d, want %d", len(history), engine.MaxDiagnosticAttempts)
	}
	if history[len(history)-1].Attempt != engine.MaxDiagnosticAttempts+3 {
		t.Errorf("newest attempt = %d, want %d", history[len(history)-1].Attempt, engine.MaxDiagnosticAttempts+3)
	}

	missing, err := store.GetNodeInput(ctx, id, "never-written")
	if err != nil {
		t.Fatalf("GetNodeInput(missing) error = %v", err)
	}
	if missing != nil {
		t.Errorf("GetNodeInput(missing) = %v, want nil", missing)
	}
	missingHistory, err := store.GetNodeAttemptHistory(ctx, id, "never-written")
	if err != nil {
		t.Fatalf("GetNodeAttemptHistory(missing) error = %v", err)
	}
	if missingHistory != nil {
		t.Errorf("GetNodeAttemptHistory(missing) = %v, want nil", missingHistory)
	}
}

// RunChildExecutionContract exercises the live parent→children index: a child
// created with ParentID is discoverable under that parent, another parent's
// children are not, and a child without a parent is not indexed.
func RunChildExecutionContract(t *testing.T, manifest *Manifest, state engine.StateStore) {
	t.Helper()
	if !manifest.SkipUnlessDeclared(t, CapabilityChildExecutionReader) {
		return
	}
	reader, ok := state.(engine.ChildExecutionReader)
	if !ok {
		t.Fatalf("manifest declares %s but %T does not implement engine.ChildExecutionReader", CapabilityChildExecutionReader, state)
	}
	ctx := namespace.WithNamespace(context.Background(), namespace.Default)
	suffix := time.Now().UnixNano()
	parent := types.ExecutionID(fmt.Sprintf("exec-child-parent-%d", suffix))
	otherParent := types.ExecutionID(fmt.Sprintf("exec-child-other-%d", suffix))
	child1 := types.ExecutionID(fmt.Sprintf("exec-child-a-%d", suffix))
	child2 := types.ExecutionID(fmt.Sprintf("exec-child-b-%d", suffix))
	other := types.ExecutionID(fmt.Sprintf("exec-child-other-child-%d", suffix))
	root := types.ExecutionID(fmt.Sprintf("exec-child-root-%d", suffix))

	for _, snap := range []*engine.ExecutionSnapshot{
		{ID: child1, Status: types.ExecutionStatusRunning, ParentID: parent, ParentNode: "sub"},
		{ID: child2, Status: types.ExecutionStatusRunning, ParentID: parent, RerunFrom: "step"},
		{ID: other, Status: types.ExecutionStatusRunning, ParentID: otherParent, ParentNode: "sub"},
		{ID: root, Status: types.ExecutionStatusRunning},
	} {
		if err := state.CreateExecution(ctx, snap); err != nil {
			t.Fatalf("CreateExecution(%q) error = %v", snap.ID, err)
		}
	}

	children, err := reader.ListChildExecutions(ctx, parent)
	if err != nil {
		t.Fatalf("ListChildExecutions() error = %v", err)
	}
	seen := map[types.ExecutionID]bool{}
	for _, id := range children {
		seen[id] = true
	}
	if !seen[child1] || !seen[child2] {
		t.Errorf("children = %v, want both %q and %q", children, child1, child2)
	}
	if seen[other] || seen[root] {
		t.Errorf("children = %v, must not include another parent's child or a root", children)
	}
}
