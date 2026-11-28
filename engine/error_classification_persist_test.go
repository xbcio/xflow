package engine

import (
	"context"
	"testing"

	"github.com/xbcio/xflow/engine/graph"
	"github.com/xbcio/xflow/types"
)

// TestCommitTaskResultPersistsClassifiedErrorFields pins the commit-request
// half of S3.1: a runner-reported ClassifiedError's Kind/Code/Retryable must
// ride the same fenced transition as the message and details, so a later
// inspect reads the classification off the node snapshot instead of guessing
// from the rendered error text.
func TestCommitTaskResultPersistsClassifiedErrorFields(t *testing.T) {
	def := &types.WorkflowDef{
		Name:  "classified-error",
		Nodes: []types.NodeDef{{Name: "fetch", Type: "test.echo"}},
	}
	g, err := graph.Compile(def)
	if err != nil {
		t.Fatalf("Compile() error = %v", err)
	}

	state := newFakeState()
	queue := &fakeQueue{}
	eng := New(state, queue)
	ctx := context.Background()

	id, err := eng.Submit(ctx, g, nil)
	if err != nil {
		t.Fatalf("Submit() error = %v", err)
	}
	state.InitInDegrees(id, g)

	tasks := queue.Drain()
	if len(tasks) != 1 {
		t.Fatalf("expected 1 root task, got %d", len(tasks))
	}
	lease, err := eng.BuildTaskLease(ctx, tasks[0])
	if err != nil {
		t.Fatalf("BuildTaskLease() error = %v", err)
	}

	cause := &types.ClassifiedError{
		Kind:      types.ErrorKindPermanent,
		Code:      "http.denied",
		Message:   "destination denied by policy",
		Permanent: true,
		Details:   map[string]any{"source": "endpoints"},
	}
	if err := eng.CommitTaskResult(ctx, lease, TaskResult{Error: cause}); err != nil {
		t.Fatalf("CommitTaskResult() error = %v", err)
	}

	node, err := state.GetNode(ctx, id, "fetch")
	if err != nil {
		t.Fatalf("GetNode() error = %v", err)
	}
	if node == nil {
		t.Fatal("GetNode() = nil after a committed failure")
	}
	if node.ErrorKind != types.ErrorKindPermanent {
		t.Errorf("ErrorKind = %q, want %q", node.ErrorKind, types.ErrorKindPermanent)
	}
	if node.ErrorCode != "http.denied" {
		t.Errorf("ErrorCode = %q, want http.denied", node.ErrorCode)
	}
	if node.Retryable == nil {
		t.Fatal("Retryable = nil, want a non-nil classified verdict (false)")
	}
	if *node.Retryable {
		t.Error("Retryable = true, want false for a permanent failure")
	}
	if got := node.ErrorDetails["source"]; got != "endpoints" {
		t.Errorf("ErrorDetails[source] = %#v, want endpoints", got)
	}
}

// TestCommitTaskResultPersistsRetryableTrue pins the other tri-state branch: a
// classified retryable failure must round-trip as true rather than nil.
func TestCommitTaskResultPersistsRetryableTrue(t *testing.T) {
	def := &types.WorkflowDef{
		Name:  "transient-error",
		Nodes: []types.NodeDef{{Name: "fetch", Type: "test.echo"}},
	}
	g, err := graph.Compile(def)
	if err != nil {
		t.Fatalf("Compile() error = %v", err)
	}

	state := newFakeState()
	queue := &fakeQueue{}
	eng := New(state, queue)
	ctx := context.Background()

	id, err := eng.Submit(ctx, g, nil)
	if err != nil {
		t.Fatalf("Submit() error = %v", err)
	}
	state.InitInDegrees(id, g)
	lease, err := eng.BuildTaskLease(ctx, queue.Drain()[0])
	if err != nil {
		t.Fatalf("BuildTaskLease() error = %v", err)
	}

	if err := eng.CommitTaskResult(ctx, lease, TaskResult{
		Error: types.NewTransientError("http.timeout", "upstream timed out"),
	}); err != nil {
		t.Fatalf("CommitTaskResult() error = %v", err)
	}

	node, err := state.GetNode(ctx, id, "fetch")
	if err != nil {
		t.Fatalf("GetNode() error = %v", err)
	}
	if node == nil {
		t.Fatal("GetNode() = nil")
	}
	if node.Retryable == nil || !*node.Retryable {
		t.Fatalf("Retryable = %v, want true", node.Retryable)
	}
	if node.ErrorKind != types.ErrorKindTransient {
		t.Errorf("ErrorKind = %q, want %q", node.ErrorKind, types.ErrorKindTransient)
	}
}

// TestInspectProjectsNodeClassification covers the read surface: the stored
// classification is projected onto NodeDetail, with nil/false kept distinct.
func TestInspectProjectsNodeClassification(t *testing.T) {
	ctx := context.Background()
	state := newInspectTrackingState()
	eng := New(state, &fakeQueue{})
	id := types.ExecutionID("inspect-classification")
	g := compileInspectGraph(t, types.NodeDef{Name: "fetch", Type: "test.fetch", Kind: types.NodeKindAction})
	seedInspectExecution(t, state, id, g)

	nonRetryable := false
	if err := state.UpsertNode(ctx, &NodeSnapshot{
		ExecutionID: id,
		Name:        "fetch",
		Status:      types.NodeStatusFailed,
		Error:       "http.denied: destination denied by policy",
		ErrorKind:   types.ErrorKindPermanent,
		ErrorCode:   "http.denied",
		Retryable:   &nonRetryable,
	}); err != nil {
		t.Fatalf("UpsertNode() error = %v", err)
	}

	detail, err := eng.Inspect(ctx, id, "fetch")
	if err != nil {
		t.Fatalf("Inspect() error = %v", err)
	}
	if len(detail.Nodes) != 1 {
		t.Fatalf("Nodes len = %d, want 1", len(detail.Nodes))
	}
	node := detail.Nodes[0]
	if node.ErrorKind != types.ErrorKindPermanent {
		t.Errorf("ErrorKind = %q, want %q", node.ErrorKind, types.ErrorKindPermanent)
	}
	if node.ErrorCode != "http.denied" {
		t.Errorf("ErrorCode = %q, want http.denied", node.ErrorCode)
	}
	if node.Retryable == nil {
		t.Fatal("Retryable = nil, want a non-nil false")
	}
	if *node.Retryable {
		t.Error("Retryable = true, want false")
	}
}

// TestInspectWithholdsClassificationForPrivateNode pins the fail-closed policy:
// a node whose output policy is private keeps its plain Error text (diagnostic)
// but withholds the structured classification, exactly as ErrorDetails does.
func TestInspectWithholdsClassificationForPrivateNode(t *testing.T) {
	ctx := context.Background()
	state := newInspectTrackingState()
	eng := New(state, &fakeQueue{})
	id := types.ExecutionID("inspect-classification-private")
	g := compileInspectGraph(t, types.NodeDef{
		Name:   "secret",
		Type:   "test.secret",
		Kind:   types.NodeKindAction,
		Output: &types.NodeOutputPolicy{Private: true},
	})
	seedInspectExecution(t, state, id, g)

	retryable := true
	if err := state.UpsertNode(ctx, &NodeSnapshot{
		ExecutionID: id,
		Name:        "secret",
		Status:      types.NodeStatusFailed,
		Error:       "secret.timeout: upstream timed out",
		ErrorKind:   types.ErrorKindTransient,
		ErrorCode:   "secret.timeout",
		Retryable:   &retryable,
	}); err != nil {
		t.Fatalf("UpsertNode() error = %v", err)
	}

	detail, err := eng.Inspect(ctx, id, "secret")
	if err != nil {
		t.Fatalf("Inspect() error = %v", err)
	}
	if len(detail.Nodes) != 1 {
		t.Fatalf("Nodes len = %d, want 1", len(detail.Nodes))
	}
	node := detail.Nodes[0]
	if node.Error == "" {
		t.Error("Error text was withheld; a private node's failure must stay diagnosable")
	}
	if node.ErrorKind != "" || node.ErrorCode != "" || node.Retryable != nil {
		t.Errorf("private node classification = (%q, %q, %v), want all absent",
			node.ErrorKind, node.ErrorCode, node.Retryable)
	}
}
