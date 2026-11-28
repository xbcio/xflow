package storetest

import (
	"context"
	"testing"
	"time"

	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/store"
	"github.com/xbcio/xflow/types"
)

// ChildExecutionsStore is the surface the parent→children contract needs.
type ChildExecutionsStore interface {
	CreateExecution(ctx context.Context, rec *store.ExecutionRecord) error
	ListChildExecutions(ctx context.Context, ns namespace.Namespace, parentID types.ExecutionID, page, pageSize int) ([]*store.ExecutionRecord, int64, error)
}

// ChildExecutionsContract pins the durable half of
// GET /v1/executions/{id}/children: namespace-scoped exact-parent matching,
// newest-first order, pagination, and the unattributed/foreign-row fail-closed
// rules. It deliberately does not test the live backend index; that is a
// StateStore contract (backend/internal/statestoretest).
func ChildExecutionsContract(t *testing.T, s ChildExecutionsStore, nsPrefix string) {
	t.Helper()
	ctx := context.Background()
	nsA := namespace.Namespace(nsPrefix + "-a")
	nsB := namespace.Namespace(nsPrefix + "-b")
	base := time.Now().Add(-time.Hour).Truncate(time.Millisecond)
	parentID := types.ExecutionID(nsPrefix + "-parent")

	rows := []*store.ExecutionRecord{
		{ExecutionID: types.ExecutionID(nsPrefix + "-c1"), Namespace: string(nsA), ParentExecutionID: parentID, ParentNode: "sub", WorkflowDef: emptyWorkflowDef, Status: types.ExecutionStatusSuccess, CreatedAt: base, UpdatedAt: base},
		{ExecutionID: types.ExecutionID(nsPrefix + "-c2"), Namespace: string(nsA), ParentExecutionID: parentID, RerunFrom: "step", WorkflowDef: emptyWorkflowDef, Status: types.ExecutionStatusRunning, CreatedAt: base.Add(time.Second), UpdatedAt: base.Add(time.Second)},
		{ExecutionID: types.ExecutionID(nsPrefix + "-c3"), Namespace: string(nsA), ParentExecutionID: parentID, WorkflowDef: emptyWorkflowDef, Status: types.ExecutionStatusFailed, CreatedAt: base.Add(2 * time.Second), UpdatedAt: base.Add(2 * time.Second)},
		// Same parent id in ANOTHER namespace: must never leak across the scope.
		{ExecutionID: types.ExecutionID(nsPrefix + "-foreign"), Namespace: string(nsB), ParentExecutionID: parentID, WorkflowDef: emptyWorkflowDef, Status: types.ExecutionStatusSuccess, CreatedAt: base.Add(3 * time.Second), UpdatedAt: base.Add(3 * time.Second)},
		// A different parent in the right namespace: must not match.
		{ExecutionID: types.ExecutionID(nsPrefix + "-other"), Namespace: string(nsA), ParentExecutionID: types.ExecutionID(nsPrefix + "-other-parent"), WorkflowDef: emptyWorkflowDef, Status: types.ExecutionStatusSuccess, CreatedAt: base.Add(4 * time.Second), UpdatedAt: base.Add(4 * time.Second)},
	}
	for _, row := range rows {
		if err := s.CreateExecution(ctx, row); err != nil {
			t.Fatalf("CreateExecution(%q) error = %v", row.ExecutionID, err)
		}
	}

	all, total, err := s.ListChildExecutions(ctx, nsA, parentID, 1, 0)
	if err != nil {
		t.Fatalf("ListChildExecutions() error = %v", err)
	}
	if total != 3 {
		t.Errorf("total = %d, want 3 (foreign and other-parent rows excluded)", total)
	}
	got := make([]types.ExecutionID, 0, len(all))
	for _, row := range all {
		got = append(got, row.ExecutionID)
		if row.Namespace != string(nsA) {
			t.Errorf("row %q namespace = %q, want %q", row.ExecutionID, row.Namespace, nsA)
		}
	}
	wantOrder := []types.ExecutionID{
		types.ExecutionID(nsPrefix + "-c3"),
		types.ExecutionID(nsPrefix + "-c2"),
		types.ExecutionID(nsPrefix + "-c1"),
	}
	if len(got) != len(wantOrder) {
		t.Fatalf("children = %v, want %v", got, wantOrder)
	}
	for i := range wantOrder {
		if got[i] != wantOrder[i] {
			t.Fatalf("children = %v, want newest-first %v", got, wantOrder)
		}
	}

	// Round-trip the parent columns the index is built from.
	first := all[0]
	if first.ParentExecutionID != parentID {
		t.Errorf("ParentExecutionID = %q, want %q", first.ParentExecutionID, parentID)
	}

	page1, total, err := s.ListChildExecutions(ctx, nsA, parentID, 1, 2)
	if err != nil {
		t.Fatalf("ListChildExecutions(page 1) error = %v", err)
	}
	if total != 3 || len(page1) != 2 {
		t.Errorf("page 1 = %d rows, total %d; want 2 of 3", len(page1), total)
	}
	page2, total, err := s.ListChildExecutions(ctx, nsA, parentID, 2, 2)
	if err != nil {
		t.Fatalf("ListChildExecutions(page 2) error = %v", err)
	}
	if total != 3 || len(page2) != 1 {
		t.Errorf("page 2 = %d rows, total %d; want 1 of 3", len(page2), total)
	}

	// An empty parent id never widens to every execution.
	none, total, err := s.ListChildExecutions(ctx, nsA, "", 1, 0)
	if err != nil {
		t.Fatalf("ListChildExecutions(empty parent) error = %v", err)
	}
	if len(none) != 0 || total != 0 {
		t.Errorf("empty parent returned %d rows (total %d), want none", len(none), total)
	}

	// A malformed scope is refused, never widened.
	if _, _, err := s.ListChildExecutions(ctx, "", parentID, 1, 0); err == nil {
		t.Error("ListChildExecutions with empty namespace returned nil error, want refusal")
	}
}
