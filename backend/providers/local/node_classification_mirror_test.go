package local

import (
	"context"
	"testing"
	"time"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/engine/graph"
	"github.com/xbcio/xflow/store/memstore"
	"github.com/xbcio/xflow/types"
)

// TestMemoryCommitMirrorsErrorClassification pins the local backend's SQL
// projection of the committed classification. The in-memory snapshot is the
// scheduling truth, but a durable mirror that drops these columns would leave
// the audit trail unable to answer "was this failure retryable?".
func TestMemoryCommitMirrorsErrorClassification(t *testing.T) {
	ctx := context.Background()
	db := memstore.New()
	state := New(WithStore(db)).State()

	g, err := graph.Compile(&types.WorkflowDef{
		Name:  "classification-mirror",
		Nodes: []types.NodeDef{{Name: "start", Type: "test.start"}},
	})
	if err != nil {
		t.Fatalf("Compile() error = %v", err)
	}
	id := types.ExecutionID("classification-mirror")
	if err := state.CreateExecution(ctx, &engine.ExecutionSnapshot{
		ID: id, Graph: g, Status: types.ExecutionStatusRunning,
	}); err != nil {
		t.Fatalf("CreateExecution() error = %v", err)
	}

	idx, _ := g.NodeIndex("start")
	lease := &engine.TaskLease{
		LeaseID:    "lease-mirror",
		LeaseToken: "token-mirror",
		Task: engine.Task{
			ExecutionID: id, NodeName: "start", NodeIdx: idx,
		},
		IssuedAt: time.Now().UTC(),
		TTL:      time.Minute,
	}
	if _, acquired, err := state.AcquireTaskLease(ctx, lease); err != nil || !acquired {
		t.Fatalf("AcquireTaskLease() acquired=%v err=%v, want true/nil", acquired, err)
	}
	lease.Attempt = 1

	retryable := false
	atomic, ok := state.(engine.AtomicStateStore)
	if !ok {
		t.Fatalf("%T does not implement engine.AtomicStateStore", state)
	}
	if _, err := atomic.CommitNode(ctx, engine.CommitNodeRequest{
		ExecutionID:  id,
		NodeName:     "start",
		NodeIdx:      idx,
		ActivationID: lease.Task.ActivationID,
		LeaseID:      lease.LeaseID,
		LeaseToken:   lease.LeaseToken,
		Attempt:      lease.Attempt,
		Status:       types.NodeStatusFailed,
		Error:        "http.denied: destination denied by policy",
		ErrorKind:    types.ErrorKindPermanent,
		ErrorCode:    "http.denied",
		Retryable:    &retryable,
		Fatal:        true,
	}); err != nil {
		t.Fatalf("CommitNode() error = %v", err)
	}

	rec, err := db.GetNode(ctx, id, "start")
	if err != nil {
		t.Fatalf("store GetNode() error = %v", err)
	}
	if rec.ErrorKind != types.ErrorKindPermanent {
		t.Errorf("mirrored ErrorKind = %q, want %q", rec.ErrorKind, types.ErrorKindPermanent)
	}
	if rec.ErrorCode != "http.denied" {
		t.Errorf("mirrored ErrorCode = %q, want http.denied", rec.ErrorCode)
	}
	if rec.Retryable == nil || *rec.Retryable {
		t.Errorf("mirrored Retryable = %v, want a non-nil false", rec.Retryable)
	}
}
