package statestoretest

import (
	"context"
	"testing"
	"time"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/types"
)

// RunNodeErrorClassificationContract pins the durable half of S3.1: the
// ClassifiedError tri-state (Kind, Code, Retryable) a fenced CommitNode writes
// must come back from GetNode unchanged, and a later non-classified commit on
// the same row must overwrite it rather than leave the previous attempt's
// verdict visible.
//
// Both properties matter and neither is implied by the other. The memory
// backend stores NodeSnapshot by value, so a new field needs no explicit work
// there; Redis keeps the node in a meta hash and only a script write persists
// it. And a backend that writes the classification only when it is non-empty
// passes the first assertion while leaving a retried-to-success node reporting
// its old failure forever.
func RunNodeErrorClassificationContract(t *testing.T, manifest *Manifest, state engine.StateStore) {
	t.Helper()
	manifest.Report(t)
	atomic := RequiredCapability[engine.AtomicStateStore](t, manifest, CapabilityAtomicStateStore, state)
	ctx := context.Background()

	t.Run("failed commit persists the classification", func(t *testing.T) {
		id := types.ExecutionID("node-classification-failed")
		createClassificationExecution(t, state, id)

		lease := acquireClassificationLease(t, state, id)
		if _, err := atomic.CommitNode(ctx, engine.CommitNodeRequest{
			ExecutionID: id,
			NodeName:    "start",
			NodeIdx:     0,
			LeaseID:     lease.LeaseID,
			LeaseToken:  lease.LeaseToken,
			Attempt:     lease.Attempt,
			Status:      types.NodeStatusFailed,
			Error:       "http.denied: destination denied by policy",
			ErrorKind:   types.ErrorKindPermanent,
			ErrorCode:   "http.denied",
			Retryable:   boolPtr(false),
			Fatal:       true,
		}); err != nil {
			t.Fatalf("CommitNode() error = %v", err)
		}

		node, err := state.GetNode(ctx, id, "start")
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
			t.Fatal("Retryable = nil, want a non-nil classified false")
		}
		if *node.Retryable {
			t.Error("Retryable = true, want false")
		}
	})

	t.Run("successful commit clears a stale classification", func(t *testing.T) {
		id := types.ExecutionID("node-classification-cleared")
		createClassificationExecution(t, state, id)

		// Seed the stale failure exactly where a previous attempt would have
		// left it. UpsertNode is a real writer of the node row on both
		// backends, so this also covers that path.
		if err := state.UpsertNode(ctx, &engine.NodeSnapshot{
			ExecutionID: id,
			Name:        "start",
			Status:      types.NodeStatusPending,
			ErrorKind:   types.ErrorKindPermanent,
			ErrorCode:   "stale.code",
			Retryable:   boolPtr(false),
		}); err != nil {
			t.Fatalf("UpsertNode(stale classification) error = %v", err)
		}

		lease := acquireClassificationLease(t, state, id)
		if _, err := atomic.CommitNode(ctx, engine.CommitNodeRequest{
			ExecutionID: id,
			NodeName:    "start",
			NodeIdx:     0,
			LeaseID:     lease.LeaseID,
			LeaseToken:  lease.LeaseToken,
			Attempt:     lease.Attempt,
			Status:      types.NodeStatusSuccess,
			Output:      map[string]any{"ok": true},
			StoreOutput: true,
		}); err != nil {
			t.Fatalf("CommitNode(success) error = %v", err)
		}

		node, err := state.GetNode(ctx, id, "start")
		if err != nil {
			t.Fatalf("GetNode() error = %v", err)
		}
		if node == nil {
			t.Fatal("GetNode() = nil after a committed success")
		}
		if node.ErrorKind != "" || node.ErrorCode != "" || node.Retryable != nil {
			t.Fatalf("classification after a non-classified success = (%q, %q, %v), want all cleared",
				node.ErrorKind, node.ErrorCode, node.Retryable)
		}
	})
}

func createClassificationExecution(t *testing.T, state engine.StateStore, id types.ExecutionID) {
	t.Helper()
	if err := state.CreateExecution(context.Background(), &engine.ExecutionSnapshot{
		ID:     id,
		Graph:  ContractGraph(),
		Status: types.ExecutionStatusRunning,
	}); err != nil {
		t.Fatalf("CreateExecution() error = %v", err)
	}
}

// acquireClassificationLease leases the contract graph's "start" node. Both
// backends assign the first attempt as 1; the caller must present that value
// back on the commit for the lease fence to accept it.
func acquireClassificationLease(t *testing.T, state engine.StateStore, id types.ExecutionID) *engine.TaskLease {
	t.Helper()
	lease := &engine.TaskLease{
		LeaseID:    engine.LeaseID("lease-" + string(id)),
		LeaseToken: engine.LeaseToken("token-" + string(id)),
		Task: engine.Task{
			ExecutionID: id,
			NodeName:    "start",
			NodeIdx:     0,
			UnitIdx:     0,
		},
		IssuedAt: time.Now().UTC(),
		TTL:      time.Minute,
	}
	previous, acquired, err := state.AcquireTaskLease(context.Background(), lease)
	if err != nil {
		t.Fatalf("AcquireTaskLease() error = %v", err)
	}
	if !acquired {
		t.Fatalf("AcquireTaskLease() acquired = false (previous %+v), want true", previous)
	}
	lease.Attempt = 1
	return lease
}

func boolPtr(v bool) *bool { return &v }
