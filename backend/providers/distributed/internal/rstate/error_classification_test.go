package rstate

import (
	"context"
	"testing"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/types"
)

// This file mirrors error_details_test.go for the classification triple added
// in S3.1. The details test's central lesson applies unchanged: commitNodeLua
// must write these slots on EVERY accepted commit, not only when it has
// something to say, or a node retried to success keeps serving the previous
// attempt's classification. The raw hash is asserted individually (rather than
// only through GetNode) because a swapped ARGV position would still produce a
// non-empty field with the wrong name.

func boolPtrForTest(v bool) *bool { return &v }

func TestRedisCommitNodePersistsErrorClassification(t *testing.T) {
	state, _, _ := newTestRedisState(t)
	ctx := namespace.WithNamespace(context.Background(), namespace.Default)
	id := types.ExecutionID("redis-error-classification")
	nodeName := "denied"
	g := errorDetailsRedisGraph(t, nodeName)

	if err := state.CreateExecution(ctx, &engine.ExecutionSnapshot{
		ID: id, Graph: g, Status: types.ExecutionStatusRunning,
	}); err != nil {
		t.Fatalf("CreateExecution() error = %v", err)
	}
	idx, ok := g.NodeIndex(nodeName)
	if !ok {
		t.Fatalf("node %q missing from graph", nodeName)
	}

	lease := privateRedisLease(id, nodeName, idx, "lease-class", "token-class")
	if _, acquired, err := state.AcquireTaskLease(ctx, lease); err != nil || !acquired {
		t.Fatalf("AcquireTaskLease() acquired=%v err=%v, want true/nil", acquired, err)
	}
	lease.Attempt = 1

	if _, err := state.CommitNode(ctx, engine.CommitNodeRequest{
		ExecutionID:  id,
		NodeName:     nodeName,
		NodeIdx:      idx,
		ActivationID: lease.Task.ActivationID,
		LeaseID:      lease.LeaseID,
		LeaseToken:   lease.LeaseToken,
		Attempt:      lease.Attempt,
		Status:       types.NodeStatusFailed,
		Error:        "http.denied: destination denied by policy",
		ErrorKind:    types.ErrorKindPermanent,
		ErrorCode:    "http.denied",
		Retryable:    boolPtrForTest(false),
		Fatal:        true,
	}); err != nil {
		t.Fatalf("CommitNode() error = %v", err)
	}

	snap, err := state.GetNode(ctx, id, nodeName)
	if err != nil {
		t.Fatalf("GetNode() error = %v", err)
	}
	if snap == nil {
		t.Fatal("GetNode() = nil, want the committed node snapshot")
	}
	if snap.ErrorKind != types.ErrorKindPermanent {
		t.Errorf("GetNode() ErrorKind = %q, want %q", snap.ErrorKind, types.ErrorKindPermanent)
	}
	if snap.ErrorCode != "http.denied" {
		t.Errorf("GetNode() ErrorCode = %q, want http.denied", snap.ErrorCode)
	}
	if snap.Retryable == nil || *snap.Retryable {
		t.Errorf("GetNode() Retryable = %v, want a non-nil false", snap.Retryable)
	}

	metaKey := nodeMetaKey(namespace.FromContext(ctx), id, nodeName)
	for field, want := range map[string]string{
		"error_kind": string(types.ErrorKindPermanent),
		"error_code": "http.denied",
		"retryable":  "false",
	} {
		got, err := state.rdb.HGet(ctx, metaKey, field).Result()
		if err != nil {
			t.Fatalf("HGET %s: %v", field, err)
		}
		if got != want {
			t.Errorf("stored %s = %q, want %q (a swapped ARGV slot would land here)", field, got, want)
		}
	}
}

// TestRedisCommitNodeAlwaysWritesClassificationSlots is the analogue of
// TestRedisCommitNodeAlwaysWritesErrorDetailsSlot. It seeds stale values into
// the meta hash and then commits a detail-free success: every slot must be
// overwritten with the empty string.
func TestRedisCommitNodeAlwaysWritesClassificationSlots(t *testing.T) {
	state, _, rdb := newTestRedisState(t)
	ctx := namespace.WithNamespace(context.Background(), namespace.Default)
	id := types.ExecutionID("redis-classification-slot")
	nodeName := "clean"
	g := errorDetailsRedisGraph(t, nodeName)

	if err := state.CreateExecution(ctx, &engine.ExecutionSnapshot{
		ID: id, Graph: g, Status: types.ExecutionStatusRunning,
	}); err != nil {
		t.Fatalf("CreateExecution() error = %v", err)
	}
	idx, _ := g.NodeIndex(nodeName)
	lease := privateRedisLease(id, nodeName, idx, "lease-clean", "token-clean")
	if _, acquired, err := state.AcquireTaskLease(ctx, lease); err != nil || !acquired {
		t.Fatalf("AcquireTaskLease() acquired=%v err=%v, want true/nil", acquired, err)
	}
	lease.Attempt = 1

	metaKey := nodeMetaKey(namespace.FromContext(ctx), id, nodeName)
	if err := rdb.HSet(ctx, metaKey,
		"error_kind", string(types.ErrorKindPermanent),
		"error_code", "stale.code",
		"retryable", "false",
	).Err(); err != nil {
		t.Fatalf("seed stale classification: %v", err)
	}

	if _, err := state.CommitNode(ctx, engine.CommitNodeRequest{
		ExecutionID: id, NodeName: nodeName, NodeIdx: idx,
		LeaseID: lease.LeaseID, LeaseToken: lease.LeaseToken, Attempt: lease.Attempt,
		Status: types.NodeStatusSuccess,
		Output: map[string]any{"ok": true}, StoreOutput: true,
	}); err != nil {
		t.Fatalf("CommitNode() error = %v", err)
	}

	for _, field := range []string{"error_kind", "error_code", "retryable"} {
		exists, err := rdb.HExists(ctx, metaKey, field).Result()
		if err != nil {
			t.Fatalf("HEXISTS %s: %v", field, err)
		}
		if !exists {
			t.Errorf("%s is absent from the node meta hash after a non-classified commit; "+
				"the slot must be written unconditionally so a later attempt cannot read a "+
				"stale classification", field)
		}
		value, err := rdb.HGet(ctx, metaKey, field).Result()
		if err != nil {
			t.Fatalf("HGET %s: %v", field, err)
		}
		if value != "" {
			t.Errorf("%s = %q after a non-classified commit, want empty", field, value)
		}
	}

	snap, err := state.GetNode(ctx, id, nodeName)
	if err != nil {
		t.Fatalf("GetNode() error = %v", err)
	}
	if snap.ErrorKind != "" || snap.ErrorCode != "" || snap.Retryable != nil {
		t.Fatalf("GetNode() classification = (%q, %q, %v), want all cleared",
			snap.ErrorKind, snap.ErrorCode, snap.Retryable)
	}
}

// TestRedisUpsertNodePersistsErrorClassification covers the second writer of
// the meta hash. A snapshot carrying nothing but classification is the case
// that would be dropped entirely if UpsertNode's meta guard were not extended.
func TestRedisUpsertNodePersistsErrorClassification(t *testing.T) {
	state, _, _ := newTestRedisState(t)
	ctx := namespace.WithNamespace(context.Background(), namespace.Default)
	id := types.ExecutionID("redis-upsert-classification")

	if err := state.UpsertNode(ctx, &engine.NodeSnapshot{
		ExecutionID: id,
		Name:        "canceled-node",
		Status:      types.NodeStatusCanceled,
		ErrorKind:   types.ErrorKindTransient,
		ErrorCode:   "http.timeout",
		Retryable:   boolPtrForTest(true),
	}); err != nil {
		t.Fatalf("UpsertNode() error = %v", err)
	}

	snap, err := state.GetNode(ctx, id, "canceled-node")
	if err != nil {
		t.Fatalf("GetNode() error = %v", err)
	}
	if snap == nil {
		t.Fatal("GetNode() = nil, want the upserted snapshot")
	}
	if snap.ErrorKind != types.ErrorKindTransient {
		t.Errorf("ErrorKind = %q, want %q", snap.ErrorKind, types.ErrorKindTransient)
	}
	if snap.ErrorCode != "http.timeout" {
		t.Errorf("ErrorCode = %q, want http.timeout", snap.ErrorCode)
	}
	if snap.Retryable == nil || !*snap.Retryable {
		t.Errorf("Retryable = %v, want a non-nil true", snap.Retryable)
	}
}
