package execution

import (
	"context"
	"testing"
	"time"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/types"
)

type deadlineProbeHandler struct{ calls int }

func (h *deadlineProbeHandler) Descriptor() types.Descriptor {
	return types.Descriptor{Type: "test.deadline"}
}
func (h *deadlineProbeHandler) Execute(context.Context, *types.Input) (*types.Output, error) {
	h.calls++
	return &types.Output{Data: map[string]any{"ok": true}}, nil
}

// TestExecuteRejectsExpiredDeadlineBeforeParameterEvaluation pins the ordering
// fix: the deadline check now runs before evaluateParams, so an already-expired
// lease is a node.timeout verdict rather than an expression failure (and the
// expression is never evaluated at all).
func TestExecuteRejectsExpiredDeadlineBeforeParameterEvaluation(t *testing.T) {
	handler := &deadlineProbeHandler{}
	runner := NewRunner(singleHandlerRegistry{handler: handler})
	lease := &engine.TaskLease{
		Task:              engine.Task{ExecutionID: "exec-expired", NodeName: "probe"},
		NodeType:          "test.deadline",
		IssuedAt:          time.Now().Add(-2 * time.Minute),
		ExecutionDeadline: time.Now().Add(-time.Minute),
		Input: &types.Input{
			ExecutionID: "exec-expired",
			NodeName:    "probe",
			Timeout:     time.Minute,
			Params:      map[string]any{"x": "${{ 1 + }}"},
		},
	}
	res, err := runner.Execute(context.Background(), lease)
	if err != nil {
		t.Fatalf("Execute() error = %v, want the timeout verdict in the result", err)
	}
	if res.Error == nil || !isNodeTimeoutError(res.Error) {
		t.Fatalf("result error = %v, want node.timeout", res.Error)
	}
	if handler.calls != 0 {
		t.Fatalf("handler ran %d times for an expired lease", handler.calls)
	}
}

// TestExecuteReportsParameterFailureWithinBudget is the control: with budget
// remaining, an invalid expression is still reported as a parameter failure,
// not misreported as a timeout.
func TestExecuteReportsParameterFailureWithinBudget(t *testing.T) {
	handler := &deadlineProbeHandler{}
	runner := NewRunner(singleHandlerRegistry{handler: handler})
	lease := &engine.TaskLease{
		Task:              engine.Task{ExecutionID: "exec-budget", NodeName: "probe"},
		NodeType:          "test.deadline",
		ExecutionDeadline: time.Now().Add(time.Minute),
		Input: &types.Input{
			ExecutionID: "exec-budget",
			NodeName:    "probe",
			Timeout:     time.Minute,
			Params:      map[string]any{"x": "${{ 1 + }}"},
		},
	}
	res, err := runner.Execute(context.Background(), lease)
	if err == nil && res.Error == nil {
		t.Fatal("an invalid expression was accepted")
	}
	if err != nil && isNodeTimeoutError(err) {
		t.Fatalf("parameter failure was misclassified as a timeout: %v", err)
	}
	if res.Error != nil && isNodeTimeoutError(res.Error) {
		t.Fatalf("parameter failure was misclassified as a timeout: %v", res.Error)
	}
	if handler.calls != 0 {
		t.Fatalf("handler ran %d times for an unevaluable parameter set", handler.calls)
	}
}
