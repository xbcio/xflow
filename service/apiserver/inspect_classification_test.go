package apiserver

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/types"
)

// TestInspectExecutionSurfacesNodeClassification pins the wire shape of S3.1's
// read surface: GET /v1/executions/{id} must expose error_kind, error_code and
// retryable for a classified failure, and must omit them entirely (rather than
// serializing an empty kind or a misleading false) for a node that never
// failed.
func TestInspectExecutionSurfacesNodeClassification(t *testing.T) {
	retryable := false
	detail := engine.ExecutionDetail{
		ExecutionID: "exec-classified",
		Status:      types.ExecutionStatusFailed,
		Nodes: []engine.NodeDetail{
			{
				Name:      "fetch",
				Status:    types.NodeStatusFailed,
				Error:     "http.denied: destination denied by policy",
				ErrorKind: types.ErrorKindPermanent,
				ErrorCode: "http.denied",
				Retryable: &retryable,
			},
			{
				Name:   "prepare",
				Status: types.NodeStatusSuccess,
			},
		},
	}
	f := &fakeControlFacade{inspect: detail}
	ctrl := &workflowControlModule{eng: f}
	mux := http.NewServeMux()
	ctrl.RegisterHTTP(mux)

	body := inspectRoute(t, mux, "/v1/executions/exec-classified", http.StatusOK)
	var decoded struct {
		Data struct {
			Nodes []map[string]any `json:"nodes"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatalf("decode envelope: %v (%s)", err, body)
	}
	if len(decoded.Data.Nodes) != 2 {
		t.Fatalf("nodes len = %d, want 2", len(decoded.Data.Nodes))
	}

	failed := decoded.Data.Nodes[0]
	if got, want := failed["error_kind"], string(types.ErrorKindPermanent); got != want {
		t.Errorf("failed node error_kind = %v, want %v", got, want)
	}
	if got, want := failed["error_code"], "http.denied"; got != want {
		t.Errorf("failed node error_code = %v, want %v", got, want)
	}
	gotRetryable, ok := failed["retryable"]
	if !ok {
		t.Fatal("failed node retryable is absent; a classified false must serialize as false, " +
			"not disappear behind omitempty")
	}
	if gotRetryable != false {
		t.Errorf("failed node retryable = %v, want false", gotRetryable)
	}

	clean := decoded.Data.Nodes[1]
	for _, key := range []string{"error_kind", "error_code", "retryable"} {
		if value, ok := clean[key]; ok {
			t.Errorf("clean node %q = %v, want the key absent", key, value)
		}
	}
}
