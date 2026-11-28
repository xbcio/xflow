package apiserver

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/store"
	"github.com/xbcio/xflow/store/memstore"
	"github.com/xbcio/xflow/types"
)

func TestInspectForwardsIncludeProjections(t *testing.T) {
	f := &fakeControlFacade{inspect: engine.ExecutionDetail{
		ExecutionID: "exec-1", Status: types.ExecutionStatusRunning, WorkflowID: "wf-1",
		Nodes: []engine.NodeDetail{{Name: "a", Status: types.NodeStatusSuccess, ResolvedInput: map[string]any{"x": 1}}},
	}}
	mux := newControlMux(f)

	resp := doJSON(t, mux, http.MethodGet, "/v1/executions/exec-1?include=inputs,history&nodes=a", nil)
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if !f.lastInspectOptions.IncludeInputs || !f.lastInspectOptions.IncludeHistory {
		t.Fatalf("forwarded options = %+v, want both includes", f.lastInspectOptions)
	}
	if len(f.lastInspectOptions.Nodes) != 1 || f.lastInspectOptions.Nodes[0] != "a" {
		t.Errorf("forwarded nodes = %v, want [a]", f.lastInspectOptions.Nodes)
	}
}

func TestInspectRejectsUnknownIncludeToken(t *testing.T) {
	f := &fakeControlFacade{inspect: engine.ExecutionDetail{ExecutionID: "exec-1", Status: types.ExecutionStatusRunning}}
	mux := newControlMux(f)

	resp := doJSON(t, mux, http.MethodGet, "/v1/executions/exec-1?include=bogus", nil)
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", resp.StatusCode)
	}
	var env struct {
		Code string `json:"code"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&env); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if env.Code != "invalid_include" {
		t.Errorf("code = %q, want invalid_include", env.Code)
	}
}

func TestExecutionChildrenMergesLiveAndDurable(t *testing.T) {
	now := time.Now().UTC()
	parentID := types.ExecutionID("exec-parent")
	liveID := types.ExecutionID("exec-live")
	bothID := types.ExecutionID("exec-both")
	durableID := types.ExecutionID("exec-durable")

	f := &fakeControlFacade{
		inspectByID: map[types.ExecutionID]engine.ExecutionDetail{
			parentID: {ExecutionID: parentID, Status: types.ExecutionStatusRunning, WorkflowID: "wf-parent"},
			liveID: {
				ExecutionID: liveID, Status: types.ExecutionStatusSuccess, WorkflowID: "wf-live",
				ParentNode: "sub", ParentID: parentID, CreatedAt: &now, UpdatedAt: &now,
			},
		},
		childrenByParent: map[types.ExecutionID][]types.ExecutionID{
			parentID: {liveID, bothID},
		},
	}
	st := memstore.New()
	ctx := context.Background()
	for _, rec := range []*store.ExecutionRecord{
		{ExecutionID: bothID, Namespace: "default", WorkflowID: "wf-both", ParentExecutionID: parentID, RerunFrom: "step", WorkflowDef: []byte(`{}`), Status: types.ExecutionStatusSuccess, CreatedAt: now.Add(-time.Minute), UpdatedAt: now.Add(-time.Minute)},
		{ExecutionID: durableID, Namespace: "default", WorkflowID: "wf-durable", ParentExecutionID: parentID, ParentNode: "sub", WorkflowDef: []byte(`{}`), Status: types.ExecutionStatusFailed, CreatedAt: now.Add(-2 * time.Minute), UpdatedAt: now.Add(-2 * time.Minute)},
	} {
		if err := st.CreateExecution(ctx, rec); err != nil {
			t.Fatalf("seed durable row: %v", err)
		}
	}
	m := &workflowControlModule{eng: f, executions: st}
	mux := http.NewServeMux()
	m.RegisterHTTP(mux)

	resp := doJSON(t, mux, http.MethodGet, "/v1/executions/"+string(parentID)+"/children", nil)
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	var out struct {
		Data struct {
			Children []executionChildItem `json:"children"`
			Total    int                  `json:"total"`
			Page     int                  `json:"page"`
			PageSize int                  `json:"page_size"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if out.Data.Total != 3 {
		t.Fatalf("total = %d, want 3 (deduplicated union)", out.Data.Total)
	}
	if len(out.Data.Children) != 3 {
		t.Fatalf("children = %d, want 3", len(out.Data.Children))
	}
	want := []types.ExecutionID{liveID, bothID, durableID}
	for i, id := range want {
		if out.Data.Children[i].ExecutionID != id {
			t.Errorf("children[%d] = %q, want %q (created_at desc)", i, out.Data.Children[i].ExecutionID, id)
		}
	}
	// The durable row wins over the live projection for a child present in both.
	if out.Data.Children[1].RerunFrom != "step" {
		t.Errorf("both.RerunFrom = %q, want durable value step", out.Data.Children[1].RerunFrom)
	}
}

func TestExecutionChildrenUnknownParentIs404(t *testing.T) {
	f := &fakeControlFacade{inspectErr: engine.ErrExecutionNotFound}
	mux := newControlMux(f)
	resp := doJSON(t, mux, http.MethodGet, "/v1/executions/exec-missing/children", nil)
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", resp.StatusCode)
	}
}
