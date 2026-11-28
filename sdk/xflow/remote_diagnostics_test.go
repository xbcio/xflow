package xflow

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/types"
)

func TestRemoteInspectWithOptionsSendsIncludeAndNodes(t *testing.T) {
	f := newRemoteFakeServer(t, func(w http.ResponseWriter, r *http.Request, _ []byte) {
		writeRemoteOK(t, w, http.StatusOK, engine.ExecutionDetail{
			ExecutionID: "exec-1",
			Status:      types.ExecutionStatusSuccess,
			Nodes: []engine.NodeDetail{{
				Name:          "a",
				Status:        types.NodeStatusSuccess,
				ResolvedInput: map[string]any{"v": 1},
				AttemptHistory: []engine.NodeAttemptSummary{{
					Attempt: 1, Status: types.NodeStatusSuccess,
				}},
			}},
		})
	})
	r := newRemoteForTest(t, f)

	detail, err := r.InspectWithOptions(context.Background(), "exec-1", InspectOptions{
		Nodes:   []string{"a", "b"},
		Include: []string{"inputs", "history"},
	})
	if err != nil {
		t.Fatalf("InspectWithOptions: %v", err)
	}
	if detail.ExecutionID != "exec-1" || len(detail.Nodes) != 1 {
		t.Fatalf("detail = %+v, want exec-1 with one node", detail)
	}
	if detail.Nodes[0].ResolvedInput == nil || len(detail.Nodes[0].AttemptHistory) != 1 {
		t.Errorf("diagnostics not decoded: %+v", detail.Nodes[0])
	}
	calls := f.calls()
	if len(calls) != 1 {
		t.Fatalf("calls = %d, want 1", len(calls))
	}
	if got := calls[0].query.Get("nodes"); got != "a,b" {
		t.Errorf("nodes = %q, want a,b", got)
	}
	if got := calls[0].query.Get("include"); got != "inputs,history" {
		t.Errorf("include = %q, want inputs,history", got)
	}
}

func TestRemoteListChildExecutionsDecodesPage(t *testing.T) {
	created := time.Date(2026, 11, 28, 10, 0, 0, 0, time.UTC)
	f := newRemoteFakeServer(t, func(w http.ResponseWriter, r *http.Request, _ []byte) {
		writeRemoteOK(t, w, http.StatusOK, map[string]any{
			"children": []map[string]any{{
				"execution_id": "exec-child",
				"workflow_id":  "wf-1",
				"status":       "success",
				"trigger_kind": "subworkflow",
				"parent_node":  "sub",
				"created_at":   created,
			}},
			"total":     1,
			"page":      2,
			"page_size": 10,
		})
	})
	r := newRemoteForTest(t, f)

	page, err := r.ListChildExecutions(context.Background(), "exec-parent", 2, 10)
	if err != nil {
		t.Fatalf("ListChildExecutions: %v", err)
	}
	if page.Total != 1 || page.Page != 2 || page.PageSize != 10 || len(page.Children) != 1 {
		t.Fatalf("page = %+v, want total 1 page 2 size 10 with one child", page)
	}
	child := page.Children[0]
	if child.ExecutionID != "exec-child" || child.ParentNode != "sub" || child.TriggerKind != "subworkflow" {
		t.Errorf("child = %+v", child)
	}
	calls := f.calls()
	if len(calls) != 1 || calls[0].path != "/v1/executions/exec-parent/children" {
		t.Fatalf("calls = %+v, want the children route", calls)
	}
	if calls[0].query.Get("page") != "2" || calls[0].query.Get("page_size") != "10" {
		t.Errorf("query = %v, want page=2&page_size=10", calls[0].query)
	}
}
