package main

import (
	"encoding/json"
	"net/http"
	"testing"
)

func TestWorkflowDraftTools(t *testing.T) {
	clearMCPEnv(t)
	api := newMockAPI(t)
	api.custom = func(w http.ResponseWriter, r *http.Request, call mockAPICall) bool {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/workflows/wf-1/drafts":
			writeOK(w, http.StatusCreated, map[string]any{
				"draft_id": "draft-1", "workflow_id": "wf-1", "namespace": "team-a",
				"status": "pending_review", "author": "agent",
				"definition": map[string]any{"name": "draft"},
			})
			return true
		case r.Method == http.MethodGet && r.URL.Path == "/v1/workflows/wf-1/drafts":
			writeOK(w, http.StatusOK, map[string]any{
				"drafts": []any{map[string]any{
					"draft_id": "draft-1", "workflow_id": "wf-1", "status": "pending_review",
					"definition": map[string]any{"name": "draft"},
				}},
				"total": 1, "page": 2, "page_size": 5,
			})
			return true
		}
		return false
	}

	responses, stderr := runStdio(t, []string{"--api", api.srv.URL},
		toolCall(1, "xflow_create_workflow_draft", map[string]any{
			"workflow_id":     "wf-1",
			"workflow":        map[string]any{"name": "draft", "nodes": []any{}},
			"editor_metadata": map[string]any{"viewport": map[string]any{"x": 1}},
			"comment":         "please review",
		}),
		toolCall(2, "xflow_list_workflow_drafts", map[string]any{
			"workflow_id": "wf-1", "status": "pending_review", "limit": 5, "page": 2,
		}),
	)
	if t.Failed() {
		t.Logf("stderr: %s", stderr)
	}
	if len(responses) != 2 {
		t.Fatalf("responses = %d, want 2", len(responses))
	}
	created, isErr := toolPayload(t, responses[0])
	if isErr {
		t.Fatalf("create failed: %#v", created)
	}
	draft, _ := created["draft"].(map[string]any)
	if draft["draft_id"] != "draft-1" || draft["status"] != "pending_review" {
		t.Fatalf("create payload = %#v", created)
	}
	listed, isErr := toolPayload(t, responses[1])
	if isErr {
		t.Fatalf("list failed: %#v", listed)
	}
	if listed["total"] != json.Number("1") {
		t.Fatalf("list total = %#v", listed["total"])
	}

	// The create body carries the definition and metadata, and the list query
	// carries the filter and paging.
	createCall := api.firstCall("/v1/workflows/wf-1/drafts")
	body := decodeBody(t, createCall)
	if _, ok := body["definition"].(map[string]any); !ok {
		t.Fatalf("create body has no definition: %v", body)
	}
	if _, ok := body["editor_metadata"].(map[string]any); !ok {
		t.Fatalf("create body has no editor_metadata: %v", body)
	}
	if body["comment"] != "please review" {
		t.Fatalf("create comment = %v", body["comment"])
	}
	var sawList bool
	for _, call := range api.calls() {
		if call.method == http.MethodGet && call.path == "/v1/workflows/wf-1/drafts" {
			sawList = true
			if call.query["status"] != "pending_review" || call.query["page"] != "2" || call.query["page_size"] != "5" {
				t.Fatalf("list query = %v", call.query)
			}
		}
	}
	if !sawList {
		t.Fatal("list tool issued no GET request")
	}
}

func TestWorkflowDraftToolValidatesArguments(t *testing.T) {
	clearMCPEnv(t)
	api := newMockAPI(t)
	responses, _ := runStdio(t, []string{"--api", api.srv.URL},
		toolCall(1, "xflow_create_workflow_draft", map[string]any{"workflow_id": "", "workflow": map[string]any{"name": "x"}}),
		toolCall(2, "xflow_list_workflow_drafts", map[string]any{"workflow_id": "wf-1", "status": "bogus"}),
	)
	for i, resp := range responses {
		payload, isErr := toolPayload(t, resp)
		if !isErr || payload["code"] != "invalid_arguments" {
			t.Fatalf("call %d = %#v, want invalid_arguments", i+1, payload)
		}
	}
	if len(api.calls()) != 0 {
		t.Fatalf("invalid arguments reached the API: %+v", api.calls())
	}
}
