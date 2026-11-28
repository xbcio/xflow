package xflow

import (
	"context"
	"net/http"
	"testing"

	"github.com/xbcio/xflow/types"
)

func TestRemoteWorkflowDraftLifecycle(t *testing.T) {
	def := &types.WorkflowDef{Name: "draft", Version: "v1"}

	f := newRemoteFakeServer(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/workflows/wf-1/drafts":
			writeRemoteOK(t, w, http.StatusCreated, map[string]any{
				"draft_id": "draft-1", "workflow_id": "wf-1", "namespace": "team-a",
				"status": "pending_review", "author": "agent@example",
				"definition":        map[string]any{"name": "draft"},
				"editor_metadata":   map[string]any{"viewport": map[string]any{"x": 1}},
				"validation_report": map[string]any{"valid": true},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/workflows/wf-1/drafts":
			writeRemoteOK(t, w, http.StatusOK, map[string]any{
				"drafts": []any{map[string]any{
					"draft_id": "draft-1", "workflow_id": "wf-1", "namespace": "team-a",
					"status": "pending_review", "author": "agent@example",
					"definition": map[string]any{"name": "draft"},
				}},
				"total": 1, "page": 2, "page_size": 5,
			})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/workflows/wf-1/drafts/draft-1":
			writeRemoteOK(t, w, http.StatusOK, map[string]any{
				"draft_id": "draft-1", "workflow_id": "wf-1", "status": "pending_review",
				"definition": map[string]any{"name": "draft"},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/workflows/wf-1/drafts/draft-1/approve":
			writeRemoteOK(t, w, http.StatusOK, map[string]any{
				"draft_id": "draft-1", "workflow_id": "wf-1", "status": "approved",
				"definition": map[string]any{"name": "draft"},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/workflows/wf-1/drafts/draft-1/reject":
			writeRemoteOK(t, w, http.StatusOK, map[string]any{
				"draft_id": "draft-1", "workflow_id": "wf-1", "status": "rejected",
				"definition": map[string]any{"name": "draft"},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/workflows/wf-1/drafts/draft-1/publish":
			writeRemoteOK(t, w, http.StatusOK, map[string]any{
				"draft": map[string]any{
					"draft_id": "draft-1", "workflow_id": "wf-1", "status": "published",
					"published_version": "v1", "definition": map[string]any{"name": "draft"},
				},
				"workflow": map[string]any{"workflow_id": "wf-1"},
			})
		default:
			writeRemoteFail(w, http.StatusNotFound, "route_not_found", "no route")
		}
	})
	r := newRemoteForTest(t, f)

	created, err := r.CreateWorkflowDraft(context.Background(), "wf-1", def, map[string]any{"viewport": map[string]any{"x": 1}}, "please review")
	if err != nil {
		t.Fatalf("CreateWorkflowDraft: %v", err)
	}
	if created.DraftID != "draft-1" || created.Status != "pending_review" {
		t.Fatalf("created = %+v", created)
	}

	page, err := r.ListWorkflowDrafts(context.Background(), "wf-1", "pending_review", 2, 5)
	if err != nil {
		t.Fatalf("ListWorkflowDrafts: %v", err)
	}
	if page.Total != 1 || len(page.Drafts) != 1 || page.Page != 2 || page.PageSize != 5 {
		t.Fatalf("page = %+v", page)
	}

	if _, err := r.GetWorkflowDraft(context.Background(), "wf-1", "draft-1"); err != nil {
		t.Fatalf("GetWorkflowDraft: %v", err)
	}
	approved, err := r.ApproveWorkflowDraft(context.Background(), "wf-1", "draft-1", "looks good")
	if err != nil {
		t.Fatalf("ApproveWorkflowDraft: %v", err)
	}
	if approved.Status != "approved" {
		t.Fatalf("approved status = %q", approved.Status)
	}
	rejected, err := r.RejectWorkflowDraft(context.Background(), "wf-1", "draft-1", "no")
	if err != nil {
		t.Fatalf("RejectWorkflowDraft: %v", err)
	}
	if rejected.Status != "rejected" {
		t.Fatalf("rejected status = %q", rejected.Status)
	}
	published, err := r.PublishWorkflowDraft(context.Background(), "wf-1", "draft-1")
	if err != nil {
		t.Fatalf("PublishWorkflowDraft: %v", err)
	}
	if published.Draft.Status != "published" || published.Draft.PublishedVersion != "v1" {
		t.Fatalf("published draft = %+v", published.Draft)
	}
	if len(published.Workflow) == 0 {
		t.Fatal("publish response carried no workflow payload")
	}

	calls := f.calls()
	if len(calls) != 6 {
		t.Fatalf("server saw %d requests, want 6", len(calls))
	}
	if calls[1].path != "/v1/workflows/wf-1/drafts" || calls[1].query.Get("status") != "pending_review" ||
		calls[1].query.Get("page") != "2" || calls[1].query.Get("page_size") != "5" {
		t.Fatalf("list request = %s?%s", calls[1].path, calls[1].uri)
	}
	createBody := decodeRemoteBody(t, calls[0].body)
	if _, ok := createBody["definition"]; !ok {
		t.Fatalf("create body has no definition: %v", createBody)
	}
	if _, ok := createBody["editor_metadata"]; !ok {
		t.Fatalf("create body has no editor_metadata: %v", createBody)
	}
	if createBody["comment"] != "please review" {
		t.Fatalf("create body comment = %v", createBody["comment"])
	}
	for i, want := range map[int]string{3: "looks good", 4: "no"} {
		body := decodeRemoteBody(t, calls[i].body)
		if body["comment"] != want {
			t.Errorf("call %d comment = %v, want %q", i, body["comment"], want)
		}
	}
}

func TestRemoteWorkflowDraftRejectsMissingIdentifiers(t *testing.T) {
	f := newRemoteFakeServer(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		t.Error("an identifier-less draft call reached the server")
		writeRemoteOK(t, w, http.StatusOK, map[string]any{})
	})
	r := newRemoteForTest(t, f)
	ctx := context.Background()
	if _, err := r.CreateWorkflowDraft(ctx, "", &types.WorkflowDef{}, nil, ""); err == nil {
		t.Error("CreateWorkflowDraft accepted an empty workflow id")
	}
	if _, err := r.GetWorkflowDraft(ctx, "wf-1", ""); err == nil {
		t.Error("GetWorkflowDraft accepted an empty draft id")
	}
	if _, err := r.PublishWorkflowDraft(ctx, "", "draft-1"); err == nil {
		t.Error("PublishWorkflowDraft accepted an empty workflow id")
	}
	if f.callCount() != 0 {
		t.Fatalf("rejected calls still reached the server: %+v", f.calls())
	}
}
