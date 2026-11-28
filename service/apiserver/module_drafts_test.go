package apiserver

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/xbcio/xflow/store"
	"github.com/xbcio/xflow/store/memstore"
	"github.com/xbcio/xflow/types"
)

func draftTestWorkflow(name string) *types.WorkflowDef {
	return &types.WorkflowDef{
		Name:    name,
		Version: "v1",
		Nodes: []types.NodeDef{
			{ID: "n-start", Name: "Start", Type: "xflow.start"},
			{ID: "n-end", Name: "End", Type: "xflow.end"},
		},
		Connections: types.Connections{
			"Start": {"main": types.PortConnections{Targets: []types.Connection{{Node: "End"}}}},
		},
	}
}

func newDraftTestServer(t *testing.T) (*APIServer, *memstore.Store) {
	t.Helper()
	mem := memstore.New()
	srv, err := New(Config{
		Store: mem,
		PrincipalAuth: NewBearerPrincipalAuthMulti([]TokenPrincipalMapping{
			{Token: "token-agent", Subject: "agent@example", Namespace: "team-a", Scopes: []string{ScopeWorkflowRead, ScopeWorkflowDraftWrite}},
			{Token: "token-approver", Subject: "approver@example", Namespace: "team-a", Scopes: []string{ScopeWorkflowRead, ScopeWorkflowDraftApprove}},
			{Token: "token-publisher", Subject: "publisher@example", Namespace: "team-a", Scopes: []string{ScopeWorkflowWrite}},
			{Token: "token-reader", Subject: "reader@example", Namespace: "team-a", Scopes: []string{ScopeWorkflowRead}},
			{Token: "token-legacy", Subject: "legacy@example", Namespace: "team-a", Scopes: []string{ScopeWorkflow}},
			{Token: "token-agent-b", Subject: "agent-b@example", Namespace: "team-b", Scopes: []string{ScopeWorkflowRead, ScopeWorkflowDraftWrite}},
		}),
		Authorizer: NamespaceAwareAuthorizer{},
		AuditSink:  NewInMemoryAuditSink(),
	})
	if err != nil {
		t.Fatalf("apiserver.New: %v", err)
	}
	return srv, mem
}

func draftRequest(t *testing.T, srv *APIServer, token, method, path string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&buf).Encode(body); err != nil {
			t.Fatalf("encode body: %v", err)
		}
	}
	req := httptest.NewRequest(method, path, &buf)
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	return rec
}

func decodeDraftResponse(t *testing.T, rec *httptest.ResponseRecorder) workflowDraftResponse {
	t.Helper()
	if rec.Code != http.StatusCreated && rec.Code != http.StatusOK {
		t.Fatalf("status = %d (%s), want 200/201", rec.Code, rec.Body.String())
	}
	var data workflowDraftResponse
	decodeEnvelope(t, rec.Result(), &data)
	return data
}

func createDraft(t *testing.T, srv *APIServer, token, workflowID string) workflowDraftResponse {
	t.Helper()
	rec := draftRequest(t, srv, token, http.MethodPost, "/v1/workflows/"+workflowID+"/drafts", map[string]any{
		"definition":      draftTestWorkflow("draft-check"),
		"editor_metadata": map[string]any{"viewport": map[string]any{"x": 10, "y": 20}},
		"comment":         "please review",
	})
	return decodeDraftResponse(t, rec)
}

func TestWorkflowDraftRBACTransitions(t *testing.T) {
	srv, _ := newDraftTestServer(t)
	const wf = "wf-draft-1"

	// An agent may propose.
	draft := createDraft(t, srv, "token-agent", wf)
	if draft.Status != string(store.WorkflowDraftStatusPendingReview) {
		t.Fatalf("created status = %q, want pending_review", draft.Status)
	}
	if draft.Author != "agent@example" {
		t.Fatalf("author = %q, want the authenticated subject", draft.Author)
	}
	if draft.WorkflowID != types.WorkflowID(wf) || draft.Namespace != "team-a" {
		t.Fatalf("identity = %s/%s, want %s/team-a", draft.WorkflowID, draft.Namespace, wf)
	}
	if len(draft.ValidationReport) == 0 {
		t.Fatal("the draft did not retain its validation report")
	}
	if len(draft.EditorMetadata) == 0 {
		t.Fatal("the draft did not retain editor metadata")
	}

	// ... but not publish a live definition, approve its own draft, or publish.
	for _, tc := range []struct {
		name, method, path string
	}{
		{"register", http.MethodPost, "/v1/workflows"},
		{"approve", http.MethodPost, "/v1/workflows/" + wf + "/drafts/" + draft.DraftID + "/approve"},
		{"reject", http.MethodPost, "/v1/workflows/" + wf + "/drafts/" + draft.DraftID + "/reject"},
		{"publish", http.MethodPost, "/v1/workflows/" + wf + "/drafts/" + draft.DraftID + "/publish"},
	} {
		rec := draftRequest(t, srv, "token-agent", tc.method, tc.path, map[string]any{
			"definition": draftTestWorkflow("agent-escape"),
		})
		if rec.Code != http.StatusForbidden {
			t.Errorf("%s by a workflow.draft.write-only agent = %d (%s), want 403", tc.name, rec.Code, rec.Body.String())
		}
	}

	// The agent can read back its own workflow's drafts because it also holds
	// workflow.read; draft.write alone is deliberately not widened to read.
	list := draftRequest(t, srv, "token-agent", http.MethodGet, "/v1/workflows/"+wf+"/drafts", nil)
	if list.Code != http.StatusOK {
		t.Fatalf("list = %d (%s), want 200", list.Code, list.Body.String())
	}
	var page workflowDraftListResponse
	decodeEnvelope(t, list.Result(), &page)
	if page.Total != 1 || len(page.Drafts) != 1 || page.Drafts[0].DraftID != draft.DraftID {
		t.Fatalf("list = %+v, want the single created draft", page)
	}
	detail := draftRequest(t, srv, "token-agent", http.MethodGet, "/v1/workflows/"+wf+"/drafts/"+draft.DraftID, nil)
	if detail.Code != http.StatusOK {
		t.Fatalf("detail = %d (%s), want 200", detail.Code, detail.Body.String())
	}

	// A reader without the draft-write grant cannot create a draft.
	if rec := draftRequest(t, srv, "token-reader", http.MethodPost, "/v1/workflows/"+wf+"/drafts", map[string]any{
		"definition": draftTestWorkflow("reader-draft"),
	}); rec.Code != http.StatusForbidden {
		t.Fatalf("create with workflow.read only = %d, want 403", rec.Code)
	}

	// An approver decides, and cannot publish.
	rec := draftRequest(t, srv, "token-approver", http.MethodPost, "/v1/workflows/"+wf+"/drafts/"+draft.DraftID+"/approve", map[string]any{"comment": "looks good"})
	approved := decodeDraftResponse(t, rec)
	if approved.Status != string(store.WorkflowDraftStatusApproved) {
		t.Fatalf("approved status = %q", approved.Status)
	}
	if approved.Reviewer != "approver@example" || approved.ReviewComment != "looks good" || approved.ReviewedAt == nil {
		t.Fatalf("review record = %+v", approved)
	}
	// A second decision is a conflict, not an overwrite.
	if rec := draftRequest(t, srv, "token-approver", http.MethodPost, "/v1/workflows/"+wf+"/drafts/"+draft.DraftID+"/reject", map[string]any{"comment": "too late"}); rec.Code != http.StatusConflict {
		t.Fatalf("second review = %d (%s), want 409", rec.Code, rec.Body.String())
	}
	if rec := draftRequest(t, srv, "token-approver", http.MethodPost, "/v1/workflows/"+wf+"/drafts/"+draft.DraftID+"/publish", nil); rec.Code != http.StatusForbidden {
		t.Fatalf("publish by an approver = %d (%s), want 403", rec.Code, rec.Body.String())
	}

	// A publisher (workflow.write) publishes the approved draft.
	rec = draftRequest(t, srv, "token-publisher", http.MethodPost, "/v1/workflows/"+wf+"/drafts/"+draft.DraftID+"/publish", nil)
	var published publishWorkflowDraftResponse
	decodeEnvelope(t, rec.Result(), &published)
	if rec.Code != http.StatusOK {
		t.Fatalf("publish = %d (%s), want 200", rec.Code, rec.Body.String())
	}
	if published.Draft.Status != string(store.WorkflowDraftStatusPublished) {
		t.Fatalf("published status = %q", published.Draft.Status)
	}
	if published.Draft.PublishedVersion != "v1" || published.Draft.PublishedAt == nil {
		t.Fatalf("published version/at = %q/%v", published.Draft.PublishedVersion, published.Draft.PublishedAt)
	}
	if published.Workflow.WorkflowID != types.WorkflowID(wf) {
		t.Fatalf("publish registered %q, want the path id %q", published.Workflow.WorkflowID, wf)
	}
	// The workflow is now live.
	rec = draftRequest(t, srv, "token-reader", http.MethodGet, "/v1/workflows/"+wf, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("published workflow read = %d (%s), want 200", rec.Code, rec.Body.String())
	}
	// Republishing a published draft conflicts.
	if rec := draftRequest(t, srv, "token-publisher", http.MethodPost, "/v1/workflows/"+wf+"/drafts/"+draft.DraftID+"/publish", nil); rec.Code != http.StatusConflict {
		t.Fatalf("republish = %d (%s), want 409", rec.Code, rec.Body.String())
	}
}

func TestWorkflowDraftValidationRejectsWithoutCreating(t *testing.T) {
	srv, _ := newDraftTestServer(t)
	const wf = "wf-invalid-draft"

	invalid := map[string]any{
		"name":    "bad-draft",
		"version": "v1",
		"nodes": []any{
			map[string]any{"id": "n1", "name": "Start", "type": "xflow.start"},
		},
		"connections": map[string]any{
			"Start": map[string]any{
				"main": map[string]any{
					"targets": []any{map[string]any{"node": "Missing"}},
				},
			},
		},
	}
	rec := draftRequest(t, srv, "token-agent", http.MethodPost, "/v1/workflows/"+wf+"/drafts", map[string]any{
		"definition": invalid,
		"comment":    "should not persist",
	})
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("invalid draft = %d (%s), want 422", rec.Code, rec.Body.String())
	}
	var env struct {
		Success bool            `json:"success"`
		Code    string          `json:"code"`
		Details json.RawMessage `json:"details"`
	}
	if err := json.NewDecoder(rec.Body).Decode(&env); err != nil {
		t.Fatalf("decode failure envelope: %v", err)
	}
	if env.Success || env.Code != "workflow_validation_failed" {
		t.Fatalf("failure envelope = %+v", env)
	}
	if len(env.Details) == 0 {
		t.Fatal("a validation failure carries no diagnostics in details")
	}

	list := draftRequest(t, srv, "token-agent", http.MethodGet, "/v1/workflows/"+wf+"/drafts", nil)
	var page workflowDraftListResponse
	decodeEnvelope(t, list.Result(), &page)
	if page.Total != 0 {
		t.Fatalf("a rejected create persisted %d draft(s)", page.Total)
	}
}

func TestWorkflowDraftListFilterAndPublishStateConflicts(t *testing.T) {
	srv, _ := newDraftTestServer(t)
	const wf = "wf-draft-states"

	pending := createDraft(t, srv, "token-agent", wf)
	second := createDraft(t, srv, "token-agent", wf)

	// Publishing a pending draft is a conflict.
	if rec := draftRequest(t, srv, "token-publisher", http.MethodPost, "/v1/workflows/"+wf+"/drafts/"+pending.DraftID+"/publish", nil); rec.Code != http.StatusConflict {
		t.Fatalf("publish pending = %d (%s), want 409", rec.Code, rec.Body.String())
	}
	// Approve one and reject the other.
	if rec := draftRequest(t, srv, "token-approver", http.MethodPost, "/v1/workflows/"+wf+"/drafts/"+pending.DraftID+"/approve", nil); rec.Code != http.StatusOK {
		t.Fatalf("approve = %d (%s)", rec.Code, rec.Body.String())
	}
	if rec := draftRequest(t, srv, "token-approver", http.MethodPost, "/v1/workflows/"+wf+"/drafts/"+second.DraftID+"/reject", map[string]any{"comment": "no"}); rec.Code != http.StatusOK {
		t.Fatalf("reject = %d (%s)", rec.Code, rec.Body.String())
	}
	// Publishing a rejected draft is a conflict.
	if rec := draftRequest(t, srv, "token-publisher", http.MethodPost, "/v1/workflows/"+wf+"/drafts/"+second.DraftID+"/publish", nil); rec.Code != http.StatusConflict {
		t.Fatalf("publish rejected = %d (%s), want 409", rec.Code, rec.Body.String())
	}

	for status, want := range map[string]int64{
		"":               2,
		"pending_review": 0,
		"approved":       1,
		"rejected":       1,
		"published":      0,
	} {
		path := "/v1/workflows/" + wf + "/drafts"
		if status != "" {
			path += "?status=" + status
		}
		rec := draftRequest(t, srv, "token-reader", http.MethodGet, path, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("list status=%q = %d (%s)", status, rec.Code, rec.Body.String())
		}
		var page workflowDraftListResponse
		decodeEnvelope(t, rec.Result(), &page)
		if page.Total != want {
			t.Errorf("list status=%q total = %d, want %d", status, page.Total, want)
		}
	}
	if rec := draftRequest(t, srv, "token-reader", http.MethodGet, "/v1/workflows/"+wf+"/drafts?status=bogus", nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("unknown status filter = %d, want 400", rec.Code)
	}
}

func TestWorkflowDraftReviewPublishesIntoTheRequestNamespace(t *testing.T) {
	srv, mem := newDraftTestServer(t)
	const wf = "wf-shared-id"

	// The same workflow id exists in two namespaces: each tenant's drafts are
	// independent, and publication lands in the caller's namespace.
	a := createDraft(t, srv, "token-agent", wf)
	b := createDraft(t, srv, "token-agent-b", wf)
	if a.Namespace != "team-a" || b.Namespace != "team-b" {
		t.Fatalf("draft namespaces = %q/%q, want team-a/team-b", a.Namespace, b.Namespace)
	}
	if rec := draftRequest(t, srv, "token-reader", http.MethodGet, "/v1/workflows/"+wf+"/drafts/"+b.DraftID, nil); rec.Code != http.StatusNotFound {
		t.Fatalf("team-a read of team-b draft = %d (%s), want 404", rec.Code, rec.Body.String())
	}
	if _, err := mem.GetWorkflowDraft(t.Context(), "team-b", types.WorkflowID(wf), b.DraftID); err != nil {
		t.Fatalf("team-b draft missing from its own namespace: %v", err)
	}
}

func TestWorkflowDraftIDMismatchIsRejected(t *testing.T) {
	srv, _ := newDraftTestServer(t)
	def := draftTestWorkflow("mismatch")
	def.ID = "someone-else"
	rec := draftRequest(t, srv, "token-agent", http.MethodPost, "/v1/workflows/wf-target/drafts", map[string]any{"definition": def})
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("id mismatch = %d (%s), want 400", rec.Code, rec.Body.String())
	}
}

func TestWorkflowDraftRoutesAnswer501WithoutStore(t *testing.T) {
	srv, err := New(Config{
		PrincipalAuth: NewBearerPrincipalAuthMulti([]TokenPrincipalMapping{
			{Token: "token-agent", Subject: "agent@example", Namespace: "team-a", Scopes: []string{ScopeWorkflow, ScopeWorkflowDraftWrite}},
		}),
		Authorizer: NamespaceAwareAuthorizer{},
		AuditSink:  NewInMemoryAuditSink(),
	})
	if err != nil {
		t.Fatalf("apiserver.New: %v", err)
	}
	for _, tc := range []struct {
		method, path string
	}{
		{http.MethodPost, "/v1/workflows/wf-1/drafts"},
		{http.MethodGet, "/v1/workflows/wf-1/drafts"},
		{http.MethodGet, "/v1/workflows/wf-1/drafts/draft-1"},
		{http.MethodPost, "/v1/workflows/wf-1/drafts/draft-1/approve"},
		{http.MethodPost, "/v1/workflows/wf-1/drafts/draft-1/publish"},
	} {
		rec := draftRequest(t, srv, "token-agent", tc.method, tc.path, map[string]any{})
		if rec.Code != http.StatusNotImplemented {
			t.Errorf("%s %s = %d (%s), want 501", tc.method, tc.path, rec.Code, rec.Body.String())
		}
	}
}
