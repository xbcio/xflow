package main

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
)

func TestWorkflowDraftCommands(t *testing.T) {
	testEnv(t)

	var createBody map[string]any
	srv := serverWithToken(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/workflows/wf-1/drafts":
			_ = json.NewDecoder(r.Body).Decode(&createBody)
			writeEnvelope(w, http.StatusCreated, map[string]any{
				"draft_id": "draft-1", "workflow_id": "wf-1", "namespace": "team-a",
				"status": "pending_review", "author": "agent",
				"definition": map[string]any{"name": "draft-check"},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/workflows/wf-1/drafts":
			writeEnvelope(w, http.StatusOK, map[string]any{
				"drafts": []any{map[string]any{
					"draft_id": "draft-1", "workflow_id": "wf-1", "status": "pending_review",
					"definition": map[string]any{"name": "draft-check"},
				}},
				"total": 1, "page": 1, "page_size": 20,
			})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/workflows/wf-1/drafts/draft-1":
			writeEnvelope(w, http.StatusOK, map[string]any{
				"draft_id": "draft-1", "workflow_id": "wf-1", "status": "pending_review",
				"definition": map[string]any{"name": "draft-check"},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/workflows/wf-1/drafts/draft-1/approve":
			writeEnvelope(w, http.StatusOK, map[string]any{
				"draft_id": "draft-1", "workflow_id": "wf-1", "status": "approved",
				"definition": map[string]any{"name": "draft-check"},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/workflows/wf-1/drafts/draft-1/reject":
			writeEnvelope(w, http.StatusOK, map[string]any{
				"draft_id": "draft-1", "workflow_id": "wf-1", "status": "rejected",
				"definition": map[string]any{"name": "draft-check"},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/workflows/wf-1/drafts/draft-1/publish":
			writeEnvelope(w, http.StatusOK, map[string]any{
				"draft": map[string]any{
					"draft_id": "draft-1", "workflow_id": "wf-1", "status": "published",
					"published_version": "v1", "definition": map[string]any{"name": "draft-check"},
				},
				"workflow": map[string]any{"workflow_id": "wf-1"},
			})
		default:
			writeErrorEnvelope(w, http.StatusNotFound, "route_not_found", "no route")
		}
	})

	yamlDoc := `
name: draft-check
version: v1
nodes:
  - id: n1
    name: Start
    type: xflow.start
  - id: n2
    name: End
    type: xflow.end
connections:
  Start:
    main:
      targets:
        - node: End
editor_metadata:
  viewport:
    x: 10
    y: 20
`
	code, stdout, stderr := runCmd(t, yamlDoc, "workflow", "draft", "create", "wf-1", "-f", "-", "--comment", "please review", "--api", srv.URL)
	if code != exitOK {
		t.Fatalf("create code=%d stderr=%s", code, stderr)
	}
	created := mustJSON(t, stdout)
	if created["draft_id"] != "draft-1" || created["status"] != "pending_review" {
		t.Fatalf("created = %v", created)
	}
	if _, ok := createBody["definition"].(map[string]any); !ok {
		t.Fatalf("create body has no definition: %v", createBody)
	}
	if _, ok := createBody["editor_metadata"].(map[string]any); !ok {
		t.Fatalf("create body has no editor_metadata: %v", createBody)
	}
	if createBody["comment"] != "please review" {
		t.Fatalf("create comment = %v", createBody["comment"])
	}

	code, stdout, stderr = runCmd(t, "", "workflow", "draft", "list", "wf-1", "--status", "pending_review", "--api", srv.URL)
	if code != exitOK {
		t.Fatalf("list code=%d stderr=%s", code, stderr)
	}
	if list := mustJSON(t, stdout); list["total"] != json.Number("1") {
		t.Fatalf("list = %v", list)
	}

	code, stdout, stderr = runCmd(t, "", "workflow", "draft", "get", "wf-1", "draft-1", "--api", srv.URL)
	if code != exitOK || !strings.Contains(stdout, "draft-1") {
		t.Fatalf("get code=%d stdout=%s stderr=%s", code, stdout, stderr)
	}

	// A mutating transition without -y is refused before any request is sent.
	if code, _, stderr := runCmd(t, "", "workflow", "draft", "approve", "wf-1", "draft-1", "--api", srv.URL); code != exitUsage {
		t.Fatalf("approve without -y code=%d stderr=%s", code, stderr)
	}

	code, stdout, stderr = runCmd(t, "", "workflow", "draft", "approve", "wf-1", "draft-1", "-y", "--comment", "looks good", "--api", srv.URL)
	if code != exitOK || mustJSON(t, stdout)["status"] != "approved" {
		t.Fatalf("approve code=%d stdout=%s stderr=%s", code, stdout, stderr)
	}
	code, stdout, stderr = runCmd(t, "", "workflow", "draft", "reject", "wf-1", "draft-1", "-y", "--api", srv.URL)
	if code != exitOK || mustJSON(t, stdout)["status"] != "rejected" {
		t.Fatalf("reject code=%d stdout=%s stderr=%s", code, stdout, stderr)
	}
	code, stdout, stderr = runCmd(t, "", "workflow", "draft", "publish", "wf-1", "draft-1", "-y", "--api", srv.URL)
	if code != exitOK {
		t.Fatalf("publish code=%d stdout=%s stderr=%s", code, stdout, stderr)
	}
	published := mustJSON(t, stdout)
	draft, _ := published["draft"].(map[string]any)
	if draft["status"] != "published" || draft["published_version"] != "v1" {
		t.Fatalf("published draft = %v", draft)
	}
}

func TestWorkflowDraftCommandTree(t *testing.T) {
	testEnv(t)
	a := newApp(strings.NewReader(""), nil, nil)
	root := a.newRootCommand()
	wf, _, err := root.Find([]string{"workflow", "draft"})
	if err != nil {
		t.Fatalf("workflow draft: %v", err)
	}
	for _, name := range []string{"create", "list", "get", "approve", "reject", "publish"} {
		if _, _, err := wf.Find([]string{name}); err != nil {
			t.Fatalf("draft missing %s: %v", name, err)
		}
	}
}
