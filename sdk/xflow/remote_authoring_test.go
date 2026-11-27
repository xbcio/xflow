package xflow

import (
	"context"
	"net/http"
	"testing"

	"github.com/xbcio/xflow/types"
)

func TestRemoteValidateWorkflowSendsStrictWrapper(t *testing.T) {
	f := newRemoteFakeServer(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		writeRemoteOK(t, w, http.StatusOK, map[string]any{"valid": false, "compile_errors": []any{}})
	})
	r := newRemoteForTest(t, f)

	def := &types.WorkflowDef{Name: "wf", Nodes: []types.NodeDef{{Name: "n", Type: "xflow.end"}}}
	out, err := r.ValidateWorkflow(context.Background(), def)
	if err != nil {
		t.Fatalf("ValidateWorkflow: %v", err)
	}
	if len(out) == 0 {
		t.Fatal("ValidateWorkflow returned no payload")
	}
	calls := f.calls()
	if len(calls) != 1 || calls[0].method != http.MethodPost || calls[0].path != "/v1/workflows/validate" {
		t.Fatalf("request was %+v, want POST /v1/workflows/validate", calls)
	}
	body := decodeRemoteBody(t, calls[0].body)
	if body["strict"] != true {
		t.Fatalf("body.strict = %v, want true", body["strict"])
	}
	if _, ok := body["workflow"]; !ok {
		t.Fatalf("body.workflow missing: %v", body)
	}
}

func TestRemoteNodeTypeJSONSchemaProjection(t *testing.T) {
	f := newRemoteFakeServer(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		writeRemoteOK(t, w, http.StatusOK, map[string]any{"node_type": "xflow.http", "schema": map[string]any{"type": "object"}})
	})
	r := newRemoteForTest(t, f)

	if _, err := r.ListNodeTypesJSONSchema(context.Background(), "team-a"); err != nil {
		t.Fatalf("ListNodeTypesJSONSchema: %v", err)
	}
	if _, err := r.GetNodeTypeJSONSchema(context.Background(), "xflow.http", 2); err != nil {
		t.Fatalf("GetNodeTypeJSONSchema: %v", err)
	}
	calls := f.calls()
	if len(calls) != 2 {
		t.Fatalf("calls = %d, want 2", len(calls))
	}
	if calls[0].path != "/v1/node-types" || calls[0].query.Get("format") != "jsonschema" || calls[0].query.Get("namespace") != "team-a" {
		t.Errorf("list request = %s?%s", calls[0].path, calls[0].uri)
	}
	if calls[1].path != "/v1/node-types/xflow.http" || calls[1].query.Get("format") != "jsonschema" || calls[1].query.Get("version") != "2" {
		t.Errorf("get request = %s?%s", calls[1].path, calls[1].uri)
	}
}

func TestRemoteDiscoveryDocuments(t *testing.T) {
	f := newRemoteFakeServer(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		writeRemoteOK(t, w, http.StatusOK, map[string]any{"ok": true})
	})
	r := newRemoteForTest(t, f)

	if _, err := r.GetWorkflowSchema(context.Background()); err != nil {
		t.Fatalf("GetWorkflowSchema: %v", err)
	}
	if _, err := r.GetExpressionReference(context.Background()); err != nil {
		t.Fatalf("GetExpressionReference: %v", err)
	}
	calls := f.calls()
	if calls[0].path != "/v1/schemas/workflow.json" || calls[1].path != "/v1/expressions/reference" {
		t.Fatalf("paths = %q, %q", calls[0].path, calls[1].path)
	}
}
