package apiserver

import (
	"encoding/json"
	"io"
	"net/http"
	"testing"

	"github.com/xbcio/xflow/types"
)

// viewTestWorkflow has one explicit entry (xflow.start), one params schema with
// a required string and an optional numeric bound, and editor metadata — so the
// three projections are visibly different.
func viewTestWorkflow(name string) *types.WorkflowDef {
	return &types.WorkflowDef{
		Name:        name,
		Version:     "v3",
		Description: "Order enrichment",
		Params: map[string]types.ParamDef{
			"order_id": {Type: "string", Required: true, DisplayName: "Order ID"},
			"amount": {
				Type: "number", Default: 10.0, DisplayName: "Amount",
				Validation: map[string]any{"min": 0.0, "max": 100.0},
			},
		},
		Nodes: []types.NodeDef{
			{ID: "n-start", Name: "start", Type: "xflow.start"},
			{ID: "n-wait", Name: "wait", Type: "xflow.wait", Parameters: map[string]any{"signal_name": "go"}},
		},
		Connections: types.Connections{
			"start": {"main": types.PortConnections{Targets: []types.Connection{{Node: "wait", Input: "main"}}}},
		},
	}
}

func registerViewWorkflow(t *testing.T) (string, string) {
	t.Helper()
	srv, _ := newRegisterTestServer(t)
	md := &types.WorkflowEditorMetadata{Positions: map[string]types.Position{"n-start": {X: 5}}}
	resp := postWorkflows(t, srv.URL, "tok-full", workflowWithMetadata{WorkflowDef: viewTestWorkflow("view-test"), EditorMetadata: md})
	var out registerWorkflowResponse
	decodeRegisterData(t, resp, &out)
	_ = resp.Body.Close()
	return srv.URL, string(out.WorkflowID)
}

func getWorkflowView(t *testing.T, base, id, query string) (*http.Response, map[string]json.RawMessage) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, base+"/v1/workflows/"+id+query, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer tok-full")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", query, err)
	}
	raw, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("read GET %s: %v", query, err)
	}
	var body map[string]json.RawMessage
	if err := json.Unmarshal(raw, &body); err != nil {
		t.Fatalf("decode GET %s: %v (%s)", query, err, raw)
	}
	return resp, body
}

func TestGetWorkflowSummaryView(t *testing.T) {
	base, id := registerViewWorkflow(t)

	resp, body := getWorkflowView(t, base, id, "?view=summary")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	for _, omitted := range []string{"editor_metadata", "nodes", "connections"} {
		if _, ok := body[omitted]; ok {
			t.Errorf("summary response carries %q, want it stripped", omitted)
		}
	}
	var summary workflowSummaryView
	if err := json.Unmarshal(body["data"], &summary); err != nil {
		t.Fatalf("decode summary: %v", err)
	}
	if summary.ID != types.WorkflowID(id) || summary.Name != "view-test" || summary.Version != "v3" {
		t.Fatalf("summary identity = %+v", summary)
	}
	if summary.Description != "Order enrichment" {
		t.Errorf("description = %q", summary.Description)
	}
	if len(summary.EntryNodes) != 1 || summary.EntryNodes[0] != "start" {
		t.Errorf("entry_nodes = %v, want [start]", summary.EntryNodes)
	}
	if summary.ParamsSchema["type"] != "object" {
		t.Errorf("params_schema.type = %v, want object", summary.ParamsSchema["type"])
	}
	properties, ok := summary.ParamsSchema["properties"].(map[string]any)
	if !ok {
		t.Fatalf("params_schema.properties = %#v", summary.ParamsSchema["properties"])
	}
	orderID := properties["order_id"].(map[string]any)
	if orderID["type"] != "string" || orderID["title"] != "Order ID" {
		t.Errorf("order_id schema = %#v", orderID)
	}
	amount := properties["amount"].(map[string]any)
	if amount["type"] != "number" || amount["default"] != 10.0 {
		t.Errorf("amount schema = %#v", amount)
	}
	if amount["minimum"] != 0.0 || amount["maximum"] != 100.0 {
		t.Errorf("amount bounds = %#v, want minimum/maximum", amount)
	}
	required, ok := summary.ParamsSchema["required"].([]any)
	if !ok || len(required) != 1 || required[0] != "order_id" {
		t.Errorf("params_schema.required = %#v, want [order_id]", summary.ParamsSchema["required"])
	}
}

func TestGetWorkflowDefViewStripsEditorMetadata(t *testing.T) {
	base, id := registerViewWorkflow(t)

	resp, body := getWorkflowView(t, base, id, "?view=def")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if _, ok := body["editor_metadata"]; ok {
		t.Fatal("def view carries editor_metadata, want it stripped")
	}
	var def types.WorkflowDef
	if err := json.Unmarshal(body["data"], &def); err != nil {
		t.Fatalf("decode def: %v", err)
	}
	if def.Name != "view-test" || len(def.Nodes) != 2 || len(def.Connections) != 1 {
		t.Fatalf("def view = %+v, want the full definition without metadata", def)
	}
}

func TestGetWorkflowFullViewKeepsEditorMetadata(t *testing.T) {
	base, id := registerViewWorkflow(t)

	for _, query := range []string{"", "?view=full"} {
		resp, body := getWorkflowView(t, base, id, query)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%q status = %d, want 200", query, resp.StatusCode)
		}
		var full map[string]any
		if err := json.Unmarshal(body["data"], &full); err != nil {
			t.Fatalf("%q decode: %v", query, err)
		}
		if full["editor_metadata"] == nil {
			t.Errorf("%q response lost editor_metadata", query)
		}
		if full["nodes"] == nil || full["connections"] == nil {
			t.Errorf("%q response lost the graph", query)
		}
	}
}

func TestGetWorkflowRejectsUnknownView(t *testing.T) {
	base, id := registerViewWorkflow(t)

	resp, body := getWorkflowView(t, base, id, "?view=graph")
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", resp.StatusCode)
	}
	var code string
	if err := json.Unmarshal(body["code"], &code); err != nil {
		t.Fatalf("decode code: %v", err)
	}
	if code != "workflow_view_invalid" {
		t.Fatalf("code = %q, want workflow_view_invalid", code)
	}
	var retryable bool
	if err := json.Unmarshal(body["retryable"], &retryable); err != nil {
		t.Fatalf("retryable absent or invalid: %v", err)
	}
	if retryable {
		t.Error("retryable = true, want false for an invalid view")
	}
}
