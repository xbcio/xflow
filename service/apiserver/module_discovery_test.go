package apiserver

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestListNodeTypesJSONSchemaFormat(t *testing.T) {
	mux := nodeTypesMux(&workflowControlModule{nodeDescriptors: builtinDescriptors})
	rec := getNodeTypes(t, mux, "/v1/node-types?format=jsonschema", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d: %s", rec.Code, rec.Body.String())
	}
	var resp nodeTypesJSONSchemaResponse
	if err := json.Unmarshal(envelopeData(t, rec), &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.NodeTypes) == 0 {
		t.Fatal("no node types in the jsonschema projection")
	}
	for _, nt := range resp.NodeTypes {
		assertCleanJSONSchema(t, nt.NodeType, nt.Schema)
	}
	// xflow.wait's visible/required conditions must be prose, not keywords.
	var wait map[string]any
	for _, nt := range resp.NodeTypes {
		if nt.NodeType == "xflow.wait" {
			wait = nt.Schema
		}
	}
	if wait == nil {
		t.Fatal("xflow.wait missing")
	}
	duration, ok := wait["properties"].(map[string]any)["duration"].(map[string]any)
	if !ok {
		t.Fatal("xflow.wait.duration missing")
	}
	desc, _ := duration["description"].(string)
	for _, want := range []string{"Shown when", "Required when"} {
		if !strings.Contains(desc, want) {
			t.Errorf("duration description %q does not render %q", desc, want)
		}
	}
	if _, ok := duration["visible_when"]; ok {
		t.Error("clean schema leaked visible_when")
	}
}

func TestGetNodeTypeJSONSchemaFormat(t *testing.T) {
	mux := nodeTypesMux(&workflowControlModule{nodeDescriptors: builtinDescriptors})
	rec := getNodeTypes(t, mux, "/v1/node-types/xflow.wait?format=jsonschema", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d: %s", rec.Code, rec.Body.String())
	}
	var schema map[string]any
	if err := json.Unmarshal(envelopeData(t, rec), &schema); err != nil {
		t.Fatal(err)
	}
	assertCleanJSONSchema(t, "xflow.wait", schema)
	if got, _ := schema["type"].(string); got != "object" {
		t.Fatalf("type = %q, want object", got)
	}
}

func TestNodeTypesFormatInvalid(t *testing.T) {
	mux := nodeTypesMux(&workflowControlModule{nodeDescriptors: builtinDescriptors})
	for _, path := range []string{
		"/v1/node-types?format=openapi",
		"/v1/node-types/xflow.wait?format=openapi",
	} {
		rec := getNodeTypes(t, mux, path, nil)
		if rec.Code != http.StatusBadRequest || envelopeCode(t, rec) != "node_types_format_invalid" {
			t.Errorf("%s: status %d body %s, want 400 node_types_format_invalid", path, rec.Code, rec.Body.String())
		}
	}
}

func TestNodeTypesAgentSafeFilter(t *testing.T) {
	mux := nodeTypesMux(&workflowControlModule{nodeDescriptors: builtinDescriptors})

	all := listNodeTypeSchemas(t, mux, "/v1/node-types")
	has := func(schemas []nodeFormSchema, typ string) bool {
		_, ok := findNodeTypeSchema(schemas, typ, 1)
		return ok
	}
	if !has(all, "xflow.trigger.redis") || !has(all, "xflow.supply.http") {
		t.Fatalf("baseline list is missing the high-risk types: %d entries", len(all))
	}

	filtered := listNodeTypeSchemas(t, mux, "/v1/node-types?agent_safe=true")
	if has(filtered, "xflow.trigger.redis") || has(filtered, "xflow.trigger.kafka") || has(filtered, "xflow.supply.http") {
		t.Fatal("agent_safe=true did not filter the default denied node types")
	}
	if !has(filtered, "xflow.http") || !has(filtered, "xflow.supply.static") {
		t.Fatal("agent_safe=true filtered an allowed type")
	}

	if rec := getNodeTypes(t, mux, "/v1/node-types/xflow.trigger.redis?agent_safe=true", nil); rec.Code != http.StatusNotFound {
		t.Errorf("denied by-type read: status %d, want 404", rec.Code)
	}
	if rec := getNodeTypes(t, mux, "/v1/node-types?agent_safe=maybe", nil); rec.Code != http.StatusBadRequest {
		t.Errorf("invalid agent_safe: status %d, want 400", rec.Code)
	}
}

func TestWorkflowSchemaEndpoint(t *testing.T) {
	mux := nodeTypesMux(&workflowControlModule{nodeDescriptors: builtinDescriptors})
	rec := getNodeTypes(t, mux, "/v1/schemas/workflow.json", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d: %s", rec.Code, rec.Body.String())
	}
	etag := rec.Header().Get("ETag")
	if !strings.HasPrefix(etag, `"sha256:`) {
		t.Fatalf("ETag = %q, want a strong sha256 validator", etag)
	}
	var schema map[string]any
	if err := json.Unmarshal(envelopeData(t, rec), &schema); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"nodes", "connections", "settings", "options", "credentials", "node_templates", "params", "context"} {
		if _, ok := schema["properties"].(map[string]any)[key]; !ok {
			t.Errorf("workflow schema missing property %q", key)
		}
	}
	if rec := getNodeTypes(t, mux, "/v1/schemas/workflow.json", http.Header{"If-None-Match": {etag}}); rec.Code != http.StatusNotModified {
		t.Errorf("If-None-Match: status %d, want 304", rec.Code)
	}
}

func TestExpressionReferenceEndpoint(t *testing.T) {
	mux := nodeTypesMux(&workflowControlModule{nodeDescriptors: builtinDescriptors})
	rec := getNodeTypes(t, mux, "/v1/expressions/reference", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d: %s", rec.Code, rec.Body.String())
	}
	var ref struct {
		Syntax struct {
			Expression string   `json:"expression"`
			Notes      []string `json:"notes"`
		} `json:"syntax"`
		ContextRoots []struct {
			Name string `json:"name"`
		} `json:"context_roots"`
		LoopRoots []struct {
			Name string `json:"name"`
		} `json:"loop_roots"`
		Functions []string `json:"functions"`
	}
	if err := json.Unmarshal(envelopeData(t, rec), &ref); err != nil {
		t.Fatal(err)
	}
	if ref.Syntax.Expression == "" || len(ref.Syntax.Notes) == 0 {
		t.Fatal("syntax section is incomplete")
	}
	rootNames := map[string]bool{}
	for _, r := range ref.ContextRoots {
		rootNames[r.Name] = true
	}
	for _, want := range []string{"$input", "$nodes", "$vars", "$config", "$params", "$runtime", "$supplies", "$execution", "$workflow"} {
		if !rootNames[want] {
			t.Errorf("missing context root %q", want)
		}
	}
	loop := map[string]bool{}
	for _, r := range ref.LoopRoots {
		loop[r.Name] = true
	}
	for _, want := range []string{"$item", "$index", "$items", "$child"} {
		if !loop[want] {
			t.Errorf("missing loop root %q", want)
		}
	}
	if len(ref.Functions) == 0 {
		t.Fatal("functions list is empty")
	}
	found := false
	for _, fn := range ref.Functions {
		if fn == "sprintf" {
			found = true
		}
	}
	if !found {
		t.Error("functions list does not include the registered sprintf")
	}
}

// assertCleanJSONSchema walks a schema and rejects every keyword outside the
// Structured Outputs subset this endpoint promises.
func assertCleanJSONSchema(t *testing.T, typ string, schema map[string]any) {
	t.Helper()
	allowed := map[string]bool{
		"type": true, "properties": true, "required": true, "enum": true,
		"items": true, "additionalProperties": true, "description": true,
	}
	for key := range schema {
		if !allowed[key] {
			t.Errorf("%s: schema carries unsupported keyword %q", typ, key)
		}
	}
	properties, _ := schema["properties"].(map[string]any)
	for name, raw := range properties {
		child, ok := raw.(map[string]any)
		if !ok {
			t.Errorf("%s.%s: property is %T, want object", typ, name, raw)
			continue
		}
		for key := range child {
			if !allowed[key] {
				t.Errorf("%s.%s: schema carries unsupported keyword %q", typ, name, key)
			}
		}
		if items, ok := child["items"].(map[string]any); ok {
			for key := range items {
				if !allowed[key] {
					t.Errorf("%s.%s.items: schema carries unsupported keyword %q", typ, name, key)
				}
			}
		}
	}
}

// TestValidateEndpointDetectsBuiltinOutputFieldTypo proves the descriptor
// OutputSchema fallback is wired into the validate route: a definition that
// references the real xflow.http output as statusCode (the runtime key is
// status) is rejected without the definition declaring output_schema.
func TestValidateEndpointDetectsBuiltinOutputFieldTypo(t *testing.T) {
	mux := nodeTypesMux(&workflowControlModule{nodeDescriptors: builtinDescriptors})
	def := map[string]any{
		"name": "typo",
		"nodes": []any{
			map[string]any{"name": "fetch", "type": "xflow.http", "parameters": map[string]any{"url": "https://example.com"}},
			map[string]any{"name": "use", "type": "xflow.if", "parameters": map[string]any{"condition": "$nodes['fetch'].statusCode == 200"}},
		},
		"connections": map[string]any{
			"fetch": map[string]any{"main": map[string]any{"targets": []any{map[string]any{"node": "use"}}}},
		},
	}
	raw, err := json.Marshal(def)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/workflows/validate", strings.NewReader(string(raw)))
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d: %s", rec.Code, rec.Body.String())
	}
	var resp validateWorkflowResponse
	if err := json.Unmarshal(envelopeData(t, rec), &resp); err != nil {
		t.Fatal(err)
	}
	if resp.Valid {
		t.Fatalf("validate accepted the statusCode typo: %+v", resp)
	}
	found := false
	for _, e := range resp.CompileErrors {
		if strings.Contains(e.Message, "statusCode") {
			found = true
		}
	}
	if !found {
		t.Fatalf("no output_schema_ref diagnostic for statusCode: %+v", resp.CompileErrors)
	}

	// The accurate key passes.
	def["nodes"].([]any)[1].(map[string]any)["parameters"] = map[string]any{"condition": "$nodes['fetch'].status == 200"}
	raw, _ = json.Marshal(def)
	req = httptest.NewRequest(http.MethodPost, "/v1/workflows/validate", strings.NewReader(string(raw)))
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if err := json.Unmarshal(envelopeData(t, rec), &resp); err != nil {
		t.Fatal(err)
	}
	if !resp.Valid {
		t.Fatalf("validate rejected the accurate status key: %+v", resp)
	}
}
