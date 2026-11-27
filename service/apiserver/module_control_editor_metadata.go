package apiserver

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"

	"github.com/xbcio/xflow/backend"
	"github.com/xbcio/xflow/types"
)

// MaxEditorMetadataBytes bounds the JSON-encoded size of one WorkflowDef's
// editor_metadata object. There is no general request body size limit on the
// workflow registration routes today (POST/PUT /v1/workflows decode straight
// off r.Body), so editor_metadata gets a dedicated cap rather than inheriting
// one. 1 MiB comfortably covers a canvas of several thousand positioned nodes
// plus notes and UI state, while still bounding a pathological payload well
// under the kind of size that would strain the registry's Redis hash.
const MaxEditorMetadataBytes = 1 << 20

// errEditorMetadataTooLarge is wrapped by validateEditorMetadataSize so HTTP
// handlers can map it to a 400 the same way they map a compile error, without
// a type assertion.
var errEditorMetadataTooLarge = errors.New("editor_metadata exceeds the maximum allowed size")

// validateEditorMetadataSize rejects an editor_metadata object whose encoded
// JSON form exceeds MaxEditorMetadataBytes. nil is always valid.
func validateEditorMetadataSize(md *types.WorkflowEditorMetadata) error {
	if md == nil {
		return nil
	}
	data, err := json.Marshal(md)
	if err != nil {
		return fmt.Errorf("encode editor_metadata: %w", err)
	}
	if len(data) > MaxEditorMetadataBytes {
		return fmt.Errorf("%w: %d bytes (max %d)", errEditorMetadataTooLarge, len(data), MaxEditorMetadataBytes)
	}
	return nil
}

// workflowDefinitionWithMetadata is the wire shape of POST/PUT /v1/workflows
// (and PUT /v1/workflows/{id}) request bodies and the GET/PUT response
// bodies: every current WorkflowDef field, flattened by embedding, plus an
// optional sibling editor_metadata object (ADR-D4 §2.3/§4, D2).
//
// EditorMetadata deliberately is NOT a field on types.WorkflowDef itself: the
// runtime hash (workflowhash.Runtime) walks WorkflowDef directly, and adding
// a field there would need an explicit exclusion the same way Description and
// the per-node editor fields once did. Keeping it on a wrapper means the
// hash's input type never has to know editor metadata exists.
type workflowDefinitionWithMetadata struct {
	*types.WorkflowDef
	EditorMetadata *types.WorkflowEditorMetadata `json:"editor_metadata,omitempty"`
}

// decodeWorkflowDefinitionWithMetadata decodes body into a WorkflowDef plus
// its optional editor_metadata sibling, enforcing MaxEditorMetadataBytes
// before any other validation. decodeJSON's own JSON-syntax error path is
// reused (bad_request / "invalid JSON"); only the size check gets a
// dedicated, named failure the caller can distinguish.
func decodeWorkflowDefinitionWithMetadata(w http.ResponseWriter, r *http.Request) (*types.WorkflowDef, *types.WorkflowEditorMetadata, bool) {
	var body workflowDefinitionWithMetadata
	body.WorkflowDef = &types.WorkflowDef{}
	if !decodeJSON(w, r, &body) {
		return nil, nil, false
	}
	if err := validateEditorMetadataSize(body.EditorMetadata); err != nil {
		writeFail(w, r, http.StatusBadRequest, "editor_metadata_too_large", err.Error())
		return nil, nil, false
	}
	return body.WorkflowDef, body.EditorMetadata, true
}

// workflowResponseBody builds the GET/PUT/POST response wire shape: rec's
// definition with its stored editor metadata attached. Namespace-scoped
// read checks and 404 mapping happen in the caller; this only shapes the body.
func workflowResponseBody(rec backend.WorkflowRecord) workflowDefinitionWithMetadata {
	return workflowDefinitionWithMetadata{WorkflowDef: rec.Definition, EditorMetadata: rec.EditorMetadata}
}

// Workflow read views accepted by GET /v1/workflows/{id}?view=...
const (
	// WorkflowViewFull is the default: the definition plus editor_metadata.
	WorkflowViewFull = "full"
	// WorkflowViewSummary is the lightweight call contract: identity, entry
	// nodes, and the Params JSON Schema, without editor_metadata or the graph.
	WorkflowViewSummary = "summary"
	// WorkflowViewDef is the raw WorkflowDef without editor_metadata.
	WorkflowViewDef = "def"
)

// parseWorkflowView validates the ?view= query parameter. An absent or empty
// value is the historical full response.
func parseWorkflowView(r *http.Request) (string, bool) {
	switch view := r.URL.Query().Get("view"); view {
	case "", WorkflowViewFull:
		return WorkflowViewFull, true
	case WorkflowViewSummary:
		return WorkflowViewSummary, true
	case WorkflowViewDef:
		return WorkflowViewDef, true
	default:
		return "", false
	}
}

// workflowSummaryView is GET /v1/workflows/{id}?view=summary's data payload.
// It is deliberately free of the (up to 1 MiB) editor_metadata blob and the
// raw node graph, and exposes exactly what a caller needs to invoke or
// discover the workflow: its identity, its callable entry nodes, and its
// input schema.
type workflowSummaryView struct {
	ID           types.WorkflowID `json:"id"`
	Name         string           `json:"name"`
	Version      string           `json:"version"`
	Description  string           `json:"description"`
	EntryNodes   []string         `json:"entry_nodes"`
	ParamsSchema map[string]any   `json:"params_schema"`
}

// workflowSummaryBody projects rec into the summary view.
func workflowSummaryBody(rec backend.WorkflowRecord) workflowSummaryView {
	def := rec.Definition
	if def == nil {
		def = &types.WorkflowDef{}
	}
	id := rec.ID
	if id == "" {
		id = types.WorkflowID(def.ID)
	}
	name := def.Name
	if name == "" {
		name = rec.Name
	}
	version := def.Version
	if version == "" {
		version = rec.Version
	}
	return workflowSummaryView{
		ID:           id,
		Name:         name,
		Version:      version,
		Description:  def.Description,
		EntryNodes:   workflowEntryNodes(rec),
		ParamsSchema: workflowParamsSchema(def.Params),
	}
}

// workflowEntryNodes lists the nodes a caller may pass as an explicit entry
// (`Invoke`). The compiled graph is authoritative: its entry set is exactly
// xflow.start plus trigger nodes. A record without a compiled graph (a legacy
// payload) falls back to the same two node kinds from the definition.
func workflowEntryNodes(rec backend.WorkflowRecord) []string {
	entries := make([]string, 0)
	if g := rec.Graph; g != nil {
		for i := 0; i < g.NodeCount(); i++ {
			name := g.NodeName(i)
			if idx, ok := g.EntryIndex(name); ok && idx == i {
				entries = append(entries, name)
			}
		}
		return entries
	}
	if rec.Definition == nil {
		return entries
	}
	for _, node := range rec.Definition.Nodes {
		if node.Type == "xflow.start" || node.Kind == types.NodeKindTrigger {
			entries = append(entries, node.Name)
		}
	}
	return entries
}

// workflowParamsSchema projects WorkflowDef.Params into a standard JSON Schema
// object. ParamDef supports string/number/boolean/object/array; `default`
// becomes the property default and the two enforced numeric validation bounds
// map to minimum/maximum.
func workflowParamsSchema(params map[string]types.ParamDef) map[string]any {
	properties := make(map[string]any, len(params))
	required := make([]string, 0, len(params))
	names := make([]string, 0, len(params))
	for name := range params {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		def := params[name]
		property := make(map[string]any, 4)
		if def.Type != "" {
			property["type"] = def.Type
		}
		if def.Default != nil {
			property["default"] = def.Default
		}
		if def.DisplayName != "" {
			property["title"] = def.DisplayName
		}
		if min, ok := def.Validation["min"]; ok {
			property["minimum"] = min
		}
		if max, ok := def.Validation["max"]; ok {
			property["maximum"] = max
		}
		properties[name] = property
		if def.Required {
			required = append(required, name)
		}
	}
	schema := map[string]any{
		"type":       "object",
		"properties": properties,
	}
	if len(required) > 0 {
		schema["required"] = required
	}
	return schema
}
