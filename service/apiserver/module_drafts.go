package apiserver

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/xbcio/xflow/backend"
	"github.com/xbcio/xflow/internal/netguard"
	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/store"
	"github.com/xbcio/xflow/types"
)

// Workflow draft approval flow (ADR-D4).
//
// An orchestration agent submits a draft instead of a live definition. The
// server validates it strictly, records the validation report, and parks it in
// pending_review. A human reviewer (workflow.draft.approve) approves or rejects
// it; only a principal that can already publish definitions (workflow.write)
// may turn an approved draft into the live workflow. The three steps use three
// different scopes on purpose: the agent that wrote the draft is never the
// principal that approves it, and the approver is never automatically allowed
// to publish.

// workflowDraftCreateRequest is the POST /v1/workflows/{id}/drafts body.
//
// The canonical shape is {"definition": WorkflowDef, "editor_metadata": ...,
// "comment": "..."}. "workflow" is accepted as an alias for "definition" and a
// bare WorkflowDef body is accepted too, mirroring POST /v1/workflows/validate,
// so an agent can send the same document it validated.
type workflowDraftCreateRequest struct {
	Definition     json.RawMessage `json:"definition,omitempty"`
	Workflow       json.RawMessage `json:"workflow,omitempty"`
	EditorMetadata json.RawMessage `json:"editor_metadata,omitempty"`
	Comment        string          `json:"comment"`
}

// workflowDraftReviewRequest is the optional approve/reject body.
type workflowDraftReviewRequest struct {
	Comment string `json:"comment"`
}

// workflowDraftResponse is the wire projection of one draft. Every field is
// present for a settled draft; the optional ones are omitted when the
// transition has not happened. definition is a WorkflowDef object.
type workflowDraftResponse struct {
	DraftID          string           `json:"draft_id"`
	WorkflowID       types.WorkflowID `json:"workflow_id"`
	Namespace        string           `json:"namespace"`
	Status           string           `json:"status"`
	Definition       json.RawMessage  `json:"definition"`
	EditorMetadata   json.RawMessage  `json:"editor_metadata,omitempty"`
	ValidationReport json.RawMessage  `json:"validation_report,omitempty"`
	Author           string           `json:"author"`
	Comment          string           `json:"comment,omitempty"`
	Reviewer         string           `json:"reviewer,omitempty"`
	ReviewComment    string           `json:"review_comment,omitempty"`
	ReviewedAt       *time.Time       `json:"reviewed_at,omitempty"`
	PublishedVersion string           `json:"published_version,omitempty"`
	PublishedAt      *time.Time       `json:"published_at,omitempty"`
	CreatedAt        time.Time        `json:"created_at"`
	UpdatedAt        time.Time        `json:"updated_at"`
}

// workflowDraftListResponse is the GET /v1/workflows/{id}/drafts payload. It is
// not the shared {list,total} page because the route is draft-specific and the
// page echo is part of the contract an agent uses to continue paging.
type workflowDraftListResponse struct {
	Drafts   []workflowDraftResponse `json:"drafts"`
	Total    int64                   `json:"total"`
	Page     int                     `json:"page"`
	PageSize int                     `json:"page_size"`
}

// publishWorkflowDraftResponse is the POST .../publish payload: the settled
// draft plus the registration result, so a caller sees both the draft's new
// state and the workflow it became without a second read.
type publishWorkflowDraftResponse struct {
	Draft    workflowDraftResponse    `json:"draft"`
	Workflow registerWorkflowResponse `json:"workflow"`
}

func workflowDraftRaw(raw []byte) json.RawMessage {
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil
	}
	return json.RawMessage(append([]byte(nil), raw...))
}

func newWorkflowDraftResponse(rec *store.WorkflowDraftRecord) workflowDraftResponse {
	return workflowDraftResponse{
		DraftID:          rec.DraftID,
		WorkflowID:       rec.WorkflowID,
		Namespace:        rec.Namespace,
		Status:           string(rec.Status),
		Definition:       workflowDraftRaw(rec.Definition),
		EditorMetadata:   workflowDraftRaw(rec.EditorMetadata),
		ValidationReport: workflowDraftRaw(rec.ValidationReport),
		Author:           rec.Author,
		Comment:          rec.Comment,
		Reviewer:         rec.Reviewer,
		ReviewComment:    rec.ReviewComment,
		ReviewedAt:       rec.ReviewedAt,
		PublishedVersion: rec.PublishedVersion,
		PublishedAt:      rec.PublishedAt,
		CreatedAt:        rec.CreatedAt,
		UpdatedAt:        rec.UpdatedAt,
	}
}

// draftStoreUnavailable answers every draft route on a deployment with no draft
// store. It is 501 rather than 404 so a client can distinguish "this server
// does not support drafts" from "this server is older than the route".
func (m *workflowControlModule) draftStoreUnavailable(w http.ResponseWriter, r *http.Request) bool {
	if m.drafts != nil {
		return false
	}
	writeFail(w, r, http.StatusNotImplemented, "workflow_draft_unsupported", "workflow drafts are not configured on this server")
	return true
}

// workflowAllowedByRequest re-checks Principal.AllowedWorkflows in the handler.
// The authorizer already refused a disallowed id before the handler ran; this
// is defense in depth for a custom Authorizer, and it answers the same 404 an
// unknown workflow id gets so a restricted caller cannot tell the two apart.
func workflowAllowedByRequest(w http.ResponseWriter, r *http.Request) bool {
	p, ok := principalFromRequest(r)
	if !ok || p.AllowsWorkflow(r.PathValue("id")) {
		return true
	}
	writeFail(w, r, http.StatusNotFound, "workflow_not_found", "workflow not found")
	return false
}

// handleCreateWorkflowDraft serves POST /v1/workflows/{id}/drafts.
func (m *workflowControlModule) handleCreateWorkflowDraft(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	if m.draftStoreUnavailable(w, r) {
		return
	}
	if !workflowAllowedByRequest(w, r) {
		return
	}
	workflowID := types.WorkflowID(r.PathValue("id"))
	if workflowID == "" {
		writeFail(w, r, http.StatusNotFound, "workflow_not_found", "workflow not found")
		return
	}
	def, metadata, comment, ok := decodeWorkflowDraftCreateRequest(w, r)
	if !ok {
		return
	}
	if def.ID != "" && def.ID != string(workflowID) {
		writeFail(w, r, http.StatusBadRequest, "workflow_id_mismatch",
			"the definition's id does not match the workflow the draft is created for")
		return
	}

	ns := namespace.FromContext(r.Context())
	report := m.validateWorkflow(r.Context(), def, true)
	// The AgentSafe node-type policy is a server-side admission rule, not a
	// compiler rule: applying it here means the draft records WHY it was
	// refused, and the agent gets the same diagnostics it would get from
	// /v1/workflows/validate plus the policy finding.
	agentSafeRejected := false
	if cfg, enabled := netguard.CurrentAgentSafeConfig(); enabled {
		for _, nd := range def.Nodes {
			if netguard.NodeTypeAllowed(cfg, nd.Type) {
				continue
			}
			agentSafeRejected = true
			report.CompileErrors = append(report.CompileErrors, validateDiagnostic{
				Code:    "agent_safe_node_type_denied",
				Node:    nd.Name,
				Message: "node type \"" + nd.Type + "\" is not permitted under the server's AgentSafe policy",
				Hint:    "remove the node, or ask an operator to allowlist the node type",
			})
		}
	}
	if agentSafeRejected {
		report.Valid = false
	}
	if !report.Valid {
		writeFailDetails(w, r, http.StatusUnprocessableEntity, "workflow_validation_failed",
			"the workflow definition did not validate; no draft was created", report)
		return
	}

	draftID, err := newWorkflowDraftID()
	if err != nil {
		writeFail(w, r, http.StatusInternalServerError, "internal_error", "internal server error")
		return
	}
	reportJSON, err := json.Marshal(report)
	if err != nil {
		writeFail(w, r, http.StatusInternalServerError, "internal_error", "internal server error")
		return
	}
	defJSON, err := json.Marshal(def)
	if err != nil {
		writeFail(w, r, http.StatusInternalServerError, "internal_error", "internal server error")
		return
	}
	var metadataJSON []byte
	if metadata != nil {
		metadataJSON, err = json.Marshal(metadata)
		if err != nil {
			writeFail(w, r, http.StatusInternalServerError, "internal_error", "internal server error")
			return
		}
	}
	rec := &store.WorkflowDraftRecord{
		DraftID:          draftID,
		Namespace:        string(ns),
		WorkflowID:       workflowID,
		Status:           store.WorkflowDraftStatusPendingReview,
		Definition:       defJSON,
		EditorMetadata:   metadataJSON,
		ValidationReport: reportJSON,
		Author:           draftAuthor(r),
		Comment:          comment,
	}
	if err := m.drafts.CreateWorkflowDraft(r.Context(), rec); err != nil {
		switch {
		case errors.Is(err, store.ErrInvalidNamespace):
			writeFail(w, r, http.StatusBadRequest, "namespace_invalid", "invalid namespace")
		case errors.Is(err, store.ErrWorkflowDraftConflict):
			writeFail(w, r, http.StatusConflict, "workflow_draft_conflict", "a draft with this id already exists")
		default:
			writeFail(w, r, http.StatusInternalServerError, "internal_error", "internal server error")
		}
		return
	}
	w.Header().Set("Location", "/v1/workflows/"+string(workflowID)+"/drafts/"+draftID)
	writeData(w, r, http.StatusCreated, newWorkflowDraftResponse(rec))
}

// handleListWorkflowDrafts serves GET /v1/workflows/{id}/drafts.
func (m *workflowControlModule) handleListWorkflowDrafts(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	if m.draftStoreUnavailable(w, r) {
		return
	}
	if !workflowAllowedByRequest(w, r) {
		return
	}
	workflowID := types.WorkflowID(r.PathValue("id"))
	rawStatus := r.URL.Query().Get("status")
	status := store.WorkflowDraftStatus(rawStatus)
	if rawStatus != "" && !status.IsValid() {
		writeFail(w, r, http.StatusBadRequest, "workflow_draft_status_invalid",
			"status must be one of: pending_review, approved, rejected, published")
		return
	}
	page, pageSize := pageParams(r)
	drafts, total, err := m.drafts.ListWorkflowDrafts(r.Context(), namespace.FromContext(r.Context()), workflowID, status, store.ListOptions{
		Limit:  pageSize,
		Offset: pageOffset(page, pageSize),
	})
	if err != nil {
		if errors.Is(err, store.ErrInvalidNamespace) {
			writeFail(w, r, http.StatusBadRequest, "namespace_invalid", "invalid namespace")
			return
		}
		writeFail(w, r, http.StatusInternalServerError, "internal_error", "internal server error")
		return
	}
	out := make([]workflowDraftResponse, 0, len(drafts))
	for _, rec := range drafts {
		out = append(out, newWorkflowDraftResponse(rec))
	}
	writeData(w, r, http.StatusOK, workflowDraftListResponse{
		Drafts: out, Total: total, Page: page, PageSize: pageSize,
	})
}

// handleGetWorkflowDraft serves GET /v1/workflows/{id}/drafts/{draft_id}.
func (m *workflowControlModule) handleGetWorkflowDraft(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	if m.draftStoreUnavailable(w, r) {
		return
	}
	if !workflowAllowedByRequest(w, r) {
		return
	}
	rec, ok := m.loadWorkflowDraft(w, r)
	if !ok {
		return
	}
	writeData(w, r, http.StatusOK, newWorkflowDraftResponse(rec))
}

// handleApproveWorkflowDraft serves POST .../approve.
func (m *workflowControlModule) handleApproveWorkflowDraft(w http.ResponseWriter, r *http.Request) {
	m.reviewWorkflowDraft(w, r, store.WorkflowDraftStatusApproved)
}

// handleRejectWorkflowDraft serves POST .../reject.
func (m *workflowControlModule) handleRejectWorkflowDraft(w http.ResponseWriter, r *http.Request) {
	m.reviewWorkflowDraft(w, r, store.WorkflowDraftStatusRejected)
}

func (m *workflowControlModule) reviewWorkflowDraft(w http.ResponseWriter, r *http.Request, nextStatus store.WorkflowDraftStatus) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	if m.draftStoreUnavailable(w, r) {
		return
	}
	if !workflowAllowedByRequest(w, r) {
		return
	}
	var req workflowDraftReviewRequest
	if !decodeOptionalJSON(w, r, &req) {
		return
	}
	reviewer := draftAuthor(r)
	rec, err := m.drafts.ReviewWorkflowDraft(r.Context(), namespace.FromContext(r.Context()),
		types.WorkflowID(r.PathValue("id")), r.PathValue("draft_id"), nextStatus,
		reviewer, req.Comment, time.Now().UTC())
	if err != nil {
		writeWorkflowDraftStoreError(w, r, err)
		return
	}
	writeData(w, r, http.StatusOK, newWorkflowDraftResponse(rec))
}

// handlePublishWorkflowDraft serves POST .../publish: register/replace the
// workflow with the approved draft's definition, then mark the draft published.
//
// Ordering is deliberate. The registry write happens first and the draft
// transition second: if the process dies between them the draft stays approved
// and a retry re-publishes the same definition (the registry is idempotent on
// the runtime hash), which is recoverable. The reverse order would leave a
// published draft that never became a workflow — an unrecoverable lie.
func (m *workflowControlModule) handlePublishWorkflowDraft(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	if m.draftStoreUnavailable(w, r) {
		return
	}
	if !workflowAllowedByRequest(w, r) {
		return
	}
	rec, ok := m.loadWorkflowDraft(w, r)
	if !ok {
		return
	}
	if rec.Status != store.WorkflowDraftStatusApproved {
		writeFail(w, r, http.StatusConflict, "workflow_draft_conflict",
			"only an approved draft can be published")
		return
	}
	var def types.WorkflowDef
	if err := json.Unmarshal(rec.Definition, &def); err != nil {
		writeFail(w, r, http.StatusInternalServerError, "internal_error", "internal server error")
		return
	}
	var metadata *types.WorkflowEditorMetadata
	if len(bytes.TrimSpace(rec.EditorMetadata)) > 0 {
		var md types.WorkflowEditorMetadata
		if err := json.Unmarshal(rec.EditorMetadata, &md); err != nil {
			writeFail(w, r, http.StatusInternalServerError, "internal_error", "internal server error")
			return
		}
		metadata = &md
	}

	ns := namespace.FromContext(r.Context())
	workflowID := types.WorkflowID(r.PathValue("id"))
	// The path id is authoritative: a draft's stored definition cannot redirect
	// publication to another workflow identity.
	def.ID = string(workflowID)
	newID, diag, err := m.replaceWorkflowByIDWithMetadata(r.Context(), ns, workflowID, &def,
		"draft:"+rec.DraftID, metadata)
	if errors.Is(err, backend.ErrWorkflowNotFound) {
		// Publishing the first definition for a draft-created workflow: the id
		// comes from the path, not from the registry's id minting.
		var built backend.WorkflowRecord
		built, diag, err = m.buildWorkflowRecord(r.Context(), ns, workflowID, &def, metadata)
		if err == nil {
			newID, diag, err = m.addWorkflowRecord(r.Context(), ns, m.registry(), built, diag)
		}
	}
	if err != nil {
		if writeParamInvalid(w, r, err) {
			return
		}
		var compileErr *WorkflowCompileError
		if errors.As(err, &compileErr) {
			writeFail(w, r, http.StatusBadRequest, "workflow_compile_failed", compileErr.Unwrap().Error())
			return
		}
		if writeWorkflowConflict(w, r, err) {
			return
		}
		writeFail(w, r, http.StatusInternalServerError, "internal_error", "internal server error")
		return
	}

	publishedVersion := string(def.Version)
	if registry := m.registry(); registry != nil {
		if stored, gerr := registry.GetWorkflow(r.Context(), newID); gerr == nil {
			publishedVersion = stored.Version
		}
	}
	published, err := m.drafts.MarkWorkflowDraftPublished(r.Context(), ns, workflowID, rec.DraftID,
		publishedVersion, time.Now().UTC())
	if err != nil {
		writeWorkflowDraftStoreError(w, r, err)
		return
	}
	writeData(w, r, http.StatusOK, publishWorkflowDraftResponse{
		Draft: newWorkflowDraftResponse(published),
		Workflow: registerWorkflowResponse{
			WorkflowID:  newID,
			Warnings:    diag.Warnings,
			ParamIssues: diag.ParamIssues,
		},
	})
}

// loadWorkflowDraft reads the addressed draft, writing the failure envelope and
// returning ok=false when it cannot. A wrong workflow id or namespace is the
// same 404 as an absent draft (IDOR defense).
func (m *workflowControlModule) loadWorkflowDraft(w http.ResponseWriter, r *http.Request) (*store.WorkflowDraftRecord, bool) {
	rec, err := m.drafts.GetWorkflowDraft(r.Context(), namespace.FromContext(r.Context()),
		types.WorkflowID(r.PathValue("id")), r.PathValue("draft_id"))
	if err != nil {
		writeWorkflowDraftStoreError(w, r, err)
		return nil, false
	}
	if rec == nil {
		writeFail(w, r, http.StatusNotFound, "workflow_draft_not_found", "workflow draft not found")
		return nil, false
	}
	return rec, true
}

func writeWorkflowDraftStoreError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, store.ErrWorkflowDraftNotFound):
		writeFail(w, r, http.StatusNotFound, "workflow_draft_not_found", "workflow draft not found")
	case errors.Is(err, store.ErrWorkflowDraftConflict):
		writeFail(w, r, http.StatusConflict, "workflow_draft_conflict", "the draft is not in a state that allows this transition")
	case errors.Is(err, store.ErrInvalidNamespace):
		writeFail(w, r, http.StatusBadRequest, "namespace_invalid", "invalid namespace")
	default:
		writeFail(w, r, http.StatusInternalServerError, "internal_error", "internal server error")
	}
}

// decodeWorkflowDraftCreateRequest reads the body (JSON or YAML) and resolves
// the definition, optional editor metadata and submission comment.
func decodeWorkflowDraftCreateRequest(w http.ResponseWriter, r *http.Request) (*types.WorkflowDef, *types.WorkflowEditorMetadata, string, bool) {
	defer func() { _ = r.Body.Close() }()
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxRequestBodyBytes))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeFail(w, r, http.StatusRequestEntityTooLarge, "request_too_large", "request body too large")
			return nil, nil, "", false
		}
		writeFail(w, r, http.StatusBadRequest, "bad_request", "invalid request body")
		return nil, nil, "", false
	}
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		writeFail(w, r, http.StatusBadRequest, "workflow_invalid", "workflow is required")
		return nil, nil, "", false
	}
	if !json.Valid(trimmed) {
		converted, err := yamlToJSON(trimmed)
		if err != nil {
			writeFail(w, r, http.StatusBadRequest, "bad_request", "invalid JSON or YAML")
			return nil, nil, "", false
		}
		data = converted
	}
	var req workflowDraftCreateRequest
	if err := json.Unmarshal(data, &req); err != nil {
		writeFail(w, r, http.StatusBadRequest, "bad_request", "invalid JSON or YAML")
		return nil, nil, "", false
	}
	rawDefinition := req.Definition
	if len(bytes.TrimSpace(rawDefinition)) == 0 || bytes.Equal(bytes.TrimSpace(rawDefinition), []byte("null")) {
		rawDefinition = req.Workflow
	}
	if len(bytes.TrimSpace(rawDefinition)) == 0 || bytes.Equal(bytes.TrimSpace(rawDefinition), []byte("null")) {
		// Bare WorkflowDef body. The wrapper fields (editor_metadata, comment)
		// decode as unknown fields here, which is harmless and lets one document
		// carry both a definition and a note.
		rawDefinition = data
	}
	var def types.WorkflowDef
	if err := json.Unmarshal(rawDefinition, &def); err != nil {
		writeFail(w, r, http.StatusBadRequest, "workflow_invalid", "workflow is not a valid definition")
		return nil, nil, "", false
	}
	var metadata *types.WorkflowEditorMetadata
	if len(bytes.TrimSpace(req.EditorMetadata)) > 0 && !bytes.Equal(bytes.TrimSpace(req.EditorMetadata), []byte("null")) {
		var md types.WorkflowEditorMetadata
		if err := json.Unmarshal(req.EditorMetadata, &md); err != nil {
			writeFail(w, r, http.StatusBadRequest, "workflow_invalid", "editor_metadata is not valid")
			return nil, nil, "", false
		}
		metadata = &md
	}
	return &def, metadata, req.Comment, true
}

// draftAuthor returns the verified subject that made the change, or "" on the
// legacy no-principal branch.
func draftAuthor(r *http.Request) string {
	if p, ok := principalFromRequest(r); ok {
		return p.Subject
	}
	return ""
}

// newWorkflowDraftID mints the server-assigned draft id. 12 random bytes (24
// hex characters) keep it well under the 64-character column and make
// collisions negligible without a database round trip.
func newWorkflowDraftID() (string, error) {
	var b [12]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return "draft-" + hex.EncodeToString(b[:]), nil
}
