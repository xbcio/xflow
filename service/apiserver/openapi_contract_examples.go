package apiserver

import (
	"encoding/json"
	"time"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/engine/graph"
	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/node/registry"
	"github.com/xbcio/xflow/service/control"
	"github.com/xbcio/xflow/service/protocol"
	"github.com/xbcio/xflow/types"
)

// This file exists only to let the api/openapi contract test marshal the REAL
// handler values. The handler response/request structs are unexported on
// purpose (they are internal wire shapes), but the contract test must marshal
// exactly what the handler writes so a renamed JSON tag or an omitempty
// mistake surfaces as a schema mismatch rather than a vacuous {}. Each Example*
// constructor builds the real typed value with every required field non-zero
// and returns it as any; the caller (api/openapi) json-marshals it and
// validates the result against the OpenAPI schema. The values are deliberately
// non-zero: a zero value plus omitempty serializes to {} and would pass any
// schema.

// ExampleEnvelope builds a real success envelope (the apiserver envelope struct
// that writeData/writeFail serialize) so the contract's Envelope schema is
// validated against the actual wire shape, not a hand-written stand-in.
func ExampleEnvelope() any {
	return envelope{
		Success: true,
		Code:    "200",
		Message: "",
		Data:    map[string]any{"workflow_id": "wf-01H8XG"},
		TraceID: "4bf92f3577b34da6a3ce929d0e0e4736",
	}
}

// ExampleErrorEnvelope builds a real failure envelope (writeFail's shape) so
// the contract's ErrorEnvelope schema is validated against the actual failure
// wire shape. Data is left as the zero `any`; with `omitempty` on envelope.Data
// the marshaled body omits the `data` key entirely. ErrorEnvelope sets
// `additionalProperties: false`, so a future loss of `omitempty` (which would
// re-emit `data: null`) turns the contract test red — the success-only
// ExampleEnvelope could not catch that regression.
func ExampleErrorEnvelope() any {
	return envelope{
		Success:   false,
		Code:      "workflow_not_found",
		Message:   "workflow not found",
		Retryable: retryableForFailure(404, "workflow_not_found"),
		TraceID:   "4bf92f3577b34da6a3ce929d0e0e4736",
	}
}

// ExampleExecutionDetailWithClassifiedError builds the GET
// /v1/executions/{id} payload for a failed run whose nodes carry the full
// machine-readable classification. Both retryable verdicts are present on
// purpose: a non-nil false must serialize as `false` rather than disappearing
// behind omitempty, which is the distinction the *bool field exists for.
func ExampleExecutionDetailWithClassifiedError() any {
	now := time.Date(2026, 8, 15, 12, 0, 0, 0, time.UTC)
	retryable, nonRetryable := true, false
	return engine.ExecutionDetail{
		ExecutionID: "exec-01H8XG",
		Status:      types.ExecutionStatusFailed,
		CreatedAt:   &now,
		UpdatedAt:   &now,
		Error:       "http.timeout: upstream did not respond",
		Nodes: []engine.NodeDetail{
			{
				Name:         "Fetch",
				Status:       types.NodeStatusFailed,
				Attempt:      2,
				Port:         "error",
				Error:        "http.timeout: upstream did not respond",
				ErrorKind:    types.ErrorKindTransient,
				ErrorCode:    "http.timeout",
				Retryable:    &retryable,
				ErrorDetails: map[string]any{"phase": "response"},
				StartedAt:    &now,
				FinishedAt:   &now,
			},
			{
				Name:       "Validate",
				Status:     types.NodeStatusFailed,
				Attempt:    1,
				Error:      "param.invalid: order_id is required",
				ErrorKind:  types.ErrorKindPermanent,
				ErrorCode:  "param.invalid",
				Retryable:  &nonRetryable,
				FinishedAt: &now,
			},
		},
	}
}

// ExampleWorkflowSummary builds the GET /v1/workflows/{id}?view=summary data
// payload, so the contract's WorkflowSummary schema is validated against the
// real projector output.
func ExampleWorkflowSummary() any {
	return workflowSummaryView{
		ID:          "wf-01H8XG",
		Name:        "orders",
		Version:     "v7",
		Description: "Order enrichment",
		EntryNodes:  []string{"start", "nightly"},
		ParamsSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"order_id": map[string]any{"type": "string", "title": "Order ID"},
				"amount":   map[string]any{"type": "number", "default": 10.0, "minimum": 0.0},
			},
			"required": []string{"order_id"},
		},
	}
}

// ExampleCurrentUser builds the GET /v1/current-user payload with an
// AllowedWorkflows restriction, so the contract validates the optional field's
// real wire shape (its omission for unrestricted credentials is covered by
// ExampleCurrentUserUnrestricted).
func ExampleCurrentUser() any {
	return currentUserResponse{
		Subject:          "dev-operator",
		Namespace:        "default",
		Scopes:           []string{ScopeWorkflowRead, ScopeExecutionRead},
		AllowedWorkflows: []string{"wf-01H8XG"},
	}
}

// ExampleCurrentUserUnrestricted builds the same payload without the optional
// AllowedWorkflows field, pinning that absence is the valid "no restriction"
// encoding.
func ExampleCurrentUserUnrestricted() any {
	return currentUserResponse{
		Subject:   "dev-operator",
		Namespace: "default",
		Scopes:    []string{ScopeWorkflow, "execution"},
	}
}

// ExampleValidateWorkflowRequest builds the canonical POST
// /v1/workflows/validate body: the wrapper shape with a definition and the
// explicit strict flag (the value the server defaults to when omitted).
func ExampleValidateWorkflowRequest() any {
	strict := true
	return validateWorkflowRequest{
		Workflow: &types.WorkflowDef{
			Namespace: "default",
			Name:      "health-check",
			Version:   "v1",
			Nodes: []types.NodeDef{
				{ID: "n1", Name: "Start", Type: "xflow.start", Version: 1},
				{ID: "n2", Name: "Fetch", Type: "xflow.http", Version: 1},
			},
			Connections: types.Connections{
				"Start": {"main": types.PortConnections{Targets: []types.Connection{{Node: "Fetch"}}}},
			},
		},
		Strict: &strict,
	}
}

// ExampleValidateWorkflowResponse builds a real validation response carrying
// both arrays and every summary field, so the contract binds the handler's
// actual DTO rather than a hand-written stand-in. The diagnostics are
// deliberately non-zero: an empty response would validate against almost any
// schema.
func ExampleValidateWorkflowResponse() any {
	return validateWorkflowResponse{
		Valid: false,
		CompileErrors: []validateDiagnostic{{
			Code:    graph.DefinitionDiagnosticTemplateForm,
			Node:    "Fetch",
			Path:    "/parameters/url",
			Message: `node "Fetch" (xflow.http): parameter "url" is malformed`,
			Hint:    "wrap the whole value or use {{ }}",
		}},
		ParamIssues: []graph.ParamIssue{{
			Node:     "Fetch",
			Path:     "/parameters/options/retry",
			Code:     graph.ParamIssueCodeUnknownField,
			Message:  `unknown field "retry"`,
			Severity: graph.ParamIssueError,
			Hint:     "did you mean 'retries'?",
		}},
		Warnings: []string{`node "Start": output is never read`},
		Summary: validateWorkflowSummary{
			NodeCount:           2,
			EntryNodes:          []string{"Start"},
			TerminalNodes:       []string{"Fetch"},
			AllowCycles:         false,
			RequiredCredentials: []string{"http_auth"},
		},
	}
}

// ExampleRegisterWorkflowResponse builds a registerWorkflowResponse (POST/PUT
// /v1/workflows, /v1/workflows/{id}).
func ExampleRegisterWorkflowResponse(id string, warnings []string) any {
	return registerWorkflowResponse{WorkflowID: types.WorkflowID(id), Warnings: warnings}
}

// ExampleWebhookEntryAdmission builds the accepted-delivery body of the
// server-hosted webhook route (POST|{method} /v1/hooks/...). It returns the
// protocol DTO the handler actually writes — the bare entry-seed shape, not an
// Envelope — so a change to that shared DTO's tags turns the contract test red.
func ExampleWebhookEntryAdmission(id types.ExecutionID) any {
	return protocol.SeedExecutionResponse{State: "accepted", ExecutionID: string(id)}
}

// ExampleWebhookEntryRefusal builds the 429 body of the webhook route: a
// concurrency refusal, with the retry floor the in-process caller would
// otherwise have to invent.
func ExampleWebhookEntryRefusal() any {
	return protocol.SeedExecutionRefusal{
		State:             "over_limit",
		Error:             "workflow_concurrency_limit",
		RetryAfterSeconds: concurrencyRetryAfterSeconds,
	}
}

// ExampleWebhookEntryError builds the bare failure body of the webhook route
// (401/404/405/413/503). It sets `additionalProperties: false` on the schema
// side, so a field added to this shape without a contract update fails.
func ExampleWebhookEntryError() any {
	return errorResponse{Error: "signature_invalid"}
}

// exampleParamIssues is a non-zero ParamIssue list for the contract examples.
func exampleParamIssues() []graph.ParamIssue {
	return []graph.ParamIssue{{
		Node:     "pause",
		Path:     "/parameters/duration",
		Code:     graph.ParamIssueCodeRequired,
		Message:  "duration is required",
		Severity: graph.ParamIssueError,
	}}
}

// ExampleRegisterWorkflowResponseWithParamIssues builds a
// registerWorkflowResponse carrying warn-mode param_issues.
func ExampleRegisterWorkflowResponseWithParamIssues(id string) any {
	return registerWorkflowResponse{WorkflowID: types.WorkflowID(id), ParamIssues: exampleParamIssues()}
}

// ExampleExecuteWorkflowResponseWithParamIssues builds an inline-execute
// executeWorkflowResponse carrying warn-mode param_issues.
func ExampleExecuteWorkflowResponseWithParamIssues(id types.ExecutionID) any {
	return executeWorkflowResponse{ExecutionID: id, ParamIssues: exampleParamIssues()}
}

// ExampleParamInvalidErrorEnvelope builds the real workflow_param_invalid
// failure envelope writeParamInvalid serializes.
func ExampleParamInvalidErrorEnvelope() any {
	return envelope{
		Success:   false,
		Code:      workflowParamInvalidCode,
		Message:   `workflow "orders": 1 invalid parameter(s): node "pause": duration is required`,
		Data:      paramInvalidData{ParamIssues: exampleParamIssues()},
		Retryable: retryableForFailure(400, workflowParamInvalidCode),
		TraceID:   "4bf92f3577b34da6a3ce929d0e0e4736",
	}
}

// ExampleExecuteWorkflowResponse builds an executeWorkflowResponse (POST
// /v1/workflows/execute, /v1/workflows/{id}/execute) for a submission that
// started.
func ExampleExecuteWorkflowResponse(id types.ExecutionID) any {
	return executeWorkflowResponse{ExecutionID: id, Status: types.ExecutionStatusRunning}
}

// ExampleExecuteWorkflowResponseQueued builds the same response for a
// submission the workflow's concurrency limit parked: the status says nothing
// has started and the position says how much is ahead of it.
func ExampleExecuteWorkflowResponseQueued(id types.ExecutionID, position int) any {
	return executeWorkflowResponse{
		ExecutionID:   id,
		Status:        types.ExecutionStatusQueued,
		QueuePosition: position,
	}
}

// ExampleRerunExecutionRequest builds a rerunRequest (POST
// /v1/executions/{id}/rerun) with every body field non-zero, including the
// controlled patch-and-resume half, so the schema is checked against the real
// type rather than an empty object.
func ExampleRerunExecutionRequest() any {
	return rerunRequest{
		FromNode:       "Fetch",
		IncludeSuccess: true,
		PatchNodeOutputs: map[string]engine.PatchedNodeOutput{
			"Load": {Port: "main", Output: map[string]any{"order_id": "o-1"}},
		},
		OverrideParams:        map[string]any{"retry": true},
		WorkflowVersion:       "v2",
		AllowCyclicCheckpoint: true,
	}
}

// ExampleRerunExecutionResponse builds a rerunExecutionResponse for a patched
// rerun the workflow's concurrency limit parked, so the schema's
// queue_position and patched_nodes are checked against the real integer/array
// the handler writes.
func ExampleRerunExecutionResponse(id types.ExecutionID, position int) any {
	return rerunExecutionResponse{
		ExecutionID:   id,
		Status:        types.ExecutionStatusQueued,
		QueuePosition: position,
		PatchedNodes:  []string{"Load"},
	}
}

// ExampleSignalRequest builds a signalRequest (POST /v1/executions/{id}/signals).
func ExampleSignalRequest(name string, data map[string]any) any {
	return signalRequest{Name: name, Data: data}
}

// ExampleSignalResponse builds the signalResponse (POST
// /v1/executions/{id}/signals) the handler writes for outcome.
func ExampleSignalResponse(outcome engine.SignalOutcome) any {
	return newSignalResponse(engine.SignalDelivery{Outcome: outcome})
}

// ExampleSignalResponseDuplicate builds the signalResponse for an exact
// Idempotency-Key retry.
func ExampleSignalResponseDuplicate(outcome engine.SignalOutcome) any {
	return newSignalResponse(engine.SignalDelivery{Outcome: outcome, Duplicate: true})
}

// ExampleResumeCallbackCreateRequest builds the mint request body with the
// optional signal and an explicit ttl.
func ExampleResumeCallbackCreateRequest() any {
	return resumeCallbackRequest{Node: "wait_approval", SignalName: "approval", TTL: callbackTTL(time.Hour)}
}

// ExampleResumeCallbackResponse builds the mint response so the contract
// validates the real token/url/expiry shape the handler writes.
func ExampleResumeCallbackResponse() any {
	return resumeCallbackResponse{
		Token:       "eyJ-unsigned-example.signature",
		CallbackURL: "https://api.example.com/v1/callbacks/resume/eyJ-unsigned-example.signature",
		ExpiresAt:   time.Date(2026, 11, 28, 13, 0, 0, 0, time.UTC),
		SignalName:  "approval",
		Node:        "wait_approval",
	}
}

// ExampleResumeCallbackDeliveryResponse builds the public consume response.
func ExampleResumeCallbackDeliveryResponse() any {
	return resumeCallbackDeliveryResponse{ExecutionID: "exec-01H8XG", SignalName: "approval", Status: "delivered"}
}

// ExampleExecuteWorkflowRequest builds an executeWorkflowRequest (POST
// /v1/workflows/execute) with a minimal inline definition so every required
// field of the request body is non-zero.
func ExampleExecuteWorkflowRequest() any {
	return executeWorkflowRequest{
		Workflow: &types.WorkflowDef{
			Namespace: "default",
			Name:      "health-check",
			Version:   "v1",
			Nodes:     []types.NodeDef{{ID: "n1", Name: "Start", Type: "http.request", Kind: types.NodeKindAction, Version: 1}},
		},
		Entry:  "Start",
		Input:  map[string]any{"ok": true},
		Params: map[string]any{"k": "v"},
	}
}

// ExampleLeaderResponse builds a leaderResponse (GET /v1/management/leader).
func ExampleLeaderResponse(isLeader bool) any {
	return leaderResponse{IsLeader: isLeader}
}

// ExampleReadyResponse builds a readyResponse (GET /readyz).
func ExampleReadyResponse(ready, leader bool) any {
	return readyResponse{Ready: ready, Leader: leader}
}

// ExampleWaitTimeoutResponse builds a waitTimeoutResponse (GET
// /v1/executions/{id}/wait, 202 branch).
func ExampleWaitTimeoutResponse(id types.ExecutionID, status types.ExecutionStatus) any {
	return waitTimeoutResponse{ExecutionID: id, Status: status, TimedOut: true}
}

// ExampleExecutionStreamEvent builds a fully populated event frame for GET
// /v1/executions/{id}/events, so the OpenAPI ExecutionStreamEvent schema is
// validated against the real wire value the SSE writer marshals.
func ExampleExecutionStreamEvent(id types.ExecutionID) any {
	retryable := true
	return engine.ExecutionStreamEvent{
		ID:          "1723550400123-0",
		Type:        engine.ExecutionStreamEventNodeCommitted,
		ExecutionID: id,
		Node:        "Fetch",
		Status:      string(types.NodeStatusFailed),
		Attempt:     2,
		Port:        "error",
		Error:       "http.timeout: upstream did not respond",
		ErrorKind:   types.ErrorKindTransient,
		ErrorCode:   "http.timeout",
		Retryable:   &retryable,
		Timestamp:   time.Date(2026, 8, 15, 12, 0, 0, 0, time.UTC),
	}
}

// ExampleExecutionListItem builds one row of a GET /v1/executions page (the
// executionListItem the list handler serializes inside the {list,total}
// envelope). Every field a settled row carries is non-zero so the contract test
// validates a populated row rather than a row of omitted keys — including the
// statistics-era fields (duration_ms, finished_at, trigger_kind, retries,
// node_progress). queue_position is the one deliberate exception: it exists
// only while status is queued, so the populated position is covered by
// ExampleExecutionListItemQueued — a zero position here would be omitted by
// omitempty and validate nothing.
func ExampleExecutionListItem(id types.ExecutionID, ns, workflowID, workflowName string, status types.ExecutionStatus, errMsg string, createdAt, updatedAt time.Time) any {
	duration := updatedAt.Sub(createdAt).Milliseconds()
	finished := updatedAt
	retries := 2
	return executionListItem{
		ExecutionID:  string(id),
		Namespace:    ns,
		WorkflowID:   workflowID,
		WorkflowName: workflowName,
		Status:       status,
		Error:        errMsg,
		CreatedAt:    createdAt,
		UpdatedAt:    updatedAt,
		DurationMS:   &duration,
		FinishedAt:   &finished,
		TriggerKind:  "cron",
		Retries:      &retries,
		NodeProgress: &executionNodeProgress{Done: 3, Total: 4},
	}
}

// ExampleExecutionListItemQueued builds a GET /v1/executions row a workflow's
// concurrency limit parked: status queued with the 1-based place in line the
// handler reads back from the live queue. The position is the only field the
// list projection derives at request time, so this row is what binds
// queue_position — its type and its JSON tag — to the published schema.
func ExampleExecutionListItemQueued(id types.ExecutionID, ns, workflowID, workflowName string, position int, createdAt, updatedAt time.Time) any {
	return executionListItem{
		ExecutionID:   string(id),
		Namespace:     ns,
		WorkflowID:    workflowID,
		WorkflowName:  workflowName,
		Status:        types.ExecutionStatusQueued,
		CreatedAt:     createdAt,
		UpdatedAt:     updatedAt,
		QueuePosition: position,
	}
}

// ExampleRunnerListItem builds the private runnerListItem used by GET
// /v1/management/runners. Every optional field is populated so the OpenAPI
// contract test validates the actual roster projection rather than a shadow DTO.
func ExampleRunnerListItem() any {
	now := time.Date(2026, 8, 15, 12, 0, 0, 0, time.UTC)
	capacity, inFlight := 4, 2
	return runnerListItem{
		RunnerID:      "runner-1",
		Enrolled:      true,
		State:         runnerRosterStateOnline,
		LastHeartbeat: now,
		IssuedAt:      now.Add(-time.Hour),
		RevokedAt:     now.Add(-30 * time.Minute),
		DesiredState:  string(control.RunnerDesiredStateDraining),
		Capacity:      &capacity,
		InFlight:      &inFlight,
		Labels:        map[string]string{"zone": "us-east-1"},
		Namespaces:    []namespace.Namespace{"default"},
		PoolID:        "pool-01H8XG",
		PoolName:      "sas-runners",
	}
}

// ExampleRunnerControlRequest builds the private runnerControlBody used by
// POST /v1/management/runners/{id}/drain and /resume. It keeps the OpenAPI
// contract test bound to the actual handler DTO without exporting that DTO.
func ExampleRunnerControlRequest(reason string) any {
	return runnerControlBody{Reason: reason}
}

// ExampleDeadLetterListResponse builds a deadLetterListResponse (GET
// /v1/management/dead-letters/{execID}).
func ExampleDeadLetterListResponse(entries []engine.OutboxEntry, nextCursor string) any {
	return deadLetterListResponse{Entries: entries, NextCursor: nextCursor}
}

// ExampleDeadLetterReplayRequest builds a deadLetterReplayRequest (POST
// /v1/management/dead-letters/{execID}/replay).
func ExampleDeadLetterReplayRequest(entryID, requestID, reason string) any {
	return deadLetterReplayRequest{EntryID: entryID, RequestID: requestID, Reason: reason}
}

// ExampleDeadLetterReplayResponse builds a deadLetterReplayResponse (POST
// /v1/management/dead-letters/{execID}/replay, success branch).
func ExampleDeadLetterReplayResponse(outcome, auditID, executionID, nodeID, activationID string) any {
	return deadLetterReplayResponse{
		Outcome:      outcome,
		AuditID:      auditID,
		ExecutionID:  executionID,
		NodeID:       nodeID,
		ActivationID: activationID,
	}
}

// ExampleRunnerPoolTokenCreateResponse builds the pool-token response shape
// that carries plaintext registration token material. A non-zero expiration
// and bounded use count exercise both fields a management UI needs without a
// follow-up list call.
func ExampleRunnerPoolTokenCreateResponse(id, code string, expiresAt time.Time, maxUses int) any {
	response := runnerPoolTokenCreateResponse{ID: id, Code: code, MaxUses: maxUses}
	if !expiresAt.IsZero() {
		response.ExpiresAt = expiresAt.UTC().Format(time.RFC3339)
	}
	return response
}

// ExampleRunnerPoolTokenView builds the stored-token view returned by
// GET /v1/management/runner-pools/{id}/tokens. It carries neither plaintext
// nor hash, which is the property the schema exists to pin down.
//
// It takes a domain RegistrationCode and runs it through the handler's own
// newRunnerPoolTokenView rather than filling the view's fields directly.
// That is the whole point: the projection is where nil slices become `[]` and
// where a zero ExpiresAt becomes an absent key, so an example that bypassed it
// would validate a shape no handler ever writes — and the nil-slice case,
// which is the one that broke the contract, would be untestable from here.
func ExampleRunnerPoolTokenView(id string, createdAt, expiresAt time.Time, namespaces, nodeTypes []string, revoked bool) any {
	return newRunnerPoolTokenView(control.RegistrationCode{
		ID:                id,
		AllowedNamespaces: namespaces,
		AllowedNodeTypes:  nodeTypes,
		Revoked:           revoked,
		CreatedAt:         createdAt,
		ExpiresAt:         expiresAt,
	})
}

// ExampleNodeTypesResponse builds the real GET /v1/node-types data payload for
// every node type in this process's registry, so the contract test validates
// the projection of every builtin descriptor, not a hand-picked sample.
func ExampleNodeTypesResponse() any {
	return nodeTypesResponse{
		ParamValidationMode: types.DefaultParamValidationMode,
		NodeTypes:           projectNodeTypes(registry.Descriptors(), builtinNodeFormFallbacks()),
	}
}

// ExampleNodeFormSchema builds a GET /v1/node-types/{type} payload from a
// synthetic descriptor that sets every projected member at least once
// (conditions with eq/in/truthy/all_of/any_of/not, every rule kind, item,
// sub-fields, options_when, groups, one_of, and the runner source keys), so
// an omitempty or tag mistake on a member no builtin uses still surfaces.
func ExampleNodeFormSchema() any {
	yes := true
	lo, hi := 0.0, 10.0
	two := 2
	s := projectNodeForm(registry.RegisteredDescriptor{Type: "example.node", Version: 2, Descriptor: types.Descriptor{
		Type:         "example.node",
		Kind:         types.NodeKindAction,
		DisplayName:  "Example",
		Category:     "action",
		CardSummary:  []string{"mode+name", "cfg"},
		Credentials:  []string{"api"},
		Capabilities: []string{"experimental"},
		Docs:         "Example node.",
		Deprecated:   "unimplemented; use example.other instead",
		Inputs:       []types.PortSpec{{Name: "main", DisplayName: "Main"}},
		Outputs:      []types.PortSpec{{Name: "main"}, {Name: "error"}},
		OutputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"ok": map[string]any{"type": "boolean"},
			},
		},
		Groups: []types.GroupSpec{{Key: "advanced", DisplayName: "Advanced", Description: "Tuning", Collapsed: true}},
		OneOf:  []types.OneOfGroup{{Params: []string{"mode", "count"}, Mode: types.OneOfAtMost}},
		// "list" is the ParamArray below.
		DynamicOutputsFrom: "list",
		Params: []types.ParamSpec{
			{Name: "mode", DisplayName: "Mode", Type: types.ParamString, Default: "a", Description: "Mode",
				Enum:     []types.EnumOption{{Value: "a", DisplayName: "A", Description: "first"}, {Value: "b"}},
				EnumWhen: []types.ConditionalEnum{{When: types.Condition{Param: "flag", Truthy: &yes}, Enum: []types.EnumOption{{Value: "a"}}}}},
			{Name: "flag", Type: types.ParamBool, Secret: true, Deprecated: "use mode"},
			{Name: "count", Type: types.ParamNumber, Group: "advanced", Order: 1,
				Constraints:  &types.Constraints{Min: &lo, Max: &hi},
				VisibleWhen:  &types.Condition{AnyOf: []types.Condition{{Param: "mode", Eq: "b"}, {Not: &types.Condition{Param: "mode", In: []any{"a", nil}}}}},
				RequiredWhen: &types.Condition{AllOf: []types.Condition{{Param: "mode", Eq: "b"}}}},
			{Name: "name", Type: types.ParamString, Required: true, Widget: "text",
				Constraints: &types.Constraints{MinLength: &two, MaxLength: &two, Pattern: "^[a-z]+$", Format: "url"}},
			{Name: "list", Type: types.ParamArray,
				Constraints: &types.Constraints{MinItems: &two, MaxItems: &two, UniqueItems: true},
				Item: &types.ParamSpec{Type: types.ParamObject, Fields: []types.ParamSpec{
					{Name: "key", Type: types.ParamString, Required: true},
				}}},
			{Name: "cfg", Type: types.ParamObject, Fields: []types.ParamSpec{
				{Name: "timeout", Type: types.ParamString, Widget: "duration", Constraints: &types.Constraints{Format: "duration"}},
			}},
			{Name: "hidden", Type: types.ParamString, VisibleWhen: &types.Condition{Not: &types.Condition{}}},
		},
	}}, nil)
	s.Source = nodeFormSourceRunner
	s.RunnerPools = []string{"analytics"}
	return s
}

// ExampleNodeTypesJSONSchemaResponse builds the GET /v1/node-types
// ?format=jsonschema data payload from the real projector.
func ExampleNodeTypesJSONSchemaResponse() any {
	return projectNodeTypesJSONSchema(
		projectNodeTypes(registry.Descriptors(), builtinNodeFormFallbacks()),
		types.DefaultParamValidationMode,
	)
}

// ExampleNodeParameterJSONSchema builds one node's clean JSON Schema.
func ExampleNodeParameterJSONSchema() any {
	s := ExampleNodeFormSchema().(nodeFormSchema)
	return nodeFormJSONSchema(s)
}

// ExampleWorkflowSchema builds the GET /v1/schemas/workflow.json payload.
func ExampleWorkflowSchema() any { return workflowDefJSONSchema() }

// ExampleExpressionReference builds the GET /v1/expressions/reference payload.
func ExampleExpressionReference() any { return expressionReference() }

// ExampleScheduleView builds the real scheduleViewResponse a schedule read
// returns: a cron node with an overlay applied, both instants known, every
// omitempty field populated (an omitted timezone or misfire would validate
// vacuously against the schema and hide a renamed tag).
func ExampleScheduleView(id, node string) any {
	last := time.Date(2026, 5, 3, 2, 0, 0, 0, time.UTC)
	next := time.Date(2026, 5, 5, 0, 0, 0, 0, time.UTC)
	return scheduleViewBody(control.ScheduleView{
		WorkflowID:    types.WorkflowID(id),
		Node:          node,
		Kind:          control.ScheduleKindCron,
		Expression:    "0 2 * * *",
		Timezone:      "Europe/Berlin",
		Misfire:       "skip",
		Overlap:       "allow",
		Paused:        true,
		Overridden:    true,
		Orphaned:      false,
		LastScheduled: &last,
		NextFire:      &next,
		Revision:      3,
		UpdatedAt:     time.Date(2026, 5, 4, 11, 59, 0, 0, time.UTC),
		UpdatedBy:     "operator@example.com",
	})
}

// ExampleScheduleViewOrphaned builds the other wire shape a schedule read can
// return: an overlay whose node the current version no longer declares. Kind is
// empty (there is no node to read it from) and both instants are null, which is
// what pins the nullable branch of last_scheduled/next_fire — the
// definitions-backed case above is never null.
func ExampleScheduleViewOrphaned(id, node string) any {
	return scheduleViewBody(control.ScheduleView{
		WorkflowID: types.WorkflowID(id),
		Node:       node,
		Expression: "*/5 * * * *",
		Overridden: true,
		Orphaned:   true,
		Revision:   1,
		UpdatedAt:  time.Date(2026, 5, 4, 11, 59, 0, 0, time.UTC),
		UpdatedBy:  "operator@example.com",
	})
}

// ExampleScheduleListResponse builds the real collection payload: writeList's
// listPage over the same typed rows the handler builds, so the {list,total}
// shape (and the row schema inside it) is bound to the implementation.
func ExampleScheduleListResponse(id string) any {
	return listPage{
		List: []scheduleViewResponse{
			ExampleScheduleView(id, "nightly").(scheduleViewResponse),
			ExampleScheduleViewOrphaned(id, "retired").(scheduleViewResponse),
		},
		Total: 2,
	}
}

// ExampleExecutionStats builds the real data payload of
// GET /v1/executions/stats with every status key populated (the schema
// requires all nine) and a two-bucket histogram. Both bucket counts are maps,
// so a lost zero-fill or a renamed key would surface as a schema mismatch.
func ExampleExecutionStats() any {
	start := time.Date(2026, 5, 4, 10, 0, 0, 0, time.UTC)
	counts := map[types.ExecutionStatus]int64{
		types.ExecutionStatusPending:   0,
		types.ExecutionStatusQueued:    1,
		types.ExecutionStatusPaused:    0,
		types.ExecutionStatusRunning:   2,
		types.ExecutionStatusSuccess:   6,
		types.ExecutionStatusFailed:    2,
		types.ExecutionStatusCanceling: 0,
		types.ExecutionStatusCanceled:  1,
		types.ExecutionStatusTimeout:   1,
	}
	return executionStatsResponse{
		WindowStart:    start,
		WindowEnd:      start.Add(2 * time.Hour),
		Total:          13,
		CountsByStatus: counts,
		Histogram: []executionStatsBucket{
			{Start: start, Counts: counts},
			{Start: start.Add(time.Hour), Counts: map[types.ExecutionStatus]int64{
				types.ExecutionStatusPending:   0,
				types.ExecutionStatusQueued:    0,
				types.ExecutionStatusPaused:    0,
				types.ExecutionStatusRunning:   0,
				types.ExecutionStatusSuccess:   0,
				types.ExecutionStatusFailed:    0,
				types.ExecutionStatusCanceling: 0,
				types.ExecutionStatusCanceled:  0,
				types.ExecutionStatusTimeout:   0,
			}},
		},
	}
}

// ExampleWorkflowListResponseWithStats builds a real workflow list page whose
// single row carries BOTH execution-derived projections: stats with every
// optional percentile set, and a recent_executions array mixing a terminal row
// (duration present) with a running one (duration absent). That mix is what
// pins duration_ms as optional: a schema that made it required would reject
// the running row the handler legitimately emits.
func ExampleWorkflowListResponseWithStats(id string) any {
	rate := 0.5
	p50, p95 := int64(1200), int64(4800)
	duration := int64(1500)
	created := time.Date(2026, 5, 4, 10, 0, 0, 0, time.UTC)
	updated := created.Add(2 * time.Minute)
	return listPage{
		List: []workflowListItem{{
			ID:               id,
			Name:             "nightly-report",
			Version:          "v1",
			DefinitionHash:   "runtime-sha256:9f2c",
			RegistryRevision: 7,
			Triggers:         []string{"cron"},
			UpdatedAt:        &updated,
			LatestExecution: &workflowLatestExecution{
				ExecutionID: "exec-01H8XG",
				Status:      types.ExecutionStatusSuccess,
				CreatedAt:   created,
				UpdatedAt:   created.Add(time.Second),
			},
			Stats: &workflowExecutionStats{
				Window:      "24h",
				Runs:        8,
				Succeeded:   3,
				Failed:      3,
				SuccessRate: &rate,
				P50MS:       &p50,
				P95MS:       &p95,
				SampleSize:  6,
			},
			RecentExecutions: []workflowRecentExecution{
				{
					ExecutionID: "exec-01H8XG",
					Status:      types.ExecutionStatusSuccess,
					CreatedAt:   created,
					DurationMS:  &duration,
				},
				{
					ExecutionID: "exec-01H8XF",
					Status:      types.ExecutionStatusRunning,
					CreatedAt:   created.Add(-time.Minute),
				},
			},
		}},
		Total: 1,
	}
}

// ExampleSchedulePatchRequest builds a decoded PATCH body — the
// map[string]*string decodeSchedulePatch produces, which is what carries the
// three states. It names one field with a value and one with an explicit null:
// a schema that lost the nullable branch would reject the revert.
func ExampleSchedulePatchRequest() any {
	expression := "0 3 * * *"
	return map[string]*string{
		"expression": &expression,
		"timezone":   nil,
	}
}

// ExampleScheduleBackfillRequest builds a decoded backfill body (the handler's
// own request struct) with both bounds and the plan-only flag set.
func ExampleScheduleBackfillRequest() any {
	return scheduleBackfillRequest{
		From:   "2026-05-04T12:00:00Z",
		To:     "2026-05-04T12:03:00Z",
		DryRun: true,
	}
}

// ExampleScheduleBackfillResult builds the real backfill response with all
// three outcomes populated: an emission, a duplicate skip (no detail) and a
// refusal carrying what the engine said.
func ExampleScheduleBackfillResult(id types.ExecutionID) any {
	from := time.Date(2026, 5, 4, 12, 0, 0, 0, time.UTC)
	to := time.Date(2026, 5, 4, 12, 3, 0, 0, time.UTC)
	return scheduleBackfillResponse{
		From:   from,
		To:     to,
		DryRun: false,
		Planned: []time.Time{
			time.Date(2026, 5, 4, 12, 1, 0, 0, time.UTC),
			time.Date(2026, 5, 4, 12, 2, 0, 0, time.UTC),
			time.Date(2026, 5, 4, 12, 3, 0, 0, time.UTC),
		},
		Emitted: []scheduleBackfillEmission{{
			Instant:     time.Date(2026, 5, 4, 12, 1, 0, 0, time.UTC),
			ExecutionID: string(id),
		}},
		Skipped: []scheduleBackfillSkipEntry{
			{Instant: time.Date(2026, 5, 4, 12, 2, 0, 0, time.UTC), Reason: control.ScheduleBackfillDuplicate},
			{
				Instant: time.Date(2026, 5, 4, 12, 3, 0, 0, time.UTC),
				Reason:  control.ScheduleBackfillRefused,
				Detail:  "engine: workflow concurrency limit reached",
			},
		},
	}
}

// ExampleOverview builds the real GET /v1/overview payload with every branch
// populated: non-null percentiles and success rate, all 24 buckets, a failing
// workflow carrying its newest error, and the cluster segment. The nullable
// KPI fields are deliberately non-null here; ExampleOverviewEmptyKPI is the
// branch that pins their null form.
func ExampleOverview() any {
	generated := time.Date(2026, 5, 4, 10, 0, 0, 0, time.UTC)
	rate := 0.75
	p50, p95 := int64(1200), int64(4800)
	lastFailed := generated.Add(-47 * time.Minute)

	counts := map[types.ExecutionStatus]int64{
		types.ExecutionStatusPending:   0,
		types.ExecutionStatusQueued:    2,
		types.ExecutionStatusPaused:    0,
		types.ExecutionStatusRunning:   3,
		types.ExecutionStatusSuccess:   24,
		types.ExecutionStatusFailed:    5,
		types.ExecutionStatusCanceling: 0,
		types.ExecutionStatusCanceled:  2,
		types.ExecutionStatusTimeout:   1,
	}
	bucket := func(i int) executionStatsBucket {
		return executionStatsBucket{Start: generated.Add(time.Duration(i-23) * time.Hour), Counts: counts}
	}
	histogram := make([]executionStatsBucket, overviewBucketCount)
	runs := make([]int64, overviewBucketCount)
	rates := make([]*float64, overviewBucketCount)
	for i := range histogram {
		histogram[i] = bucket(i)
		runs[i] = 4
		rates[i] = &rate
	}
	return overviewResponse{
		Window:      "24h",
		GeneratedAt: generated,
		KPIs: overviewKPIs{
			Runs:            37,
			RunsPrevious:    31,
			FailedPrevious:  3,
			SuccessRate:     &rate,
			P50MS:           &p50,
			P95MS:           &p95,
			ActiveWorkflows: 6,
			Sparkline:       overviewSparkline{Runs: runs, SuccessRate: rates},
		},
		Histogram: histogram,
		TopFailing: []overviewFailingRow{{
			WorkflowID:   "wf-01H8XG",
			WorkflowName: "nightly-report",
			Failed:       4,
			LastError:    "node \"Fetch\" timed out after 30s",
			LastFailedAt: &lastFailed,
		}},
		Cluster: &overviewClusterSegment{
			IsLeader: true,
			Runners:  overviewRunnerSummary{Online: 3, Total: 4, Capacity: 12, InFlight: 5},
		},
	}
}

// ExampleOverviewEmptyKPI is the other branch of OverviewKPIs: a window with
// no terminal run. success_rate, p50_ms and p95_ms must serialize as JSON null
// (not be omitted, not be 0), which is what the schema's nullable branches
// validate. The cluster segment is omitted, the shape a caller without
// management.runner.list receives.
func ExampleOverviewEmptyKPI() any {
	start := time.Date(2026, 5, 4, 10, 0, 0, 0, time.UTC)
	zero := map[types.ExecutionStatus]int64{
		types.ExecutionStatusPending:   0,
		types.ExecutionStatusQueued:    0,
		types.ExecutionStatusPaused:    0,
		types.ExecutionStatusRunning:   0,
		types.ExecutionStatusSuccess:   0,
		types.ExecutionStatusFailed:    0,
		types.ExecutionStatusCanceling: 0,
		types.ExecutionStatusCanceled:  0,
		types.ExecutionStatusTimeout:   0,
	}
	histogram := make([]executionStatsBucket, overviewBucketCount)
	for i := range histogram {
		histogram[i] = executionStatsBucket{Start: start.Add(time.Duration(i) * 7 * time.Hour), Counts: zero}
	}
	return overviewResponse{
		Window:      "7d",
		GeneratedAt: start,
		KPIs: overviewKPIs{
			Sparkline: overviewSparkline{
				Runs:        make([]int64, overviewBucketCount),
				SuccessRate: make([]*float64, overviewBucketCount),
			},
		},
		Histogram:  histogram,
		TopFailing: []overviewFailingRow{},
	}
}

// ExampleConcurrencyResetRequest builds a reset body with both opt-ins set and
// the workflow-name confirmation they require, so the two booleans and
// confirm_workflow the schema publishes are validated against the real request
// fields rather than an empty object.
func ExampleConcurrencyResetRequest() any {
	return resetWorkflowConcurrencyRequest{Apply: true, IncludeLive: true, ConfirmWorkflow: "health-check"}
}

// ExampleConcurrencyResetResponse builds an APPLIED reset response with one
// live execution (graph present) and one already-missing execution, so both
// evidence branches and the optional status field are exercised.
func ExampleConcurrencyResetResponse(liveID, missingID types.ExecutionID) any {
	return concurrencyResetResponse{
		Applied:     true,
		IncludeLive: true,
		Inspected:   2,
		Reclaimed:   2,
		Candidates: []concurrencyResetCandidate{
			{
				ExecutionID: liveID,
				Workflow:    "health-check",
				Status:      types.ExecutionStatusRunning,
				AgeMS:       90_000,
				Evidence:    engine.OrphanEvidenceGraphMissing,
			},
			{
				ExecutionID: missingID,
				Workflow:    "health-check",
				AgeMS:       120_000,
				Evidence:    engine.OrphanEvidenceExecutionMissing,
			},
		},
	}
}

// ExampleConcurrencyResetPreview builds the DRY-RUN response: nothing was
// written, so applied is false and reclaimed is 0, while the candidate list
// still names what an apply would converge.
func ExampleConcurrencyResetPreview(id types.ExecutionID) any {
	return concurrencyResetResponse{
		Applied:     false,
		IncludeLive: false,
		Inspected:   1,
		Reclaimed:   0,
		Candidates: []concurrencyResetCandidate{
			{
				ExecutionID: id,
				Workflow:    "health-check",
				Status:      types.ExecutionStatusQueued,
				AgeMS:       30_000,
				Evidence:    engine.OrphanEvidenceGraphMissing,
			},
		},
	}
}

// ExampleExecutionDetailWithDiagnostics builds the ?include=inputs,history
// payload. It exercises both opt-in fields plus the tri-state retryable inside
// an attempt summary, so a renamed JSON tag or a lost omitempty surfaces in the
// contract test.
func ExampleExecutionDetailWithDiagnostics() any {
	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	retryable := false
	return engine.ExecutionDetail{
		ExecutionID: "exec-01H8XG",
		Status:      types.ExecutionStatusRunning,
		CreatedAt:   &now,
		UpdatedAt:   &now,
		Nodes: []engine.NodeDetail{{
			Name:          "Fetch",
			Status:        types.NodeStatusFailed,
			Attempt:       2,
			ResolvedInput: map[string]any{"order_id": "ord_1", "amount": 12.5},
			AttemptHistory: []engine.NodeAttemptSummary{{
				Attempt:    1,
				Status:     types.NodeStatusFailed,
				Error:      "http.timeout",
				ErrorKind:  types.ErrorKindTransient,
				ErrorCode:  "http.timeout",
				Retryable:  &retryable,
				StartedAt:  &now,
				FinishedAt: &now,
			}},
		}},
	}
}

// ExampleWorkflowDraftCreateRequest builds the canonical
// POST /v1/workflows/{id}/drafts body.
func ExampleWorkflowDraftCreateRequest() any {
	return workflowDraftCreateRequest{
		Definition:     json.RawMessage(`{"name":"draft-check","version":"v1","nodes":[{"id":"n1","name":"Start","type":"xflow.start"}]}`),
		EditorMetadata: json.RawMessage(`{"viewport":{"x":10,"y":20}}`),
		Comment:        "please review",
	}
}

// ExampleWorkflowDraft builds a settled (published) draft row with every
// optional field populated, so the WorkflowDraft schema is bound to the real
// handler projection rather than a hand-written stand-in.
func ExampleWorkflowDraft() any {
	reviewed := time.Date(2026, 11, 27, 10, 5, 0, 0, time.UTC)
	published := time.Date(2026, 11, 27, 10, 10, 0, 0, time.UTC)
	return workflowDraftResponse{
		DraftID:          "draft-01H8XG",
		WorkflowID:       "wf-01H8XG",
		Namespace:        "default",
		Status:           "published",
		Definition:       json.RawMessage(`{"name":"draft-check","version":"v1","nodes":[]}`),
		EditorMetadata:   json.RawMessage(`{"viewport":{"x":10,"y":20}}`),
		ValidationReport: json.RawMessage(`{"valid":true,"compile_errors":[],"param_issues":[],"warnings":[],"summary":{"node_count":0}}`),
		Author:           "agent@example",
		Comment:          "please review",
		Reviewer:         "reviewer@example",
		ReviewComment:    "looks good",
		ReviewedAt:       &reviewed,
		PublishedVersion: "v1",
		PublishedAt:      &published,
		CreatedAt:        time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC),
		UpdatedAt:        published,
	}
}

// ExampleWorkflowDraftListResponse builds a one-row draft page.
func ExampleWorkflowDraftListResponse() any {
	return workflowDraftListResponse{
		Drafts:   []workflowDraftResponse{ExampleWorkflowDraft().(workflowDraftResponse)},
		Total:    1,
		Page:     1,
		PageSize: 20,
	}
}

// ExampleWorkflowDraftPublishResponse builds the publish payload: the settled
// draft plus the registration result.
func ExampleWorkflowDraftPublishResponse() any {
	return publishWorkflowDraftResponse{
		Draft: ExampleWorkflowDraft().(workflowDraftResponse),
		Workflow: registerWorkflowResponse{
			WorkflowID: "wf-01H8XG",
		},
	}
}

// ExampleWorkflowDraftReviewRequest builds the optional approve/reject body.
func ExampleWorkflowDraftReviewRequest() any {
	return workflowDraftReviewRequest{Comment: "looks good"}
}

// ExampleExecutionChildrenResponse builds the GET
// /v1/executions/{id}/children data payload.
func ExampleExecutionChildrenResponse() any {
	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	return executionChildrenResponse{
		Children: []executionChildItem{{
			ExecutionID: "exec-child",
			WorkflowID:  "wf-01H8XG",
			Status:      types.ExecutionStatusSuccess,
			TriggerKind: types.TriggerKindSubWorkflow,
			ParentNode:  "sub",
			CreatedAt:   &now,
			FinishedAt:  &now,
		}},
		Total:    1,
		Page:     1,
		PageSize: 20,
	}
}
