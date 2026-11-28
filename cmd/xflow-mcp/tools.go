package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/sdk/xflow"
	"github.com/xbcio/xflow/types"
)

// toolSpec is one MCP tool: its advertised JSON Schema and annotations plus the
// handler that runs it. ReadOnly is the single source of truth for both the
// annotations and --read-only filtering.
type toolSpec struct {
	Name        string
	Title       string
	Description string
	ReadOnly    bool
	Destructive bool
	Idempotent  bool
	OpenWorld   bool
	InputSchema map[string]any
	handler     func(context.Context, *xflow.Remote, json.RawMessage) (any, error)
}

// toolError is a stable, tool-level failure: the request reached the MCP server
// and was refused before (or instead of) an API call. It is reported through
// isError rather than a JSON-RPC error so the model can read the code and fix
// its arguments.
type toolError struct {
	Code    string
	Message string
	Details any
}

func (e *toolError) Error() string { return e.Message }

func toolErrorf(code, format string, args ...any) *toolError {
	return &toolError{Code: code, Message: fmt.Sprintf(format, args...)}
}

// toolSpecs returns the invoke tools plus the authoring tools, in a stable
// order. ReadOnly is the single source of truth for both the MCP annotation and
// --read-only filtering, so save/rollback (and run/signal/cancel) disappear
// together in read-only mode.
func toolSpecs() []toolSpec {
	return []toolSpec{
		{
			Name:        "xflow_list_workflows",
			Title:       "List workflows",
			Description: "List the workflows this token may invoke. Returns id, name, version, description and trigger summary per row.",
			ReadOnly:    true,
			Idempotent:  true,
			InputSchema: schemaObject(map[string]any{
				"query": schemaString("Optional search text matched against the workflow name or id."),
				"limit": schemaInt("Page size (1-200).", 1, 200),
				"page":  schemaInt("1-based page number.", 1, 100000),
			}),
			handler: handleListWorkflows,
		},
		{
			Name:        "xflow_get_workflow",
			Title:       "Get workflow",
			Description: "Read one workflow. The default summary view omits editor metadata and returns params_schema and entry_nodes so an agent can discover how to call it.",
			ReadOnly:    true,
			Idempotent:  true,
			InputSchema: schemaObject(map[string]any{
				"workflow_id": schemaString("Workflow id returned by xflow_list_workflows."),
				"view":        schemaEnum("Projection to return.", "summary", "def", "full"),
				"version":     schemaString("Optional published version; omitted reads the current record."),
			}, "workflow_id"),
			handler: handleGetWorkflow,
		},
		{
			Name:        "xflow_run_workflow",
			Title:       "Run workflow",
			Description: "Start a registered workflow and wait briefly for it to finish or suspend. Use params for a params-driven DAG, or entry plus input to start at a named node; the two forms are mutually exclusive.",
			OpenWorld:   true,
			InputSchema: schemaObject(map[string]any{
				"workflow_id":     schemaString("Workflow id to run."),
				"params":          schemaObjectArg("Params object for a params-driven submission. Mutually exclusive with entry/input."),
				"entry":           schemaString("Entry node name for an explicit invocation."),
				"input":           schemaObjectArg("Input object for the entry node."),
				"version":         schemaString("Optional published version to pin."),
				"test":            schemaBool("Run pinned nodes as a test run (mock outputs) instead of executing them."),
				"wait_seconds":    schemaInt("How long to wait for completion or suspension (0-60). Defaults to 30.", 0, 60),
				"idempotency_key": schemaString("Client-chosen idempotency key; a retry with the same key returns the first execution."),
			}, "workflow_id"),
			handler: handleRunWorkflow,
		},
		{
			Name:        "xflow_wait_execution",
			Title:       "Wait for execution",
			Description: "Wait for an execution to become terminal, or (until=suspended) to park on a suspended node once there is nothing more to wait for.",
			ReadOnly:    true,
			Idempotent:  true,
			OpenWorld:   true,
			InputSchema: schemaObject(map[string]any{
				"execution_id":    schemaString("Execution id to wait for."),
				"timeout_seconds": schemaInt("Wait budget in seconds (1-600). Defaults to 30.", 1, 600),
				"until":           schemaEnum("State that satisfies the wait.", "terminal", "suspended"),
			}, "execution_id"),
			handler: handleWaitExecution,
		},
		{
			Name:        "xflow_list_executions",
			Title:       "List executions",
			Description: "List executions in the token's namespace, optionally narrowed by workflow id and status.",
			ReadOnly:    true,
			Idempotent:  true,
			InputSchema: schemaObject(map[string]any{
				"workflow_id": schemaString("Only return executions submitted under this workflow id."),
				"status":      schemaString("Lifecycle status filter (pending, queued, paused, running, success, failed, canceling, canceled, timeout)."),
				"limit":       schemaInt("Page size (1-200).", 1, 200),
				"page":        schemaInt("1-based page number.", 1, 100000),
			}),
			handler: handleListExecutions,
		},
		{
			Name:        "xflow_inspect_execution",
			Title:       "Inspect execution",
			Description: "Read an execution's status and node details. Pass nodes to have the server return only those nodes.",
			ReadOnly:    true,
			Idempotent:  true,
			OpenWorld:   true,
			InputSchema: schemaObject(map[string]any{
				"execution_id": schemaString("Execution id to inspect."),
				"nodes":        schemaStringArray("Optional node names to include; omitted returns every node."),
			}, "execution_id"),
			handler: handleInspectExecution,
		},
		{
			Name:        "xflow_signal_execution",
			Title:       "Signal execution",
			Description: "Deliver a named signal to a suspended node (for example an approval decision). The call always carries an idempotency key, generated when the caller omits one.",
			InputSchema: schemaObject(map[string]any{
				"execution_id":    schemaString("Execution id to signal."),
				"signal_name":     schemaString("Signal name the suspended node is waiting on."),
				"data":            schemaObjectArg("Optional signal payload."),
				"idempotency_key": schemaString("Explicit idempotency key; generated as a UUID when omitted."),
			}, "execution_id", "signal_name"),
			handler: handleSignalExecution,
		},
		{
			Name:        "xflow_cancel_execution",
			Title:       "Cancel execution",
			Description: "Cancel a running execution and release its suspended nodes. This is destructive: work already leased to a runner may still finish.",
			Destructive: true,
			Idempotent:  true,
			InputSchema: schemaObject(map[string]any{
				"execution_id": schemaString("Execution id to cancel."),
			}, "execution_id"),
			handler: handleCancelExecution,
		},
		{
			Name:        "xflow_list_node_types",
			Title:       "List node types",
			Description: "List the node types available for authoring, optionally for one namespace (which merges runner-reported types). format=jsonschema returns the clean LLM Structured Outputs projection.",
			ReadOnly:    true,
			Idempotent:  true,
			InputSchema: schemaObject(map[string]any{
				"namespace": schemaString("Optional namespace whose live runner types are merged."),
				"format":    schemaEnum("Projection to return.", "form", "jsonschema"),
			}),
			handler: handleListNodeTypes,
		},
		{
			Name:        "xflow_get_node_schema",
			Title:       "Get node schemas",
			Description: "Read the parameter schema of up to 5 node types in one call. Use this before authoring a node so every parameter name and enum value is right.",
			ReadOnly:    true,
			Idempotent:  true,
			InputSchema: schemaObject(map[string]any{
				"types":   schemaStringArray("Node types to read; at most 5 per call."),
				"version": schemaInt("Registered version; 0 selects the latest.", 0, 1000),
				"format":  schemaEnum("Projection to return.", "form", "jsonschema"),
			}, "types"),
			handler: handleGetNodeSchema,
		},
		{
			Name:        "xflow_validate_workflow",
			Title:       "Validate workflow",
			Description: "Validate a workflow definition through POST /v1/workflows/validate. Nothing is saved. Read valid plus compile_errors, param_issues and warnings, fix them, and call again before saving.",
			ReadOnly:    true,
			Idempotent:  true,
			InputSchema: schemaObject(map[string]any{
				"workflow": schemaObjectArg("The WorkflowDef object to validate."),
				"strict":   schemaBool("Closed-object and strict type checks. Defaults to true."),
			}, "workflow"),
			handler: handleValidateWorkflow,
		},
		{
			Name:        "xflow_save_workflow",
			Title:       "Save workflow",
			Description: "Validate a workflow definition strictly, then create it (no workflow_id) or replace that id. A validation failure saves nothing. This is a write tool and is disabled under --read-only.",
			Destructive: true,
			Idempotent:  true,
			InputSchema: schemaObject(map[string]any{
				"workflow":    schemaObjectArg("The WorkflowDef object to validate and save."),
				"workflow_id": schemaString("Replace this workflow id; omit to create a new workflow."),
				"strict":      schemaBool("Closed-object and strict type checks. Defaults to true."),
			}, "workflow"),
			handler: handleSaveWorkflow,
		},
		{
			Name:        "xflow_rollback_workflow",
			Title:       "Rollback workflow",
			Description: "Install a previously published workflow version as the current record. This is a definition write and is disabled under --read-only.",
			Destructive: true,
			Idempotent:  true,
			InputSchema: schemaObject(map[string]any{
				"workflow_id": schemaString("Workflow id to roll back."),
				"version":     schemaString("Published version to restore."),
			}, "workflow_id", "version"),
			handler: handleRollbackWorkflow,
		},
		{
			Name:        "xflow_create_workflow_draft",
			Title:       "Create workflow draft",
			Description: "Submit a workflow definition as a draft for human review. The server validates it strictly and records the validation report; nothing becomes live. This is a write tool and is disabled under --read-only.",
			Idempotent:  false,
			InputSchema: schemaObject(map[string]any{
				"workflow_id":     schemaString("Workflow id the draft proposes a definition for."),
				"workflow":        schemaObjectArg("The WorkflowDef object to validate and park in pending_review."),
				"editor_metadata": schemaObjectArg("Optional editor metadata retained with the draft."),
				"comment":         schemaString("Optional submission note for the reviewer."),
			}, "workflow_id", "workflow"),
			handler: handleCreateWorkflowDraft,
		},
		{
			Name:        "xflow_list_workflow_drafts",
			Title:       "List workflow drafts",
			Description: "List a workflow's drafts, newest first, optionally narrowed to one review status.",
			ReadOnly:    true,
			Idempotent:  true,
			InputSchema: schemaObject(map[string]any{
				"workflow_id": schemaString("Workflow id whose drafts to list."),
				"status":      schemaEnum("Review status filter.", "pending_review", "approved", "rejected", "published"),
				"limit":       schemaInt("Page size (1-200).", 1, 200),
				"page":        schemaInt("1-based page number.", 1, 100000),
			}, "workflow_id"),
			handler: handleListWorkflowDrafts,
		},
	}
}

func handleListWorkflows(ctx context.Context, remote *xflow.Remote, raw json.RawMessage) (any, error) {
	var args struct {
		Query string `json:"query"`
		Limit int    `json:"limit"`
		Page  int    `json:"page"`
	}
	if err := decodeToolArgs(raw, &args); err != nil {
		return nil, err
	}
	if args.Limit < 0 || args.Page < 0 {
		return nil, toolErrorf("invalid_arguments", "limit and page must not be negative")
	}
	page, err := remote.ListWorkflows(ctx, xflow.RemoteWorkflowQuery{
		Q: args.Query, Page: args.Page, PageSize: args.Limit,
	})
	if err != nil {
		return nil, err
	}
	out := map[string]any{"workflows": page.Workflows, "total": page.Total}
	if args.Page > 0 {
		out["page"] = args.Page
	}
	if args.Limit > 0 {
		out["limit"] = args.Limit
	}
	return out, nil
}

func handleGetWorkflow(ctx context.Context, remote *xflow.Remote, raw json.RawMessage) (any, error) {
	var args struct {
		WorkflowID string `json:"workflow_id"`
		View       string `json:"view"`
		Version    string `json:"version"`
	}
	if err := decodeToolArgs(raw, &args); err != nil {
		return nil, err
	}
	if strings.TrimSpace(args.WorkflowID) == "" {
		return nil, toolErrorf("invalid_arguments", "workflow_id is required")
	}
	view := args.View
	if view == "" {
		view = "summary"
	}
	switch view {
	case "summary", "def", "full":
	default:
		return nil, toolErrorf("invalid_arguments", "view must be one of: summary, def, full")
	}
	data, err := remote.GetWorkflow(ctx, types.WorkflowID(args.WorkflowID), view, args.Version)
	if err != nil {
		return nil, err
	}
	var payload any
	if len(data) > 0 {
		dec := json.NewDecoder(bytes.NewReader(data))
		dec.UseNumber()
		if err := dec.Decode(&payload); err != nil {
			return nil, fmt.Errorf("decode workflow payload: %w", err)
		}
	}
	out := map[string]any{"workflow": payload, "view": view}
	if args.Version != "" {
		out["version"] = args.Version
	}
	return out, nil
}

func handleRunWorkflow(ctx context.Context, remote *xflow.Remote, raw json.RawMessage) (any, error) {
	var args struct {
		WorkflowID     string         `json:"workflow_id"`
		Params         map[string]any `json:"params"`
		Entry          string         `json:"entry"`
		Input          map[string]any `json:"input"`
		Version        string         `json:"version"`
		Test           bool           `json:"test"`
		WaitSeconds    *int           `json:"wait_seconds"`
		IdempotencyKey string         `json:"idempotency_key"`
	}
	if err := decodeToolArgs(raw, &args); err != nil {
		return nil, err
	}
	if strings.TrimSpace(args.WorkflowID) == "" {
		return nil, toolErrorf("invalid_arguments", "workflow_id is required")
	}

	paramsPresent := hasArgument(raw, "params") && args.Params != nil
	entryPresent := hasArgument(raw, "entry") && strings.TrimSpace(args.Entry) != ""
	inputPresent := hasArgument(raw, "input") && args.Input != nil
	switch {
	case paramsPresent && (entryPresent || inputPresent):
		return nil, toolErrorf("invalid_arguments", "params and entry/input are mutually exclusive: submit with params, or invoke with entry plus input")
	case !paramsPresent && !entryPresent:
		return nil, toolErrorf("invalid_arguments", "either params or entry is required")
	case inputPresent && !entryPresent:
		return nil, toolErrorf("invalid_arguments", "input requires entry")
	}

	waitSeconds := 30
	if args.WaitSeconds != nil {
		waitSeconds = *args.WaitSeconds
	}
	if waitSeconds < 0 || waitSeconds > 60 {
		return nil, toolErrorf("invalid_arguments", "wait_seconds must be between 0 and 60")
	}

	opts := make([]xflow.InvokeOption, 0, 3)
	if args.Version != "" {
		opts = append(opts, xflow.WithWorkflowVersion(args.Version))
	}
	if args.Test {
		opts = append(opts, xflow.WithTestRun())
	}
	if args.IdempotencyKey != "" {
		opts = append(opts, xflow.WithIdempotencyKey(args.IdempotencyKey))
	}

	var (
		executionID types.ExecutionID
		status      types.ExecutionStatus
		err         error
	)
	workflowID := types.WorkflowID(args.WorkflowID)
	if waitSeconds == 0 {
		var res xflow.InvokeResult
		if paramsPresent {
			res, err = remote.SubmitWithResult(ctx, workflowID, args.Params, opts...)
		} else {
			res, err = remote.InvokeWithResult(ctx, workflowID, xflow.EntryNode(args.Entry), args.Input, opts...)
		}
		if err != nil {
			return nil, err
		}
		return markUntrusted(map[string]any{
			"execution_id": res.ExecutionID,
			"status":       res.Status,
			"timed_out":    false,
		}), nil
	}

	wait := time.Duration(waitSeconds) * time.Second
	waitCtx, cancel := context.WithTimeout(ctx, wait+10*time.Second)
	defer cancel()
	var outcome xflow.RemoteWaitOutcome
	if paramsPresent {
		outcome, err = remote.SubmitWithWait(waitCtx, workflowID, args.Params, wait, opts...)
	} else {
		outcome, err = remote.InvokeWithWait(waitCtx, workflowID, xflow.EntryNode(args.Entry), args.Input, wait, opts...)
	}
	if err != nil {
		return nil, err
	}
	executionID, status = outcome.ExecutionID, outcome.Status
	if outcome.Detail == nil {
		return markUntrusted(map[string]any{
			"execution_id": executionID,
			"status":       status,
			"timed_out":    true,
		}), nil
	}
	return executionPayload(*outcome.Detail, outcome.TimedOut), nil
}

func handleWaitExecution(ctx context.Context, remote *xflow.Remote, raw json.RawMessage) (any, error) {
	var args struct {
		ExecutionID    string `json:"execution_id"`
		TimeoutSeconds *int   `json:"timeout_seconds"`
		Until          string `json:"until"`
	}
	if err := decodeToolArgs(raw, &args); err != nil {
		return nil, err
	}
	if strings.TrimSpace(args.ExecutionID) == "" {
		return nil, toolErrorf("invalid_arguments", "execution_id is required")
	}
	timeout := 30
	if args.TimeoutSeconds != nil {
		timeout = *args.TimeoutSeconds
	}
	if timeout < 1 || timeout > 600 {
		return nil, toolErrorf("invalid_arguments", "timeout_seconds must be between 1 and 600")
	}
	until := args.Until
	if until == "" {
		until = "terminal"
	}
	switch until {
	case "terminal", "suspended":
	default:
		return nil, toolErrorf("invalid_arguments", "until must be one of: terminal, suspended")
	}

	detail, timedOut, err := waitForExecution(ctx, remote, types.ExecutionID(args.ExecutionID), until, time.Duration(timeout)*time.Second)
	if err != nil {
		return nil, err
	}
	return executionPayload(detail, timedOut), nil
}

func handleListExecutions(ctx context.Context, remote *xflow.Remote, raw json.RawMessage) (any, error) {
	var args struct {
		WorkflowID string `json:"workflow_id"`
		Status     string `json:"status"`
		Limit      int    `json:"limit"`
		Page       int    `json:"page"`
	}
	if err := decodeToolArgs(raw, &args); err != nil {
		return nil, err
	}
	if args.Limit < 0 || args.Page < 0 {
		return nil, toolErrorf("invalid_arguments", "limit and page must not be negative")
	}
	page, err := remote.ListExecutions(ctx, xflow.RemoteExecutionQuery{
		WorkflowID: types.WorkflowID(args.WorkflowID),
		Status:     types.ExecutionStatus(args.Status),
		Page:       args.Page,
		PageSize:   args.Limit,
	})
	if err != nil {
		return nil, err
	}
	out := map[string]any{"executions": page.Executions, "total": page.Total}
	if args.Page > 0 {
		out["page"] = args.Page
	}
	if args.Limit > 0 {
		out["limit"] = args.Limit
	}
	return out, nil
}

func handleInspectExecution(ctx context.Context, remote *xflow.Remote, raw json.RawMessage) (any, error) {
	var args struct {
		ExecutionID string   `json:"execution_id"`
		Nodes       []string `json:"nodes"`
	}
	if err := decodeToolArgs(raw, &args); err != nil {
		return nil, err
	}
	if strings.TrimSpace(args.ExecutionID) == "" {
		return nil, toolErrorf("invalid_arguments", "execution_id is required")
	}
	var (
		detail engine.ExecutionDetail
		err    error
	)
	if len(args.Nodes) > 0 {
		detail, err = remote.InspectNodes(ctx, types.ExecutionID(args.ExecutionID), args.Nodes...)
	} else {
		detail, err = remote.Inspect(ctx, types.ExecutionID(args.ExecutionID))
	}
	if err != nil {
		return nil, err
	}
	payload, err := toJSONMap(detail)
	if err != nil {
		return nil, err
	}
	return markUntrusted(payload), nil
}

func handleSignalExecution(ctx context.Context, remote *xflow.Remote, raw json.RawMessage) (any, error) {
	var args struct {
		ExecutionID    string         `json:"execution_id"`
		SignalName     string         `json:"signal_name"`
		Data           map[string]any `json:"data"`
		IdempotencyKey string         `json:"idempotency_key"`
	}
	if err := decodeToolArgs(raw, &args); err != nil {
		return nil, err
	}
	if strings.TrimSpace(args.ExecutionID) == "" {
		return nil, toolErrorf("invalid_arguments", "execution_id is required")
	}
	if strings.TrimSpace(args.SignalName) == "" {
		return nil, toolErrorf("invalid_arguments", "signal_name is required")
	}
	key := strings.TrimSpace(args.IdempotencyKey)
	if key == "" {
		var err error
		key, err = newUUIDv4()
		if err != nil {
			return nil, err
		}
	}
	res, err := remote.SignalWithIdempotencyKey(ctx, types.ExecutionID(args.ExecutionID), args.SignalName, args.Data, key)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"execution_id":    args.ExecutionID,
		"signal_name":     args.SignalName,
		"idempotency_key": key,
		"accepted":        res.Accepted,
		"outcome":         res.Outcome,
		"resumed":         res.Resumed,
		"buffered":        res.Buffered,
		"duplicate":       res.Duplicate,
	}, nil
}

func handleCancelExecution(ctx context.Context, remote *xflow.Remote, raw json.RawMessage) (any, error) {
	var args struct {
		ExecutionID string `json:"execution_id"`
	}
	if err := decodeToolArgs(raw, &args); err != nil {
		return nil, err
	}
	if strings.TrimSpace(args.ExecutionID) == "" {
		return nil, toolErrorf("invalid_arguments", "execution_id is required")
	}
	if err := remote.Cancel(ctx, types.ExecutionID(args.ExecutionID)); err != nil {
		return nil, err
	}
	return map[string]any{"execution_id": args.ExecutionID, "canceled": true}, nil
}

// waitForExecution bounds one wait-route hold. The extra margin lets the
// server's own 202 arrive before the caller's context expires; if it does not,
// the status is read back with a short independent request so a timeout still
// reports the execution's state instead of only an error.
func waitForExecution(ctx context.Context, remote *xflow.Remote, id types.ExecutionID, until string, wait time.Duration) (engine.ExecutionDetail, bool, error) {
	waitCtx, cancel := context.WithTimeout(ctx, wait+5*time.Second)
	defer cancel()
	detail, timedOut, err := remote.WaitUntil(waitCtx, id, until, wait)
	if err == nil {
		return detail, timedOut, nil
	}
	if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(waitCtx.Err(), context.DeadlineExceeded) {
		return engine.ExecutionDetail{}, false, err
	}
	inspectCtx, inspectCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer inspectCancel()
	inspected, inspectErr := remote.InspectNodes(inspectCtx, id)
	if inspectErr == nil {
		return inspected, true, nil
	}
	return engine.ExecutionDetail{ExecutionID: id}, true, nil
}

// executionPayload is the compact result of a run or wait: identity, state,
// final output, error, and — while suspended — the nodes that are waiting, so
// the caller knows which signal to send.
func executionPayload(detail engine.ExecutionDetail, timedOut bool) map[string]any {
	payload := map[string]any{
		"execution_id": detail.ExecutionID,
		"status":       detail.Status,
		"timed_out":    timedOut,
	}
	if detail.WorkflowID != "" {
		payload["workflow_id"] = detail.WorkflowID
	}
	if detail.Error != "" {
		payload["error"] = detail.Error
	}
	if !timedOut {
		if detail.Output != nil {
			payload["output"] = detail.Output
		}
		if detail.TerminalNode != "" {
			payload["terminal_node"] = detail.TerminalNode
		}
		suspended := make([]map[string]any, 0, 1)
		for _, node := range detail.Nodes {
			if node.Status == types.NodeStatusSuspended || node.Status == types.NodeStatusWaiting {
				suspended = append(suspended, map[string]any{"name": node.Name, "status": node.Status})
			}
		}
		if len(suspended) > 0 {
			payload["suspended_nodes"] = suspended
		}
	}
	return markUntrusted(payload)
}

// markUntrusted frames a payload as external data and strips control bytes.
// The framing is applied after cleaning so the warning itself is authoritative.
func markUntrusted(payload map[string]any) map[string]any {
	cleaned, _ := stripControlChars(payload).(map[string]any)
	if cleaned == nil {
		cleaned = map[string]any{}
	}
	cleaned["untrusted_external_data"] = true
	cleaned["warning"] = untrustedWarning
	return cleaned
}

// decodeToolArgs decodes tool arguments into dst, rejecting unknown fields so a
// typo fails loudly instead of being silently dropped.
func decodeToolArgs(raw json.RawMessage, dst any) error {
	if len(bytes.TrimSpace(raw)) == 0 {
		raw = json.RawMessage("{}")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return toolErrorf("invalid_arguments", "invalid arguments: %v", err)
	}
	return nil
}

// hasArgument reports whether key is present in the raw arguments object and is
// not JSON null.
func hasArgument(raw json.RawMessage, key string) bool {
	if len(bytes.TrimSpace(raw)) == 0 {
		return false
	}
	var args map[string]json.RawMessage
	if err := json.Unmarshal(raw, &args); err != nil {
		return false
	}
	value, ok := args[key]
	if !ok {
		return false
	}
	trimmed := bytes.TrimSpace(value)
	return len(trimmed) > 0 && string(trimmed) != "null"
}

// toJSONMap converts a struct into the JSON data model so payload framing can
// add fields without redefining the struct.
func toJSONMap(v any) (map[string]any, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var out map[string]any
	if err := dec.Decode(&out); err != nil {
		return nil, err
	}
	return out, nil
}

// newUUIDv4 mints the idempotency key a signal call carries when the caller did
// not choose one. The UUID spelling is what the CLI and SDK already use, so a
// key from either side is recognised everywhere.
func newUUIDv4() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("generate idempotency key: %w", err)
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16]), nil
}

// Schema helpers. The subset is deliberately small — type, properties,
// required, enum, items, bounds and additionalProperties — because it is the
// subset every mainstream structured-output implementation accepts.

func handleListNodeTypes(ctx context.Context, remote *xflow.Remote, raw json.RawMessage) (any, error) {
	var args struct {
		Namespace string `json:"namespace"`
		Format    string `json:"format"`
	}
	if err := decodeToolArgs(raw, &args); err != nil {
		return nil, err
	}
	format, err := normalizeNodeFormat(args.Format)
	if err != nil {
		return nil, err
	}
	var (
		payload []byte
		rerr    error
	)
	if format == "jsonschema" {
		payload, rerr = remote.ListNodeTypesJSONSchema(ctx, args.Namespace)
	} else {
		payload, rerr = remote.ListNodeTypes(ctx, args.Namespace)
	}
	if rerr != nil {
		return nil, rerr
	}
	return decodeJSONValue(payload)
}

func handleGetNodeSchema(ctx context.Context, remote *xflow.Remote, raw json.RawMessage) (any, error) {
	var args struct {
		Types   []string `json:"types"`
		Version int      `json:"version"`
		Format  string   `json:"format"`
	}
	if err := decodeToolArgs(raw, &args); err != nil {
		return nil, err
	}
	if len(args.Types) == 0 {
		return nil, toolErrorf("invalid_arguments", "types must name at least one node type")
	}
	if len(args.Types) > 5 {
		return nil, toolErrorf("invalid_arguments", "types accepts at most 5 node types per call; got %d", len(args.Types))
	}
	format, err := normalizeNodeFormat(args.Format)
	if err != nil {
		return nil, err
	}
	out := make([]any, 0, len(args.Types))
	for _, typ := range args.Types {
		if strings.TrimSpace(typ) == "" {
			return nil, toolErrorf("invalid_arguments", "types must not contain an empty entry")
		}
		var (
			payload []byte
			rerr    error
		)
		if format == "jsonschema" {
			payload, rerr = remote.GetNodeTypeJSONSchema(ctx, typ, args.Version)
		} else {
			payload, rerr = remote.GetNodeType(ctx, typ, args.Version)
		}
		if rerr != nil {
			return nil, rerr
		}
		decoded, derr := decodeJSONValue(payload)
		if derr != nil {
			return nil, fmt.Errorf("decode %s schema: %w", typ, derr)
		}
		out = append(out, map[string]any{"node_type": typ, "schema": decoded})
	}
	return map[string]any{"node_types": out, "total": len(out)}, nil
}

func handleValidateWorkflow(ctx context.Context, remote *xflow.Remote, raw json.RawMessage) (any, error) {
	var args struct {
		Workflow map[string]any `json:"workflow"`
		Strict   *bool          `json:"strict"`
	}
	if err := decodeToolArgs(raw, &args); err != nil {
		return nil, err
	}
	def, err := decodeWorkflowDef(args.Workflow)
	if err != nil {
		return nil, err
	}
	strict := args.Strict == nil || *args.Strict
	payload, err := remote.ValidateWorkflowStrict(ctx, def, strict)
	if err != nil {
		return nil, err
	}
	decoded, err := decodeJSONValue(payload)
	if err != nil {
		return nil, fmt.Errorf("decode validation response: %w", err)
	}
	return decoded, nil
}

func handleSaveWorkflow(ctx context.Context, remote *xflow.Remote, raw json.RawMessage) (any, error) {
	var args struct {
		Workflow   map[string]any `json:"workflow"`
		WorkflowID string         `json:"workflow_id"`
		Strict     *bool          `json:"strict"`
	}
	if err := decodeToolArgs(raw, &args); err != nil {
		return nil, err
	}
	def, err := decodeWorkflowDef(args.Workflow)
	if err != nil {
		return nil, err
	}
	strict := args.Strict == nil || *args.Strict
	report, err := remote.ValidateWorkflowStrict(ctx, def, strict)
	if err != nil {
		return nil, err
	}
	decoded, err := decodeJSONValue(report)
	if err != nil {
		return nil, fmt.Errorf("decode validation response: %w", err)
	}
	valid, _ := decoded.(map[string]any)["valid"].(bool)
	if !valid {
		return nil, &toolError{
			Code:    "workflow_invalid",
			Message: "the definition did not validate; nothing was saved",
			Details: decoded,
		}
	}

	if strings.TrimSpace(args.WorkflowID) == "" {
		id, err := remote.AddWorkflowDef(ctx, def)
		if err != nil {
			return nil, err
		}
		return map[string]any{"workflow_id": id, "action": "created", "valid": true}, nil
	}
	id, err := remote.ReplaceWorkflowDef(ctx, types.WorkflowID(args.WorkflowID), def)
	if err != nil {
		return nil, err
	}
	return map[string]any{"workflow_id": id, "action": "replaced", "valid": true}, nil
}

func handleRollbackWorkflow(ctx context.Context, remote *xflow.Remote, raw json.RawMessage) (any, error) {
	var args struct {
		WorkflowID string `json:"workflow_id"`
		Version    string `json:"version"`
	}
	if err := decodeToolArgs(raw, &args); err != nil {
		return nil, err
	}
	if strings.TrimSpace(args.WorkflowID) == "" {
		return nil, toolErrorf("invalid_arguments", "workflow_id is required")
	}
	if strings.TrimSpace(args.Version) == "" {
		return nil, toolErrorf("invalid_arguments", "version is required")
	}
	result, err := remote.RollbackWorkflow(ctx, types.WorkflowID(args.WorkflowID), args.Version)
	if err != nil {
		return nil, err
	}
	return result, nil
}

func handleCreateWorkflowDraft(ctx context.Context, remote *xflow.Remote, raw json.RawMessage) (any, error) {
	var args struct {
		WorkflowID     string         `json:"workflow_id"`
		Workflow       map[string]any `json:"workflow"`
		EditorMetadata map[string]any `json:"editor_metadata"`
		Comment        string         `json:"comment"`
	}
	if err := decodeToolArgs(raw, &args); err != nil {
		return nil, err
	}
	if strings.TrimSpace(args.WorkflowID) == "" {
		return nil, toolErrorf("invalid_arguments", "workflow_id is required")
	}
	def, err := decodeWorkflowDef(args.Workflow)
	if err != nil {
		return nil, err
	}
	var metadata any
	if args.EditorMetadata != nil {
		metadata = args.EditorMetadata
	}
	draft, err := remote.CreateWorkflowDraft(ctx, types.WorkflowID(args.WorkflowID), def, metadata, args.Comment)
	if err != nil {
		return nil, err
	}
	return map[string]any{"draft": draft}, nil
}

func handleListWorkflowDrafts(ctx context.Context, remote *xflow.Remote, raw json.RawMessage) (any, error) {
	var args struct {
		WorkflowID string `json:"workflow_id"`
		Status     string `json:"status"`
		Limit      int    `json:"limit"`
		Page       int    `json:"page"`
	}
	if err := decodeToolArgs(raw, &args); err != nil {
		return nil, err
	}
	if strings.TrimSpace(args.WorkflowID) == "" {
		return nil, toolErrorf("invalid_arguments", "workflow_id is required")
	}
	switch args.Status {
	case "", "pending_review", "approved", "rejected", "published":
	default:
		return nil, toolErrorf("invalid_arguments", "status must be one of: pending_review, approved, rejected, published")
	}
	if args.Limit < 0 || args.Page < 0 {
		return nil, toolErrorf("invalid_arguments", "limit and page must not be negative")
	}
	page, err := remote.ListWorkflowDrafts(ctx, types.WorkflowID(args.WorkflowID), args.Status, args.Page, args.Limit)
	if err != nil {
		return nil, err
	}
	out := map[string]any{"drafts": page.Drafts, "total": page.Total}
	if args.Page > 0 {
		out["page"] = args.Page
	}
	if args.Limit > 0 {
		out["limit"] = args.Limit
	}
	return out, nil
}

func decodeWorkflowDef(workflow map[string]any) (*types.WorkflowDef, error) {
	if workflow == nil {
		return nil, toolErrorf("invalid_arguments", "workflow is required")
	}
	raw, err := json.Marshal(workflow)
	if err != nil {
		return nil, fmt.Errorf("encode workflow: %w", err)
	}
	var def types.WorkflowDef
	if err := json.Unmarshal(raw, &def); err != nil {
		return nil, toolErrorf("invalid_arguments", "workflow is not a valid definition: %v", err)
	}
	return &def, nil
}

func normalizeNodeFormat(format string) (string, error) {
	switch format {
	case "", "form":
		return "form", nil
	case "jsonschema":
		return "jsonschema", nil
	default:
		return "", toolErrorf("invalid_arguments", "format must be one of: form, jsonschema")
	}
}

func schemaObject(props map[string]any, required ...string) map[string]any {
	s := map[string]any{
		"type":                 "object",
		"properties":           props,
		"additionalProperties": false,
	}
	if len(required) > 0 {
		s["required"] = required
	}
	return s
}

func schemaObjectArg(description string) map[string]any {
	return map[string]any{
		"type":                 "object",
		"description":          description,
		"additionalProperties": true,
	}
}

func schemaString(description string) map[string]any {
	return map[string]any{"type": "string", "description": description}
}

func schemaBool(description string) map[string]any {
	return map[string]any{"type": "boolean", "description": description}
}

func schemaInt(description string, minimum, maximum int) map[string]any {
	return map[string]any{
		"type":        "integer",
		"description": description,
		"minimum":     minimum,
		"maximum":     maximum,
	}
}

func schemaEnum(description string, values ...string) map[string]any {
	return map[string]any{
		"type":        "string",
		"description": description,
		"enum":        values,
	}
}

func schemaStringArray(description string) map[string]any {
	return map[string]any{
		"type":        "array",
		"description": description,
		"items":       map[string]any{"type": "string"},
	}
}
