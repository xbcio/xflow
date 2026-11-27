package xflow

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/types"
)

func decodeRemoteBody(t *testing.T, body []byte) map[string]any {
	t.Helper()
	var out map[string]any
	if err := json.Unmarshal(body, &out); err != nil {
		t.Fatalf("decode request body: %v\nbody: %s", err, body)
	}
	return out
}

func TestRemoteInvokeSendsWorkflowVersion(t *testing.T) {
	f := newRemoteFakeServer(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		writeRemoteOK(t, w, http.StatusOK, map[string]any{"execution_id": "exec-1", "status": "running"})
	})
	r := newRemoteForTest(t, f)

	if _, err := r.Invoke(context.Background(), "wf-1", Start(), map[string]any{"k": "v"},
		WithWorkflowVersion("v2"), WithIdempotencyKey("key-1")); err != nil {
		t.Fatalf("Invoke: %v", err)
	}
	body := decodeRemoteBody(t, f.calls()[0].body)
	if body["version"] != "v2" {
		t.Fatalf("body.version = %v, want v2 (WithWorkflowVersion must not be dropped)", body["version"])
	}
	if body["entry"] != "start" {
		t.Fatalf("body.entry = %v, want start", body["entry"])
	}
}

func TestRemoteSubmitSendsParamsAndNoEntry(t *testing.T) {
	f := newRemoteFakeServer(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		writeRemoteOK(t, w, http.StatusOK, map[string]any{"execution_id": "exec-1", "status": "queued", "queue_position": 2})
	})
	r := newRemoteForTest(t, f)

	res, err := r.SubmitWithResult(context.Background(), "wf-1", map[string]any{"order": "o-1"}, WithIdempotencyKey("key-1"))
	if err != nil {
		t.Fatalf("SubmitWithResult: %v", err)
	}
	if res.ExecutionID != "exec-1" || res.Status != types.ExecutionStatusQueued || res.QueuePosition != 2 {
		t.Fatalf("result = %+v, want exec-1/queued/2", res)
	}
	calls := f.calls()
	if len(calls) != 1 || calls[0].path != "/v1/workflows/wf-1/execute" {
		t.Fatalf("request was %+v, want the execute route", calls)
	}
	body := decodeRemoteBody(t, calls[0].body)
	if _, ok := body["entry"]; ok {
		t.Fatalf("Submit sent an entry: %v", body)
	}
	params, _ := body["params"].(map[string]any)
	if params["order"] != "o-1" {
		t.Fatalf("body.params = %v, want order=o-1", body["params"])
	}
}

func TestRemoteInvokeAndWaitUsesShortWaitThenFallback(t *testing.T) {
	f := newRemoteFakeServer(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		if r.Method == http.MethodPost {
			writeRemoteOK(t, w, http.StatusAccepted, map[string]any{
				"execution_id": "exec-1", "status": "running", "timed_out": true,
			})
			return
		}
		writeRemoteOK(t, w, http.StatusOK, map[string]any{
			"execution_id": "exec-1", "status": "success",
			"output": map[string]any{"ok": true},
		})
	})
	r := newRemoteForTest(t, f)

	res, err := r.InvokeAndWait(context.Background(), "wf-1", Start(), nil, time.Second, WithIdempotencyKey("key-1"))
	if err != nil {
		t.Fatalf("InvokeAndWait: %v", err)
	}
	if res.ExecutionID != "exec-1" || res.Status != types.ExecutionStatusSuccess {
		t.Fatalf("result = %+v, want terminal success", res)
	}
	calls := f.calls()
	if len(calls) != 2 {
		t.Fatalf("requests = %+v, want the short wait then the fallback wait", calls)
	}
	if got := calls[0].query.Get("wait"); got != "1s" {
		t.Fatalf("wait query = %q, want 1s", got)
	}
	if calls[1].path != "/v1/executions/exec-1/wait" {
		t.Fatalf("fallback request path = %q, want the wait route", calls[1].path)
	}
}

func TestRemoteInvokeAndWaitReturnsTerminalShortWaitDirectly(t *testing.T) {
	f := newRemoteFakeServer(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		writeRemoteOK(t, w, http.StatusOK, map[string]any{
			"execution_id": "exec-1", "status": "success",
			"output": map[string]any{"ok": true},
		})
	})
	r := newRemoteForTest(t, f)
	res, err := r.InvokeAndWait(context.Background(), "wf-1", Start(), nil, time.Second, WithIdempotencyKey("key-1"))
	if err != nil {
		t.Fatalf("InvokeAndWait: %v", err)
	}
	if res.Status != types.ExecutionStatusSuccess {
		t.Fatalf("status = %q, want success", res.Status)
	}
	if len(f.calls()) != 1 {
		t.Fatalf("requests = %+v, want a single short-wait execute", f.calls())
	}
}

func TestRemoteExecuteInline(t *testing.T) {
	f := newRemoteFakeServer(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		writeRemoteOK(t, w, http.StatusOK, map[string]any{"execution_id": "exec-inline", "status": "running"})
	})
	r := newRemoteForTest(t, f)
	def := &types.WorkflowDef{Name: "inline", Nodes: []types.NodeDef{{Name: "start", Type: "test.echo"}}}
	res, err := r.ExecuteInline(context.Background(), def, InlineExecuteRequest{
		Entry: "start", Input: map[string]any{"k": "v"}, IdempotencyKey: "inline-key",
	})
	if err != nil {
		t.Fatalf("ExecuteInline: %v", err)
	}
	if res.ExecutionID != "exec-inline" {
		t.Fatalf("execution id = %q", res.ExecutionID)
	}
	call := f.calls()[0]
	if call.path != "/v1/workflows/execute" || call.header.Get("Idempotency-Key") != "inline-key" {
		t.Fatalf("request = %+v, want POST /v1/workflows/execute with the key", call)
	}
	body := decodeRemoteBody(t, call.body)
	wf, _ := body["workflow"].(map[string]any)
	if wf["name"] != "inline" {
		t.Fatalf("body.workflow.name = %v, want inline", wf["name"])
	}
}

func TestRemoteRawWorkflowDefRegistration(t *testing.T) {
	f := newRemoteFakeServer(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		writeRemoteOK(t, w, http.StatusOK, map[string]any{"workflow_id": "wf-1"})
	})
	r := newRemoteForTest(t, f)
	def := &types.WorkflowDef{Name: "raw"}
	if _, err := r.AddWorkflowDef(context.Background(), def); err != nil {
		t.Fatalf("AddWorkflowDef: %v", err)
	}
	if _, err := r.ReplaceWorkflowDef(context.Background(), "wf-1", def); err != nil {
		t.Fatalf("ReplaceWorkflowDef: %v", err)
	}
	calls := f.calls()
	if calls[0].method != http.MethodPost || calls[0].path != "/v1/workflows" {
		t.Fatalf("AddWorkflowDef request = %+v", calls[0])
	}
	if calls[1].method != http.MethodPut || calls[1].path != "/v1/workflows/wf-1" {
		t.Fatalf("ReplaceWorkflowDef request = %+v", calls[1])
	}
}

func TestRemoteReadSurface(t *testing.T) {
	f := newRemoteFakeServer(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		switch {
		case r.URL.Path == "/v1/workflows":
			writeRemoteOK(t, w, http.StatusOK, map[string]any{
				"list":  []map[string]any{{"id": "wf-1", "name": "nightly", "version": "v1"}},
				"total": 1,
			})
		case r.URL.Path == "/v1/workflows/wf-1/versions":
			writeRemoteOK(t, w, http.StatusOK, map[string]any{
				"list":  []map[string]any{{"version": "v1", "current": true}},
				"total": 1,
			})
		case r.URL.Path == "/v1/workflows/wf-1/rollback":
			writeRemoteOK(t, w, http.StatusOK, map[string]any{"workflow_id": "wf-1", "version": "v1", "unchanged": true})
		case r.URL.Path == "/v1/current-user":
			writeRemoteOK(t, w, http.StatusOK, map[string]any{"subject": "alice", "namespace": "team-a", "scopes": []string{"workflow.read"}})
		case r.URL.Path == "/v1/executions/stats":
			writeRemoteOK(t, w, http.StatusOK, map[string]any{"total": 3, "counts_by_status": map[string]any{"success": 3}})
		case r.URL.Path == "/v1/overview":
			writeRemoteOK(t, w, http.StatusOK, map[string]any{"window": "24h", "kpis": map[string]any{"runs": 3}})
		case r.URL.Path == "/v1/node-types":
			writeRemoteOK(t, w, http.StatusOK, map[string]any{"node_types": []any{}})
		case r.URL.Path == "/v1/node-types/xflow.http":
			writeRemoteOK(t, w, http.StatusOK, map[string]any{"node_type": "xflow.http"})
		case r.URL.Path == "/v1/executions/exec-1":
			writeRemoteOK(t, w, http.StatusOK, map[string]any{"execution_id": "exec-1", "status": "running"})
		default:
			// Workflow reads echo the request path so the test can assert it.
			writeRemoteOK(t, w, http.StatusOK, map[string]any{"path": r.URL.Path, "query": r.URL.RawQuery})
		}
	})
	r := newRemoteForTest(t, f)
	ctx := context.Background()

	page, err := r.ListWorkflows(ctx, RemoteWorkflowQuery{Q: "night", Page: 1, PageSize: 10})
	if err != nil || page.Total != 1 || page.Workflows[0].Name != "nightly" {
		t.Fatalf("ListWorkflows = %+v err=%v", page, err)
	}
	if got := f.calls()[0].query.Get("q"); got != "night" {
		t.Fatalf("q = %q, want night", got)
	}

	raw, err := r.GetWorkflow(ctx, "wf-1", "summary", "")
	if err != nil {
		t.Fatalf("GetWorkflow view: %v", err)
	}
	if got := f.calls()[1].query.Get("view"); got != "summary" {
		t.Fatalf("view = %q, want summary", got)
	}
	if _, err := r.GetWorkflow(ctx, "wf-1", "", "v2"); err != nil {
		t.Fatalf("GetWorkflow version: %v", err)
	}
	if got := f.calls()[2].path; got != "/v1/workflows/wf-1/versions/v2" {
		t.Fatalf("version path = %q", got)
	}

	versions, err := r.ListWorkflowVersions(ctx, "wf-1")
	if err != nil || versions.Total != 1 || versions.Versions[0].Version != "v1" {
		t.Fatalf("ListWorkflowVersions = %+v err=%v", versions, err)
	}
	if _, err := r.GetWorkflowVersion(ctx, "wf-1", "v1"); err != nil {
		t.Fatalf("GetWorkflowVersion: %v", err)
	}
	rollback, err := r.RollbackWorkflow(ctx, "wf-1", "v1")
	if err != nil || !rollback.Unchanged || rollback.Version != "v1" {
		t.Fatalf("RollbackWorkflow = %+v err=%v", rollback, err)
	}
	user, err := r.GetCurrentUser(ctx)
	if err != nil || user.Subject != "alice" || user.Namespace != "team-a" {
		t.Fatalf("GetCurrentUser = %+v err=%v", user, err)
	}
	stats, err := r.GetExecutionStats(ctx, RemoteExecutionStatsQuery{
		CreatedAfter: time.Unix(0, 0), CreatedBefore: time.Unix(3600, 0),
	})
	if err != nil || stats.Total != 3 || stats.CountsByStatus[types.ExecutionStatusSuccess] != 3 {
		t.Fatalf("GetExecutionStats = %+v err=%v", stats, err)
	}
	if _, err := r.GetOverview(ctx, "24h"); err != nil {
		t.Fatalf("GetOverview: %v", err)
	}
	if _, err := r.ListNodeTypes(ctx, "team-a"); err != nil {
		t.Fatalf("ListNodeTypes: %v", err)
	}
	if _, err := r.GetNodeType(ctx, "xflow.http", 2); err != nil {
		t.Fatalf("GetNodeType: %v", err)
	}
	if _, err := r.InspectNodes(ctx, "exec-1", "a", "b"); err != nil {
		t.Fatalf("InspectNodes: %v", err)
	}
	inspectCall := f.calls()[len(f.calls())-1]
	if got := inspectCall.query.Get("nodes"); got != "a,b" {
		t.Fatalf("nodes query = %q, want a,b", got)
	}
	_ = raw
}

func TestRemoteErrorPreservesStructuredFields(t *testing.T) {
	f := newRemoteFakeServer(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{
			"success": false,
			"code": "workflow_param_invalid",
			"message": "parameter validation failed",
			"retryable": true,
			"details": {"node": "start"},
			"data": {"param_issues": [{"node":"start","path":"/parameters/x","code":"required","message":"missing","severity":"error"}]},
			"trace_id": "0123456789abcdef0123456789abcdef"
		}`))
	})
	r := newRemoteForTest(t, f)

	_, err := r.SubmitWithResult(context.Background(), "wf-1", nil, WithIdempotencyKey("key-1"))
	if err == nil {
		t.Fatal("Submit succeeded, want a RemoteError")
	}
	var remoteErr *RemoteError
	if !errors.As(err, &remoteErr) {
		t.Fatalf("error = %T, want *RemoteError", err)
	}
	if len(remoteErr.ParamIssues) != 1 || remoteErr.ParamIssues[0].Node != "start" {
		t.Fatalf("ParamIssues = %+v, want the server's issue", remoteErr.ParamIssues)
	}
	if len(remoteErr.Details) == 0 {
		t.Fatal("Details were not preserved")
	}
	if remoteErr.ServerRetryable == nil || !*remoteErr.ServerRetryable {
		t.Fatalf("ServerRetryable = %v, want true", remoteErr.ServerRetryable)
	}
	// The server's hint wins over the 400 status table.
	if !remoteErr.Retryable() {
		t.Fatal("Retryable() = false, want the server's retryable=true")
	}
}

func TestRemoteErrorConcurrencyUnavailableIsNotRetryable(t *testing.T) {
	f := newRemoteFakeServer(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		writeRemoteFail(w, http.StatusServiceUnavailable, "workflow_concurrency_unavailable", "no slot")
	})
	r := newRemoteForTest(t, f)
	_, err := r.SubmitWithResult(context.Background(), "wf-1", nil, WithIdempotencyKey("key-1"))
	var remoteErr *RemoteError
	if !errors.As(err, &remoteErr) {
		t.Fatalf("error = %T, want *RemoteError", err)
	}
	if remoteErr.Retryable() {
		t.Fatal("workflow_concurrency_unavailable reported retryable")
	}
	if !errors.Is(err, engine.ErrConcurrencyLimit) {
		t.Fatalf("error = %v, want engine.ErrConcurrencyLimit", err)
	}
}
