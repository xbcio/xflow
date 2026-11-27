package apiserver

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/engine/graph"
	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/store"
	"github.com/xbcio/xflow/store/memstore"
	"github.com/xbcio/xflow/types"
)

// This file pins the S1.1 agent-enablement surface:
//
//   - the route resolvers put a workflow id in the workflowID slot, not the
//     executionID slot, so req.WorkflowID can actually be authorized;
//   - every granular scope is implied by its legacy parent, and the three
//     intentionally-separate grants (execution.rerun, execution.control,
//     runner.resource) are not widened;
//   - Principal.AllowedWorkflows is plumbed end to end and enforced at the
//     authorizer, the execution handlers, the list/aggregate reads, the
//     overview, and the sub-workflow resolver.

func TestResolversPlaceWorkflowIDInWorkflowSlot(t *testing.T) {
	t.Run("workflowIDResolver", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodGet, "/v1/workflows/wf-1", nil)
		r.SetPathValue("id", "wf-1")
		resource, workflowID, executionID, resNS := workflowIDResolver()(r)
		if resource != "workflow/wf-1" || workflowID != "wf-1" || executionID != "" || resNS != "" {
			t.Fatalf("slots = (%q, %q, %q, %q), want (workflow/wf-1, wf-1, '', '')", resource, workflowID, executionID, resNS)
		}
	})

	t.Run("scheduleNodeResolver", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodGet, "/v1/workflows/wf-1/schedules/nightly", nil)
		r.SetPathValue("id", "wf-1")
		r.SetPathValue("node", "nightly")
		resource, workflowID, executionID, resNS := scheduleNodeResolver()(r)
		if resource != "workflow/wf-1/schedule/nightly" || workflowID != "wf-1" || executionID != "" || resNS != "" {
			t.Fatalf("slots = (%q, %q, %q, %q), want (workflow/wf-1/schedule/nightly, wf-1, '', '')", resource, workflowID, executionID, resNS)
		}
	})

	t.Run("workflowNameResolver", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodPost, "/v1/workflows/nightly/concurrency/reset", nil)
		r.SetPathValue("name", "nightly")
		resource, workflowID, executionID, resNS := workflowNameResolver("concurrency/reset")(r)
		if resource != "workflow/nightly/concurrency/reset" || workflowID != "nightly" || executionID != "" || resNS != "" {
			t.Fatalf("slots = (%q, %q, %q, %q), want (workflow/nightly/concurrency/reset, nightly, '', '')", resource, workflowID, executionID, resNS)
		}
	})
}

// TestFineGrainedScopeImplications is the backward-compatibility matrix. Every
// case is evaluated against both shipped authorizers so they cannot drift.
func TestFineGrainedScopeImplications(t *testing.T) {
	cases := []struct {
		name   string
		scopes []string
		op     string
		want   Decision
	}{
		// Legacy workflow grants all four workflow operations.
		{"legacy workflow reads", []string{ScopeWorkflow}, OpWorkflowRead, DecisionAllow},
		{"legacy workflow invokes", []string{ScopeWorkflow}, OpWorkflowInvoke, DecisionAllow},
		{"legacy workflow registers", []string{ScopeWorkflow}, OpWorkflowRegister, DecisionAllow},
		{"legacy workflow updates", []string{ScopeWorkflow}, OpWorkflowDefinitionUpdate, DecisionAllow},
		{"legacy workflow inline-executes", []string{ScopeWorkflow}, OpWorkflowCreate, DecisionAllow},

		// workflow.write is implied by workflow and implies read, but not invoke
		// or inline execution.
		{"write implies read", []string{ScopeWorkflowWrite}, OpWorkflowRead, DecisionAllow},
		{"write registers", []string{ScopeWorkflowWrite}, OpWorkflowRegister, DecisionAllow},
		{"write cannot invoke", []string{ScopeWorkflowWrite}, OpWorkflowInvoke, DecisionDeny},
		{"write cannot inline-execute", []string{ScopeWorkflowWrite}, OpWorkflowCreate, DecisionDeny},

		// Read-only stays read-only.
		{"read-only reads", []string{ScopeWorkflowRead}, OpWorkflowRead, DecisionAllow},
		{"read-only cannot invoke", []string{ScopeWorkflowRead}, OpWorkflowInvoke, DecisionDeny},
		{"read-only cannot register", []string{ScopeWorkflowRead}, OpWorkflowRegister, DecisionDeny},
		{"read-only cannot inline-execute", []string{ScopeWorkflowRead}, OpWorkflowCreate, DecisionDeny},

		// Legacy execution grants every granular execution operation EXCEPT the
		// two deliberately separate controls and rerun.
		{"legacy execution reads", []string{ScopeExecution}, OpExecutionRead, DecisionAllow},
		{"legacy execution reads overview", []string{ScopeExecution}, OpOverviewRead, DecisionAllow},
		{"legacy execution signals", []string{ScopeExecution}, OpExecutionSignal, DecisionAllow},
		{"legacy execution revokes", []string{ScopeExecution}, OpExecutionRevoke, DecisionAllow},
		{"legacy execution cancels", []string{ScopeExecution}, OpExecutionCancel, DecisionAllow},
		{"legacy execution seeds", []string{ScopeExecution}, OpExecutionSeed, DecisionAllow},
		{"legacy execution resets concurrency", []string{ScopeExecution}, OpConcurrencyReset, DecisionAllow},
		{"legacy execution cannot rerun", []string{ScopeExecution}, OpExecutionRerun, DecisionDeny},
		{"legacy execution cannot pause", []string{ScopeExecution}, OpExecutionPause, DecisionDeny},
		{"legacy execution cannot resume", []string{ScopeExecution}, OpExecutionResume, DecisionDeny},

		// A single granular execution scope grants only itself.
		{"execution.read reads", []string{ScopeExecutionRead}, OpExecutionRead, DecisionAllow},
		{"execution.read cannot signal", []string{ScopeExecutionRead}, OpExecutionSignal, DecisionDeny},
		{"execution.signal signals", []string{ScopeExecutionSignal}, OpExecutionSignal, DecisionAllow},
		{"execution.signal cannot read", []string{ScopeExecutionSignal}, OpExecutionRead, DecisionDeny},
		{"execution.seed seeds", []string{ScopeExecutionSeed}, OpExecutionSeed, DecisionAllow},
		{"execution.seed cannot read", []string{ScopeExecutionSeed}, OpExecutionRead, DecisionDeny},
		{"concurrency reset resets", []string{ScopeExecutionConcurrencyReset}, OpConcurrencyReset, DecisionAllow},
		{"concurrency reset cannot read", []string{ScopeExecutionConcurrencyReset}, OpExecutionRead, DecisionDeny},

		// Deliberately separate grants keep working.
		{"rerun scope reruns", []string{ScopeExecutionRerun}, OpExecutionRerun, DecisionAllow},
		{"rerun scope cannot read", []string{ScopeExecutionRerun}, OpExecutionRead, DecisionDeny},
		{"control scope pauses", []string{ScopeExecutionControl}, OpExecutionPause, DecisionAllow},
		{"control scope resumes", []string{ScopeExecutionControl}, OpExecutionResume, DecisionAllow},
		{"control scope cannot read", []string{ScopeExecutionControl}, OpExecutionRead, DecisionDeny},

		// runner.resource keeps its explicit list and does not widen.
		{"runner resource seeds", []string{ScopeRunnerResource}, OpExecutionSeed, DecisionAllow},
		{"runner resource reads supplies", []string{ScopeRunnerResource}, OpSupplyRead, DecisionAllow},
		{"runner resource reads artifacts", []string{ScopeRunnerResource}, OpArtifactRead, DecisionAllow},
		{"runner resource cannot read executions", []string{ScopeRunnerResource}, OpExecutionRead, DecisionDeny},
		{"runner resource cannot signal", []string{ScopeRunnerResource}, OpExecutionSignal, DecisionDeny},
	}

	authorizers := map[string]Authorizer{
		"ScopeAuthorizer":          ScopeAuthorizer{},
		"NamespaceAwareAuthorizer": NamespaceAwareAuthorizer{},
	}
	for name, authorizer := range authorizers {
		for _, tc := range cases {
			t.Run(name+"/"+tc.name, func(t *testing.T) {
				dec, err := authorizer.Authorize(context.Background(), AuthorizationRequest{
					Principal: Principal{Subject: "agent", Namespace: "namespaceA", Scopes: tc.scopes},
					Operation: tc.op,
				})
				if err != nil {
					t.Fatalf("Authorize(%s): %v", tc.op, err)
				}
				if dec != tc.want {
					t.Fatalf("Authorize(%s, scopes=%v) = %q, want %q", tc.op, tc.scopes, dec, tc.want)
				}
			})
		}
	}
}

// TestAuthorizerEnforcesAllowedWorkflows pins the first half of the
// cross-workflow defense: a restricted principal may address only listed
// workflow ids, and may never create a new workflow (or compile an inline one)
// to escape the list.
func TestAuthorizerEnforcesAllowedWorkflows(t *testing.T) {
	restricted := Principal{
		Subject:          "agent",
		Namespace:        "namespaceA",
		Scopes:           []string{ScopeWorkflowRead, ScopeWorkflowWrite, ScopeWorkflowInvoke, ScopeWorkflowExecuteInline, ScopeExecutionRerun},
		AllowedWorkflows: []string{"wf-a"},
	}
	cases := []struct {
		name string
		req  AuthorizationRequest
		want Decision
	}{
		{"listed workflow read", AuthorizationRequest{Principal: restricted, Operation: OpWorkflowRead, WorkflowID: "wf-a"}, DecisionAllow},
		{"unlisted workflow read", AuthorizationRequest{Principal: restricted, Operation: OpWorkflowRead, WorkflowID: "wf-b"}, DecisionDeny},
		{"listed workflow invoke", AuthorizationRequest{Principal: restricted, Operation: OpWorkflowInvoke, WorkflowID: "wf-a"}, DecisionAllow},
		{"unlisted workflow invoke", AuthorizationRequest{Principal: restricted, Operation: OpWorkflowInvoke, WorkflowID: "wf-b"}, DecisionDeny},
		{"register is always refused", AuthorizationRequest{Principal: restricted, Operation: OpWorkflowRegister}, DecisionDeny},
		{"inline execute is always refused", AuthorizationRequest{Principal: restricted, Operation: OpWorkflowCreate}, DecisionDeny},
		{"execution rerun without an id is not a workflow-id bypass", AuthorizationRequest{Principal: restricted, Operation: OpExecutionRerun}, DecisionAllow},
		{"unrestricted register", AuthorizationRequest{Principal: Principal{Subject: "admin", Namespace: "namespaceA", Scopes: []string{ScopeWorkflowWrite}}, Operation: OpWorkflowRegister}, DecisionAllow},
	}
	authorizers := map[string]Authorizer{
		"ScopeAuthorizer":          ScopeAuthorizer{},
		"NamespaceAwareAuthorizer": NamespaceAwareAuthorizer{},
	}
	for name, authorizer := range authorizers {
		for _, tc := range cases {
			t.Run(name+"/"+tc.name, func(t *testing.T) {
				dec, err := authorizer.Authorize(context.Background(), tc.req)
				if err != nil {
					t.Fatalf("Authorize: %v", err)
				}
				if dec != tc.want {
					t.Fatalf("decision = %q, want %q (req=%+v)", dec, tc.want, tc.req)
				}
			})
		}
	}
}

func TestPrincipalAllowedWorkflowsAreCopied(t *testing.T) {
	a := NewBearerPrincipalAuthMulti([]TokenPrincipalMapping{{
		Token:            "tok-agent",
		Subject:          "agent",
		Namespace:        "namespaceA",
		Scopes:           []string{ScopeWorkflowRead},
		AllowedWorkflows: []string{"wf-a"},
	}})
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("Authorization", "Bearer tok-agent")
	principal, err := a.Authenticate(req)
	if err != nil {
		t.Fatalf("Authenticate: %v", err)
	}
	if !principal.AllowsWorkflow("wf-a") || principal.AllowsWorkflow("wf-b") || principal.AllowsWorkflow("") {
		t.Fatalf("AllowedWorkflows = %v, want exactly [wf-a] and empty refused", principal.AllowedWorkflows)
	}

	// Mutating the returned slice must not change the registry's copy.
	principal.AllowedWorkflows[0] = "wf-mutated"
	again, err := a.Authenticate(req)
	if err != nil {
		t.Fatalf("Authenticate again: %v", err)
	}
	if got := again.AllowedWorkflows; len(got) != 1 || got[0] != "wf-a" {
		t.Fatalf("AllowedWorkflows after caller mutation = %v, want [wf-a]", got)
	}

	// ContextWithPrincipal copies too.
	ctx := ContextWithPrincipal(context.Background(), principal)
	principal.AllowedWorkflows[0] = "wf-mutated-again"
	fromCtx, err := ContextPrincipalAuthenticator().Authenticate(httptest.NewRequest(http.MethodGet, "/", nil).WithContext(ctx))
	if err != nil {
		t.Fatalf("ContextPrincipalAuthenticator: %v", err)
	}
	if got := fromCtx.AllowedWorkflows; len(got) != 1 || got[0] != "wf-mutated" {
		t.Fatalf("context AllowedWorkflows = %v, want the value at attach time [wf-mutated]", got)
	}
}

func TestCurrentUserExposesAllowedWorkflowsWhenRestricted(t *testing.T) {
	t.Run("present", func(t *testing.T) {
		rec := getCurrentUser(t, staticPrincipalAuth{principal: Principal{
			Subject:          "agent",
			Namespace:        "namespaceA",
			Scopes:           []string{ScopeWorkflowRead},
			AllowedWorkflows: []string{"wf-a", "wf-b"},
		}})
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200; body = %s", rec.Code, rec.Body.String())
		}
		body := currentUserBody(t, rec)
		allowed, ok := body["allowed_workflows"].([]any)
		if !ok || len(allowed) != 2 || allowed[0] != "wf-a" || allowed[1] != "wf-b" {
			t.Fatalf("allowed_workflows = %#v, want [wf-a wf-b]", body["allowed_workflows"])
		}
	})

	t.Run("omitted when unrestricted", func(t *testing.T) {
		rec := getCurrentUser(t, staticPrincipalAuth{principal: Principal{
			Subject:   "admin",
			Namespace: "namespaceA",
			Scopes:    []string{ScopeWorkflow},
		}})
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200; body = %s", rec.Code, rec.Body.String())
		}
		body := currentUserBody(t, rec)
		if _, present := body["allowed_workflows"]; present {
			t.Fatalf("allowed_workflows present for an unrestricted principal: %#v", body)
		}
	})
}

func restrictedControlMux(t *testing.T, principal Principal, facade *fakeControlFacade) http.Handler {
	t.Helper()
	m := &workflowControlModule{eng: facade, executions: nil}
	m.principalAuth = staticPrincipalAuth{principal: principal}
	m.authorizer = NamespaceAwareAuthorizer{}
	m.audit = NewInMemoryAuditSink()
	mux := http.NewServeMux()
	m.registerAuthzRoutes(mux)
	return mux
}

func doRequest(t *testing.T, mux http.Handler, method, path string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var rdr *bytes.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal body: %v", err)
		}
		rdr = bytes.NewReader(data)
	} else {
		rdr = bytes.NewReader(nil)
	}
	req := httptest.NewRequest(method, path, rdr)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	return rec
}

func envelopeCodeOf(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	var env struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("decode envelope %q: %v", rec.Body.String(), err)
	}
	return env.Code
}

// TestAllowedWorkflowsCrossWorkflowIDOR drives every execution-by-id route
// against an execution of a workflow outside the allow-list. All of them must
// answer exactly as if the execution did not exist, and the mutation must not
// reach the engine.
func TestAllowedWorkflowsCrossWorkflowIDOR(t *testing.T) {
	principal := Principal{
		Subject:          "agent",
		Namespace:        "namespaceA",
		Scopes:           []string{ScopeExecutionRead, ScopeExecutionSignal, ScopeExecutionCancel, ScopeExecutionControl, ScopeExecutionRerun},
		AllowedWorkflows: []string{"wf-allowed"},
	}
	now := time.Now().UTC()
	facade := &fakeControlFacade{inspectByID: map[types.ExecutionID]engine.ExecutionDetail{
		"exec-allowed":    {ExecutionID: "exec-allowed", WorkflowID: "wf-allowed", Status: types.ExecutionStatusRunning, CreatedAt: &now, UpdatedAt: &now},
		"exec-other":      {ExecutionID: "exec-other", WorkflowID: "wf-other", Status: types.ExecutionStatusRunning, CreatedAt: &now, UpdatedAt: &now},
		"exec-unattached": {ExecutionID: "exec-unattached", WorkflowID: "", Status: types.ExecutionStatusRunning, CreatedAt: &now, UpdatedAt: &now},
	}}
	mux := restrictedControlMux(t, principal, facade)

	t.Run("inspect allowed", func(t *testing.T) {
		rec := doRequest(t, mux, http.MethodGet, "/v1/executions/exec-allowed", nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200; body = %s", rec.Code, rec.Body.String())
		}
	})

	for _, id := range []string{"exec-other", "exec-unattached"} {
		t.Run("inspect disallowed "+id, func(t *testing.T) {
			rec := doRequest(t, mux, http.MethodGet, "/v1/executions/"+id, nil)
			if rec.Code != http.StatusNotFound || envelopeCodeOf(t, rec) != "execution_not_found" {
				t.Fatalf("status/code = %d/%s, want 404/execution_not_found", rec.Code, envelopeCodeOf(t, rec))
			}
		})
	}

	t.Run("wait disallowed", func(t *testing.T) {
		rec := doRequest(t, mux, http.MethodGet, "/v1/executions/exec-other/wait", nil)
		if rec.Code != http.StatusNotFound || envelopeCodeOf(t, rec) != "execution_not_found" {
			t.Fatalf("status/code = %d/%s, want 404/execution_not_found", rec.Code, envelopeCodeOf(t, rec))
		}
	})

	mutations := []struct {
		name, method, path string
		body               any
		notReached         func() bool
	}{
		{"signal", http.MethodPost, "/v1/executions/exec-other/signals", map[string]any{"name": "approve"}, func() bool { return facade.signalName == "" }},
		{"cancel", http.MethodPost, "/v1/executions/exec-other/cancel", nil, func() bool { return facade.canceledID == "" }},
		{"pause", http.MethodPost, "/v1/executions/exec-other/pause", nil, func() bool { return true }},
		{"resume", http.MethodPost, "/v1/executions/exec-other/resume", nil, func() bool { return true }},
		{"revoke", http.MethodDelete, "/v1/executions/exec-other/signals/approve", nil, func() bool { return facade.revokedSig == "" }},
		{"rerun", http.MethodPost, "/v1/executions/exec-other/rerun", map[string]any{"from_node": "start"}, func() bool { return facade.rerunReq.ExecutionID == "" }},
	}
	for _, mt := range mutations {
		t.Run(mt.name, func(t *testing.T) {
			rec := doRequest(t, mux, mt.method, mt.path, mt.body)
			if rec.Code != http.StatusNotFound || envelopeCodeOf(t, rec) != "execution_not_found" {
				t.Fatalf("status/code = %d/%s, want 404/execution_not_found", rec.Code, envelopeCodeOf(t, rec))
			}
			if !mt.notReached() {
				t.Fatalf("%s reached the engine for a disallowed execution", mt.name)
			}
		})
	}

	t.Run("signal allowed reaches engine", func(t *testing.T) {
		rec := doRequest(t, mux, http.MethodPost, "/v1/executions/exec-allowed/signals", map[string]any{"name": "approve"})
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200; body = %s", rec.Code, rec.Body.String())
		}
		if facade.signalName != "approve" {
			t.Fatalf("signal name = %q, want approve", facade.signalName)
		}
	})
}

func TestExecutionCollectionAndStatsFilteredByAllowedWorkflows(t *testing.T) {
	ctx := context.Background()
	st := memstore.New()
	now := time.Now().UTC()
	for _, rec := range []*store.ExecutionRecord{
		{ExecutionID: "exec-a", Namespace: "namespaceA", WorkflowID: "wf-a", WorkflowName: "a", Status: types.ExecutionStatusSuccess, CreatedAt: now.Add(-2 * time.Minute), UpdatedAt: now.Add(-time.Minute)},
		{ExecutionID: "exec-b", Namespace: "namespaceA", WorkflowID: "wf-b", WorkflowName: "b", Status: types.ExecutionStatusFailed, CreatedAt: now.Add(-2 * time.Minute), UpdatedAt: now.Add(-time.Minute)},
		{ExecutionID: "exec-c", Namespace: "namespaceA", WorkflowID: "wf-b", WorkflowName: "b", Status: types.ExecutionStatusSuccess, CreatedAt: now.Add(-2 * time.Minute), UpdatedAt: now.Add(-time.Minute)},
	} {
		if err := st.CreateExecution(ctx, rec); err != nil {
			t.Fatalf("CreateExecution %s: %v", rec.ExecutionID, err)
		}
	}

	principal := Principal{
		Subject:          "agent",
		Namespace:        "namespaceA",
		Scopes:           []string{ScopeExecutionRead},
		AllowedWorkflows: []string{"wf-a"},
	}
	m := &workflowControlModule{eng: &fakeControlFacade{}, executions: st}
	m.principalAuth = staticPrincipalAuth{principal: principal}
	m.authorizer = NamespaceAwareAuthorizer{}
	m.audit = NewInMemoryAuditSink()
	mux := http.NewServeMux()
	m.registerAuthzRoutes(mux)

	t.Run("list", func(t *testing.T) {
		rec := doRequest(t, mux, http.MethodGet, "/v1/executions", nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200; body = %s", rec.Code, rec.Body.String())
		}
		var env struct {
			Data struct {
				List  []executionListItem `json:"list"`
				Total int                 `json:"total"`
			} `json:"data"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
			t.Fatalf("decode: %v", err)
		}
		if env.Data.Total != 1 || len(env.Data.List) != 1 || env.Data.List[0].ExecutionID != "exec-a" {
			t.Fatalf("list/total = %+v/%d, want only exec-a and total 1", env.Data.List, env.Data.Total)
		}
	})

	t.Run("list query naming a disallowed workflow", func(t *testing.T) {
		rec := doRequest(t, mux, http.MethodGet, "/v1/executions?workflow_id=wf-b", nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200; body = %s", rec.Code, rec.Body.String())
		}
		var env struct {
			Data struct {
				List  []executionListItem `json:"list"`
				Total int                 `json:"total"`
			} `json:"data"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
			t.Fatalf("decode: %v", err)
		}
		if env.Data.Total != 0 || len(env.Data.List) != 0 {
			t.Fatalf("list/total = %+v/%d, want an empty page for an out-of-list workflow", env.Data.List, env.Data.Total)
		}
	})

	t.Run("stats", func(t *testing.T) {
		after := now.Add(-time.Hour).Format(time.RFC3339Nano)
		before := now.Add(time.Hour).Format(time.RFC3339Nano)
		rec := doRequest(t, mux, http.MethodGet, "/v1/executions/stats?created_after="+after+"&created_before="+before, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200; body = %s", rec.Code, rec.Body.String())
		}
		var env struct {
			Data executionStatsResponse `json:"data"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
			t.Fatalf("decode: %v", err)
		}
		if env.Data.Total != 1 {
			t.Fatalf("stats total = %d, want 1 (only wf-a)", env.Data.Total)
		}
		if env.Data.CountsByStatus[types.ExecutionStatusSuccess] != 1 || env.Data.CountsByStatus[types.ExecutionStatusFailed] != 0 {
			t.Fatalf("stats counts = %v, want one success and zero failures", env.Data.CountsByStatus)
		}
	})

	t.Run("overview denied", func(t *testing.T) {
		rec := doRequest(t, mux, http.MethodGet, "/v1/overview", nil)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("overview status = %d, want 403 for a restricted principal", rec.Code)
		}
	})
}

func TestWorkflowListAndReadFilteredByAllowedWorkflows(t *testing.T) {
	// Register two workflows with an unrestricted token.
	srv, cp := newWorkflowReplaceDependencyTestServer(t, nil, nil, []TokenPrincipalMapping{
		{Token: "tok-rw", Subject: "operator", Namespace: "namespaceA", Scopes: []string{ScopeWorkflow, ScopeExecution}},
	})
	keepID := registerListWorkflow(t, srv.URL, "tok-rw", "allowed-one", "v1")
	dropID := registerListWorkflow(t, srv.URL, "tok-rw", "denied-one", "v1")

	// A second server over the SAME registry with a restricted read token.
	restricted, _ := newWorkflowReplaceDependencyTestServer(t, cp.WorkflowRegistry(), nil, []TokenPrincipalMapping{
		{Token: "tok-agent", Subject: "agent", Namespace: "namespaceA", Scopes: []string{ScopeWorkflowRead}, AllowedWorkflows: []string{keepID}},
	})

	t.Run("list is filtered and total is exact", func(t *testing.T) {
		resp := doSplitRequest(t, restricted.URL, "tok-agent", http.MethodGet, PathWorkflows, nil)
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d, want 200", resp.StatusCode)
		}
		var body struct {
			Data listPageBody `json:"data"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
			t.Fatalf("decode: %v", err)
		}
		if body.Data.Total != 1 || len(body.Data.List) != 1 || body.Data.List[0].ID != keepID {
			t.Fatalf("list = %+v total=%d, want only %s", body.Data.List, body.Data.Total, keepID)
		}
	})

	t.Run("q filter cannot probe disallowed names", func(t *testing.T) {
		resp := doSplitRequest(t, restricted.URL, "tok-agent", http.MethodGet, PathWorkflows+"?q=denied", nil)
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d, want 200", resp.StatusCode)
		}
		var body struct {
			Data listPageBody `json:"data"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
			t.Fatalf("decode: %v", err)
		}
		if body.Data.Total != 0 || len(body.Data.List) != 0 {
			t.Fatalf("list = %+v total=%d, want empty for a disallowed name", body.Data.List, body.Data.Total)
		}
	})

	t.Run("allow-listed read succeeds", func(t *testing.T) {
		resp := doSplitRequest(t, restricted.URL, "tok-agent", http.MethodGet, PathWorkflows+"/"+keepID, nil)
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d, want 200", resp.StatusCode)
		}
	})

	t.Run("unlisted read is refused by the authorizer", func(t *testing.T) {
		resp := doSplitRequest(t, restricted.URL, "tok-agent", http.MethodGet, PathWorkflows+"/"+dropID, nil)
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("status = %d, want 403", resp.StatusCode)
		}
	})
}

func TestRestrictedExecuteSafeDefaults(t *testing.T) {
	srv, cp := newWorkflowReplaceDependencyTestServer(t, nil, nil, []TokenPrincipalMapping{
		{Token: "tok-rw", Subject: "operator", Namespace: "namespaceA", Scopes: []string{ScopeWorkflow, ScopeExecution}},
	})
	id := registerListWorkflow(t, srv.URL, "tok-rw", "restricted-exec", "v1")

	restricted, _ := newWorkflowReplaceDependencyTestServer(t, cp.WorkflowRegistry(), nil, []TokenPrincipalMapping{
		{Token: "tok-agent", Subject: "agent", Namespace: "namespaceA", Scopes: []string{ScopeWorkflowInvoke}, AllowedWorkflows: []string{id}},
		{Token: "tok-writer", Subject: "writer", Namespace: "namespaceA", Scopes: []string{ScopeWorkflowWrite, ScopeWorkflowExecuteInline}, AllowedWorkflows: []string{id}},
	})

	cases := []struct {
		name string
		body any
		want int
		code string
	}{
		{"retired version is refused", map[string]any{"version": "v0"}, http.StatusForbidden, "workflow_version_not_allowed"},
		{"test execution is refused", map[string]any{"test": true}, http.StatusForbidden, "test_run_not_allowed"},
		{"non-entry node is refused", map[string]any{"entry": "work"}, http.StatusForbidden, "entry_not_allowed"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp := doSplitRequest(t, restricted.URL, "tok-agent", http.MethodPost, PathWorkflows+"/"+id+"/execute", tc.body)
			defer func() { _ = resp.Body.Close() }()
			if resp.StatusCode != tc.want {
				t.Fatalf("status = %d, want %d", resp.StatusCode, tc.want)
			}
			var env struct {
				Code string `json:"code"`
			}
			_ = json.NewDecoder(resp.Body).Decode(&env)
			if env.Code != tc.code {
				t.Fatalf("code = %q, want %q", env.Code, tc.code)
			}
		})
	}

	t.Run("register refused for restricted writer", func(t *testing.T) {
		resp := doSplitRequest(t, restricted.URL, "tok-writer", http.MethodPost, PathWorkflows, listTestWorkflow("new-workflow", "v1"))
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("register status = %d, want 403", resp.StatusCode)
		}
	})

	t.Run("inline execute refused for restricted writer", func(t *testing.T) {
		resp := doSplitRequest(t, restricted.URL, "tok-writer", http.MethodPost, PathWorkflowExecute, map[string]any{})
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("inline execute status = %d, want 403", resp.StatusCode)
		}
	})
}

func TestSubWorkflowResolverFiltersAllowedWorkflows(t *testing.T) {
	srv, cp := newWorkflowReplaceDependencyTestServer(t, nil, nil, []TokenPrincipalMapping{
		{Token: "tok-rw", Subject: "operator", Namespace: "namespaceA", Scopes: []string{ScopeWorkflow, ScopeExecution}},
	})
	id := registerListWorkflow(t, srv.URL, "tok-rw", "sub-target", "v1")

	mod := newWorkflowControlModule(cp, nil, nil, nil)
	ns := namespace.Namespace("namespaceA")
	ref := graph.SubWorkflowRef{Name: "sub-target"}

	restrictedCtx := context.WithValue(context.Background(), authzContextKey{}, Principal{
		Subject: "agent", Namespace: "namespaceA", AllowedWorkflows: []string{"wf-other"},
	})
	if _, err := mod.subWorkflowResolver(restrictedCtx, ns).ResolveSubWorkflow(restrictedCtx, ref); err == nil {
		t.Fatal("resolver returned a disallowed workflow, want a not-found refusal")
	}

	allowedCtx := context.WithValue(context.Background(), authzContextKey{}, Principal{
		Subject: "agent", Namespace: "namespaceA", AllowedWorkflows: []string{id},
	})
	target, err := mod.subWorkflowResolver(allowedCtx, ns).ResolveSubWorkflow(allowedCtx, ref)
	if err != nil {
		t.Fatalf("allowed resolver: %v", err)
	}
	if string(target.WorkflowID) != id {
		t.Fatalf("target workflow id = %q, want %q", target.WorkflowID, id)
	}

	// An unrestricted resolver keeps resolving anything in the namespace.
	openCtx := context.WithValue(context.Background(), authzContextKey{}, Principal{Subject: "admin", Namespace: "namespaceA"})
	if _, err := mod.subWorkflowResolver(openCtx, ns).ResolveSubWorkflow(openCtx, ref); err != nil {
		t.Fatalf("unrestricted resolver: %v", err)
	}
}
