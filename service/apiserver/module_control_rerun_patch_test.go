package apiserver

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/xbcio/xflow/backend/providers/local"
	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/engine/graph"
	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/service/control"
	"github.com/xbcio/xflow/types"
)

// The controlled Patch-and-Resume half of rerun (Task 14 / S3.3b) has two
// independent fences, and this file pins both:
//
//   - the OPERATION: patch_node_outputs, override_params and workflow_version
//     need execution.rerun.patch, which no other scope — including
//     execution.rerun — implies;
//   - the NODES: the engine refuses approval / wait / trigger / private-output /
//     non-ancestor patches even when the caller holds the grant.

// TestRerunPatchRequiresItsOwnScope drives the real route: a token with
// execution.rerun is refused a patched rerun (403) and can still perform an
// ordinary one, while a token that additionally holds execution.rerun.patch
// succeeds and gets the immutable patched-node list back.
func TestRerunPatchRequiresItsOwnScope(t *testing.T) {
	f := newExecRouteFixture(t)
	path := "/v1/executions/" + string(f.execID)

	// Make the source terminal. tok-full holds execution + execution.rerun but
	// deliberately NOT execution.rerun.patch.
	resp := f.do("tok-full", http.MethodPost, path+"/cancel", nil)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("cancel status = %d, want 200", resp.StatusCode)
	}

	patched := rerunRequest{
		FromNode: "work",
		PatchNodeOutputs: map[string]engine.PatchedNodeOutput{
			"start": {Port: "main", Output: map[string]any{"order_id": "o-1"}},
		},
	}
	for _, token := range []string{"tok-full", "tok-rerun"} {
		resp := f.do(token, http.MethodPost, path+"/rerun", patched)
		code := decodeEnvelope(t, resp, nil).Code
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden || code != "forbidden" {
			t.Fatalf("patched rerun with %s = %d/%s, want 403/forbidden: execution.rerun must not imply execution.rerun.patch",
				token, resp.StatusCode, code)
		}
	}

	// An override alone is the same grant: the flag is not a patch-only gate.
	resp = f.do("tok-full", http.MethodPost, path+"/rerun", rerunRequest{
		FromNode:       "work",
		OverrideParams: map[string]any{"retry": true},
	})
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("override-only rerun with execution.rerun = %d, want 403", resp.StatusCode)
	}

	// The explicit grant succeeds and reports exactly which ancestors were
	// fabricated.
	resp = f.do("tok-patch", http.MethodPost, path+"/rerun", patched)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("patched rerun with execution.rerun.patch = %d (body=%s)", resp.StatusCode, readBody(t, resp.Body))
	}
	var out rerunExecutionResponse
	decodeEnvelope(t, resp, &out)
	if len(out.PatchedNodes) != 1 || out.PatchedNodes[0] != "start" {
		t.Fatalf("response patched_nodes = %v, want [start]", out.PatchedNodes)
	}

	// The list is immutable evidence on the new execution, not just a response
	// field: rebuilding Inspect from the stored snapshot returns it too.
	inspectResp := f.do("tok-full", http.MethodGet, "/v1/executions/"+string(out.ExecutionID), nil)
	defer func() { _ = inspectResp.Body.Close() }()
	var detail engine.ExecutionDetail
	decodeEnvelope(t, inspectResp, &detail)
	if len(detail.PatchedNodes) != 1 || detail.PatchedNodes[0] != "start" {
		t.Fatalf("inspect patched_nodes = %v, want [start]", detail.PatchedNodes)
	}
}

// TestRerunPatchForbiddenDoesNotReachTheEngine pins that the scope decision is
// made BEFORE any engine call: a 403 cannot leave a claim, a concurrency slot or
// a read behind.
func TestRerunPatchForbiddenDoesNotReachTheEngine(t *testing.T) {
	fake := &fakeControlFacade{}
	m := &workflowControlModule{
		eng: fake,
		authzHolder: authzHolder{
			principalAuth: NewBearerPrincipalAuthMulti([]TokenPrincipalMapping{{
				Token: "tok-rerun", Subject: "op-rerun", Namespace: "namespaceA",
				Scopes: []string{"execution", "execution.rerun"},
			}}),
			authorizer: NamespaceAwareAuthorizer{},
			audit:      NewInMemoryAuditSink(),
		},
	}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/executions/exec-1/rerun",
		jsonBody(t, rerunRequest{
			FromNode: "work",
			PatchNodeOutputs: map[string]engine.PatchedNodeOutput{
				"start": {Output: map[string]any{"n": 1}},
			},
		}))
	req = req.WithContext(context.WithValue(req.Context(), authzContextKey{}, Principal{
		Subject: "op-rerun", Namespace: "namespaceA",
		Scopes: []string{"execution", "execution.rerun"},
	}))
	m.handleRerun(rec, req, types.ExecutionID("exec-1"))

	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want 403 (body=%s)", rec.Code, rec.Body.String())
	}
	if fake.rerunReq.ExecutionID != "" || fake.rerunReq.FromNode != "" {
		t.Fatalf("engine saw %+v after a refused patch: the scope check must run first", fake.rerunReq)
	}
	events := m.audit.(*InMemoryAuditSink).Events()
	var deny *AuditEvent
	for i := range events {
		if events[i].Operation == OpExecutionRerunPatch && events[i].Decision == DecisionDeny {
			deny = &events[i]
		}
	}
	if deny == nil {
		t.Fatalf("audit events = %+v, want a denied %s row", events, OpExecutionRerunPatch)
	}
}

// TestRerunPatchFailureMapping pins the stable HTTP codes for the three engine
// refusals the new path introduces.
func TestRerunPatchFailureMapping(t *testing.T) {
	cases := []struct {
		err      error
		want     int
		wantCode string
	}{
		{engine.ErrRerunPatchForbidden, http.StatusForbidden, "rerun_patch_forbidden"},
		{engine.ErrRerunPatchInvalid, http.StatusBadRequest, "rerun_patch_invalid"},
		{engine.ErrRerunPortIncompatible, http.StatusConflict, "rerun_port_incompatible"},
	}
	for _, c := range cases {
		t.Run(c.wantCode, func(t *testing.T) {
			fake := &fakeControlFacade{rerunErr: c.err}
			// principalAuth/authzHolder nil means bare mode: the patch scope is
			// not exercised here, only the engine verdict mapping.
			m := &workflowControlModule{eng: fake}
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/v1/executions/exec-1/rerun",
				jsonBody(t, rerunRequest{
					FromNode: "work",
					PatchNodeOutputs: map[string]engine.PatchedNodeOutput{
						"start": {Output: map[string]any{"n": 1}},
					},
				}))
			m.handleRerun(rec, req, types.ExecutionID("exec-1"))
			if rec.Code != c.want {
				t.Fatalf("status = %d, want %d (body=%s)", rec.Code, c.want, rec.Body.String())
			}
			if got := envelopeCode(t, rec); got != c.wantCode {
				t.Fatalf("code = %q, want %q", got, c.wantCode)
			}
		})
	}
}

// TestRerunCrossVersionResolvesAndStampsTheTargetVersion drives cross-version
// patch-and-resume over HTTP with a real registry: the handler resolves the
// parent's workflow id and the requested version, compiles it, and the new
// execution records that version's identity.
func TestRerunCrossVersionResolvesAndStampsTheTargetVersion(t *testing.T) {
	srv, provider, parentID := newRerunVersionFixture(t)

	resp := postRerun(t, srv.URL, "tok-patch", parentID, rerunRequest{
		FromNode:        "work",
		WorkflowVersion: "v2",
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("cross-version rerun = %d (body=%s)", resp.StatusCode, readBody(t, resp.Body))
	}
	var out rerunExecutionResponse
	decodeEnvelope(t, resp, &out)
	snap, err := provider.State().GetExecution(namespace.WithNamespace(context.Background(), "namespaceA"), out.ExecutionID)
	if err != nil {
		t.Fatalf("GetExecution(%q): %v", out.ExecutionID, err)
	}
	if snap == nil || snap.Graph == nil {
		t.Fatalf("execution %q has no graph snapshot", out.ExecutionID)
	}
	if got := snap.Graph.WorkflowVersion(); got != "v2" {
		t.Fatalf("executed graph version = %q, want v2 (the requested target)", got)
	}
	if snap.WorkflowVersion != "v2" {
		t.Fatalf("snapshot WorkflowVersion = %q, want v2", snap.WorkflowVersion)
	}
	if snap.ParentID != parentID || snap.RerunFrom != "work" {
		t.Fatalf("parent/from = %q/%q, want %q/work", snap.ParentID, snap.RerunFrom, parentID)
	}

	// The same call without the patch scope is refused before resolution.
	resp = postRerun(t, srv.URL, "tok-rerun-only", parentID, rerunRequest{
		FromNode:        "work",
		WorkflowVersion: "v2",
	})
	code := decodeEnvelope(t, resp, nil).Code
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden || code != "forbidden" {
		t.Fatalf("cross-version rerun without execution.rerun.patch = %d/%s, want 403/forbidden",
			resp.StatusCode, code)
	}
}

// TestRerunCrossVersionRejectsAnIncompatibleRecordedPort pins the cross-version
// port fence through the HTTP layer: v3 renames the ancestor's output port, so
// the parent's recorded main cannot route into the new graph.
func TestRerunCrossVersionRejectsAnIncompatibleRecordedPort(t *testing.T) {
	srv, _, parentID := newRerunVersionFixture(t)

	resp := postRerun(t, srv.URL, "tok-patch", parentID, rerunRequest{
		FromNode:        "work",
		WorkflowVersion: "v3",
	})
	code := decodeEnvelope(t, resp, nil).Code
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusConflict || code != "rerun_port_incompatible" {
		t.Fatalf("port-incompatible cross-version rerun = %d/%s, want 409/rerun_port_incompatible",
			resp.StatusCode, code)
	}

	// The same rerun is recoverable by patching the renamed port.
	resp = postRerun(t, srv.URL, "tok-patch", parentID, rerunRequest{
		FromNode:        "work",
		WorkflowVersion: "v3",
		PatchNodeOutputs: map[string]engine.PatchedNodeOutput{
			"start": {Port: "alt", Output: map[string]any{"n": 1}},
		},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("patched cross-version rerun = %d (body=%s)", resp.StatusCode, readBody(t, resp.Body))
	}
	_ = resp.Body.Close()
}

// TestRerunCrossVersionUnknownVersionIsNotFound pins that the version select
// cannot silently fall back to the parent's graph: an unknown label is 404
// workflow_version_not_found.
func TestRerunCrossVersionUnknownVersionIsNotFound(t *testing.T) {
	srv, _, parentID := newRerunVersionFixture(t)
	resp := postRerun(t, srv.URL, "tok-patch", parentID, rerunRequest{
		FromNode:        "work",
		WorkflowVersion: "v99",
	})
	code := decodeEnvelope(t, resp, nil).Code
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound || code != "workflow_version_not_found" {
		t.Fatalf("unknown cross-version target = %d/%s, want 404/workflow_version_not_found",
			resp.StatusCode, code)
	}
}

// rerunVersionDef builds the three-node chain used by the cross-version tests.
// port selects the output port start leaves through, which is how v3 exercises
// the recorded-port fence.
func rerunVersionDef(name, version, startPort string) *types.WorkflowDef {
	if startPort == "" {
		startPort = "main"
	}
	return &types.WorkflowDef{
		Name:    name,
		Version: version,
		Nodes: []types.NodeDef{
			{Name: "start", Type: "test.work"},
			{Name: "work", Type: "test.work"},
			{Name: "tail", Type: "test.work"},
		},
		Connections: types.Connections{
			"start": {startPort: types.PortConnections{Targets: []types.Connection{{Node: "work", Input: "main"}}}},
			"work":  {"main": types.PortConnections{Targets: []types.Connection{{Node: "tail", Input: "main"}}}},
		},
	}
}

// newRerunVersionFixture registers v1/v2/v3 of one workflow and seeds a failed
// v1 execution whose start succeeded on port main. v2 keeps the topology; v3
// renames start's port to alt.
func newRerunVersionFixture(t *testing.T) (*httptest.Server, *local.Backend, types.ExecutionID) {
	t.Helper()
	provider := local.New()
	cp, err := control.NewControlPlane(control.Config{Backend: provider})
	if err != nil {
		t.Fatalf("NewControlPlane: %v", err)
	}
	srv, err := New(Config{
		Concurrency: 4,
		PrincipalAuth: NewBearerPrincipalAuthMulti([]TokenPrincipalMapping{
			{Token: "tok-patch", Subject: "op-patch", Namespace: "namespaceA",
				Scopes: []string{"workflow", "execution", "execution.rerun", "execution.rerun.patch"}},
			{Token: "tok-rerun-only", Subject: "op-rerun", Namespace: "namespaceA",
				Scopes: []string{"workflow", "execution", "execution.rerun"}},
		}),
		Authorizer: NamespaceAwareAuthorizer{},
		AuditSink:  NewInMemoryAuditSink(),
	}, WithControlPlane(cp))
	if err != nil {
		t.Fatalf("apiserver.New: %v", err)
	}
	httpSrv := httptest.NewServer(srv.Handler())
	t.Cleanup(httpSrv.Close)

	id := registerListDef(t, httpSrv.URL, "tok-patch", rerunVersionDef("rerun-patch-version", "v1", "main"))
	for _, def := range []*types.WorkflowDef{
		rerunVersionDef("rerun-patch-version", "v2", "main"),
		rerunVersionDef("rerun-patch-version", "v3", "alt"),
	} {
		resp := putWorkflow(t, httpSrv.URL, "tok-patch", id, def)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("publish %s status = %d, want 200", def.Version, resp.StatusCode)
		}
	}

	// The parent ran v1 and failed at work; start succeeded on main.
	v1 := rerunVersionDef("rerun-patch-version", "v1", "main")
	g, err := graph.Compile(v1)
	if err != nil {
		t.Fatalf("Compile(v1): %v", err)
	}
	ctx := namespace.WithNamespace(context.Background(), "namespaceA")
	parentID := engine.NewExecutionID()
	state := provider.State()
	if err := state.CreateExecution(ctx, &engine.ExecutionSnapshot{
		ID:              parentID,
		Graph:           g,
		Status:          types.ExecutionStatusRunning,
		WorkflowID:      types.WorkflowID(id),
		WorkflowVersion: "v1",
		DefinitionHash:  "runtime-sha256:v1",
	}); err != nil {
		t.Fatalf("CreateExecution: %v", err)
	}
	if err := state.UpsertNode(ctx, &engine.NodeSnapshot{
		ExecutionID: parentID, Name: "start", Status: types.NodeStatusSuccess, Port: "main",
	}); err != nil {
		t.Fatalf("UpsertNode(start): %v", err)
	}
	if err := state.PutOutput(ctx, parentID, "start", map[string]any{"n": 1}); err != nil {
		t.Fatalf("PutOutput(start): %v", err)
	}
	if err := state.UpsertNode(ctx, &engine.NodeSnapshot{
		ExecutionID: parentID, Name: "work", Status: types.NodeStatusFailed, Port: "error",
	}); err != nil {
		t.Fatalf("UpsertNode(work): %v", err)
	}
	if err := state.UpdateExecutionStatus(ctx, parentID, types.ExecutionStatusFailed, "boom"); err != nil {
		t.Fatalf("UpdateExecutionStatus: %v", err)
	}
	return httpSrv, provider, parentID
}

func postRerun(t *testing.T, base, token string, id types.ExecutionID, body rerunRequest) *http.Response {
	t.Helper()
	data, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("encode rerun body: %v", err)
	}
	req, err := http.NewRequest(http.MethodPost, base+"/v1/executions/"+string(id)+"/rerun", bytes.NewReader(data))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST rerun: %v", err)
	}
	return resp
}
