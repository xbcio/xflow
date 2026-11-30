package apiserver

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/xbcio/xflow/backend/providers/local"
	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/service/control"
	"github.com/xbcio/xflow/store"
	"github.com/xbcio/xflow/store/memstore"
	"github.com/xbcio/xflow/store/objectstore"
	"github.com/xbcio/xflow/types"
)

// nativeTestDescriptor stands in for ext/native.Descriptors()[0]: the server
// only needs the declaration, never the handler.
func nativeTestDescriptor() types.Descriptor {
	return types.Descriptor{
		Type: "xflow.native",
		Kind: types.NodeKindAction,
		Params: []types.ParamSpec{
			{Name: "artifact_digest", Type: types.ParamString, Required: true},
			{Name: "mode", Type: types.ParamString, Required: true},
		},
		Inputs:  []types.PortSpec{{Name: "main"}},
		Outputs: []types.PortSpec{{Name: "main"}, {Name: "error"}},
	}
}

// elfWithMachine is a 64-byte little-endian 64-bit ELF header carrying machine
// in e_machine, padded with salt so each call yields a distinct digest.
func elfWithMachine(machine uint16, salt string) []byte {
	b := make([]byte, 64, 64+len(salt))
	copy(b, "\x7fELF")
	b[4], b[5], b[6] = 2, 1, 1
	binary.LittleEndian.PutUint16(b[16:], 2) // ET_EXEC
	binary.LittleEndian.PutUint16(b[18:], machine)
	return append(b, salt...)
}

type nativeEnv struct {
	url string
	cp  *control.ControlPlane
}

// newNativeServer is a full apiserver with an artifact store whose index
// records kind/arch, the ELF-magic validator, and the xflow.native descriptor
// declared. No handler is registered anywhere.
func newNativeServer(t *testing.T) nativeEnv {
	t.Helper()
	cp, err := control.NewControlPlane(control.Config{Backend: local.New()})
	if err != nil {
		t.Fatal(err)
	}
	as := store.NewArtifactStore(objectstore.NewFSStore(t.TempDir()), memstore.NewArtifactIndex())
	srv, err := New(Config{
		Concurrency: 1,
		PrincipalAuth: NewBearerPrincipalAuthMulti([]TokenPrincipalMapping{
			{Token: "tok-a", Subject: "op-a", Namespace: "nsA", Scopes: []string{"workflow", "execution", "artifact.write", "artifact.native.write"}},
			{Token: "tok-b", Subject: "op-b", Namespace: "nsB", Scopes: []string{"workflow", "execution", "artifact.write", "artifact.native.write"}},
		}),
		Authorizer:         NamespaceAwareAuthorizer{},
		AuditSink:          NewInMemoryAuditSink(),
		Artifacts:          as,
		ArtifactValidators: map[string]ArtifactValidator{ArtifactKindNative: fakeELFValidator},
		NodeDescriptors:    []types.Descriptor{nativeTestDescriptor()},
	}, WithControlPlane(cp))
	if err != nil {
		t.Fatal(err)
	}
	h := httptest.NewServer(srv.Handler())
	t.Cleanup(h.Close)
	return nativeEnv{url: h.URL, cp: cp}
}

func (e nativeEnv) do(t *testing.T, method, path, token string, body []byte, contentType string) (int, []byte) {
	t.Helper()
	req, _ := http.NewRequest(method, e.url+path, bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+token)
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, raw
}

func (e nativeEnv) upload(t *testing.T, token, kind, filename string, content []byte) (digest, arch string) {
	t.Helper()
	code, raw := e.do(t, http.MethodPost, "/v1/artifacts?kind="+kind+"&filename="+filename, token, content, "application/octet-stream")
	if code != http.StatusCreated {
		t.Fatalf("upload %s: %d %s", filename, code, raw)
	}
	var env struct {
		Data artifactUploadResponse `json:"data"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		t.Fatal(err)
	}
	return env.Data.Digest, env.Data.Arch
}

func nativeWorkflow(name string, params map[string]any) *types.WorkflowDef {
	return &types.WorkflowDef{
		Name: name,
		Nodes: []types.NodeDef{
			{Name: "start", Type: "xflow.start"},
			{Name: "run", Type: "xflow.native", Parameters: params},
		},
		Connections: types.Connections{
			"start": {"main": types.PortConnections{Targets: []types.Connection{{Node: "run", Input: "main"}}}},
		},
	}
}

func (e nativeEnv) register(t *testing.T, token string, def *types.WorkflowDef) (int, []byte) {
	t.Helper()
	body, _ := json.Marshal(def)
	return e.do(t, http.MethodPost, "/v1/workflows", token, body, "application/json")
}

func TestNativeNodeTypeIsListedWithoutAHandler(t *testing.T) {
	e := newNativeServer(t)
	code, raw := e.do(t, http.MethodGet, "/v1/node-types/xflow.native", "tok-a", nil, "")
	if code != http.StatusOK || !strings.Contains(string(raw), `"xflow.native"`) {
		t.Fatalf("GET /v1/node-types/xflow.native = %d %s", code, raw)
	}
	code, raw = e.do(t, http.MethodGet, "/v1/node-types", "tok-a", nil, "")
	if code != http.StatusOK || !strings.Contains(string(raw), `"xflow.native"`) {
		t.Fatalf("GET /v1/node-types does not list xflow.native: %d", code)
	}
}

func TestNativeUploadRecordsArchFromTheHeader(t *testing.T) {
	e := newNativeServer(t)
	if _, arch := e.upload(t, "tok-a", "native", "a.bin", elfWithMachine(62, "x")); arch != "amd64" {
		t.Fatalf("EM_X86_64 recorded as %q, want amd64", arch)
	}
	if _, arch := e.upload(t, "tok-a", "native", "b.bin", elfWithMachine(183, "x")); arch != "arm64" {
		t.Fatalf("EM_AARCH64 recorded as %q, want arm64", arch)
	}
	code, raw := e.do(t, http.MethodPost, "/v1/artifacts?kind=native&filename=c.bin", "tok-a", elfWithMachine(40, "x"), "application/octet-stream")
	if code != http.StatusUnprocessableEntity || !strings.Contains(string(raw), "artifact_invalid") {
		t.Fatalf("unsupported machine: %d %s, want 422 artifact_invalid", code, raw)
	}
}

// TestRegisterNativeWorkflowAttachesArchRequirement: the requirement comes from
// the architecture recorded at upload, so each workflow's task asks for its own
// binary's arch, and only for the sandbox feature plus that arch.
func TestRegisterNativeWorkflowAttachesArchRequirement(t *testing.T) {
	e := newNativeServer(t)
	amd, _ := e.upload(t, "tok-a", "native", "a.bin", elfWithMachine(62, "amd"))
	arm, _ := e.upload(t, "tok-a", "native", "b.bin", elfWithMachine(183, "arm"))

	for _, c := range []struct{ name, digest, wantArch string }{
		{"wf-amd", amd, "arch.amd64"},
		{"wf-arm", arm, "arch.arm64"},
	} {
		code, raw := e.register(t, "tok-a", nativeWorkflow(c.name, map[string]any{"artifact_digest": c.digest, "mode": "command"}))
		if code != http.StatusCreated {
			t.Fatalf("register %s: %d %s", c.name, code, raw)
		}
		var env struct {
			Data registerWorkflowResponse `json:"data"`
		}
		_ = json.Unmarshal(raw, &env)
		rec, err := e.cp.WorkflowRegistry().GetWorkflow(context.Background(), env.Data.WorkflowID)
		if err != nil {
			t.Fatal(err)
		}
		units, err := engine.DispatchableUnits(rec.Graph)
		if err != nil {
			t.Fatal(err)
		}
		var feats []string
		for _, u := range units {
			if u.Name != "run" {
				continue
			}
			for _, r := range u.Routing.Requirements {
				if r.NodeType != "xflow.native" {
					t.Fatalf("%s: requirement for %q", c.name, r.NodeType)
				}
				if r.Feature != "" {
					feats = append(feats, r.Feature)
				}
			}
		}
		if !(len(feats) == 2 && contains(feats, "native.sandbox.v1") && contains(feats, c.wantArch)) {
			t.Fatalf("%s: features = %v, want exactly native.sandbox.v1 and %s", c.name, feats, c.wantArch)
		}
	}
}

func contains(s []string, v string) bool {
	for _, x := range s {
		if x == v {
			return true
		}
	}
	return false
}

func TestRegisterNativeWorkflowRejectsUnroutableDigests(t *testing.T) {
	e := newNativeServer(t)
	nativeDigest, _ := e.upload(t, "tok-a", "native", "a.bin", elfWithMachine(62, "amd"))
	scriptDigest, _ := e.upload(t, "tok-a", "script", "s.js", []byte("return 1"))
	missing := "sha256:" + hex.EncodeToString(func() []byte { h := sha256.Sum256([]byte("nope")); return h[:] }())

	cases := []struct {
		name   string
		token  string
		params map[string]any
		want   string
	}{
		{"unknown digest", "tok-a", map[string]any{"artifact_digest": missing, "mode": "command"}, "not uploaded in this namespace"},
		{"non-native digest", "tok-a", map[string]any{"artifact_digest": scriptDigest, "mode": "command"}, "not a native binary"},
		{"other namespace's digest", "tok-b", map[string]any{"artifact_digest": nativeDigest, "mode": "command"}, "not uploaded in this namespace"},
		{"expression digest", "tok-a", map[string]any{"artifact_digest": "{{ $vars.d }}", "mode": "command"}, "literal sha256"},
		{"missing digest", "tok-a", map[string]any{"mode": "command"}, "literal sha256"},
	}
	for _, c := range cases {
		code, raw := e.register(t, c.token, nativeWorkflow("wf-"+strings.ReplaceAll(c.name, " ", "-"), c.params))
		if code != http.StatusBadRequest || !strings.Contains(string(raw), "workflow_compile_failed") || !strings.Contains(string(raw), c.want) {
			t.Errorf("%s: %d %s, want 400 workflow_compile_failed containing %q", c.name, code, raw, c.want)
		}
	}

	// The validate endpoint reports the same failure instead of persisting.
	body, _ := json.Marshal(validateWorkflowRequest{Workflow: nativeWorkflow("v", map[string]any{"artifact_digest": missing, "mode": "command"})})
	code, raw := e.do(t, http.MethodPost, "/v1/workflows/validate", "tok-a", body, "application/json")
	if code != http.StatusOK || !strings.Contains(string(raw), `"valid":false`) || !strings.Contains(string(raw), "not uploaded in this namespace") {
		t.Fatalf("validate: %d %s", code, raw)
	}
}

// TestNativeParamsAreValidatedByTheServer: declaring the descriptor makes the
// server check the node's params instead of skipping an unregistered type.
func TestNativeParamsAreValidatedByTheServer(t *testing.T) {
	e := newNativeServer(t)
	d, _ := e.upload(t, "tok-a", "native", "a.bin", elfWithMachine(62, "amd"))
	body, _ := json.Marshal(validateWorkflowRequest{Workflow: nativeWorkflow("v", map[string]any{"artifact_digest": d})})
	code, raw := e.do(t, http.MethodPost, "/v1/workflows/validate", "tok-a", body, "application/json")
	if code != http.StatusOK || strings.Contains(string(raw), "is not registered in this server process") || !strings.Contains(string(raw), "mode is required") {
		t.Fatalf("missing required param not reported: %d %s", code, raw)
	}
}

// nativeMapWorkflow is start -> m, where m is an xflow.map whose body is one
// xflow.native member.
func nativeMapWorkflow(name string, params map[string]any) *types.WorkflowDef {
	return &types.WorkflowDef{
		Name: name,
		Nodes: []types.NodeDef{
			{Name: "start", Type: "xflow.start"},
			{Name: "m", Type: "xflow.map", Parameters: map[string]any{
				"items": "$input.rows",
				"body": map[string]any{
					"type": "xflow.subgraph",
					"parameters": map[string]any{
						"nodes": []any{map[string]any{"name": "inner", "type": "xflow.native", "parameters": params}},
					},
				},
			}},
		},
		Connections: types.Connections{
			"start": {"main": types.PortConnections{Targets: []types.Connection{{Node: "m", Input: "main"}}}},
		},
	}
}

// TestRegisterNativeMapBodyAttachesArchRequirement: a native node inside a map
// body gets the same requirement a top-level one does, on the map's task.
func TestRegisterNativeMapBodyAttachesArchRequirement(t *testing.T) {
	e := newNativeServer(t)
	amd, _ := e.upload(t, "tok-a", "native", "a.bin", elfWithMachine(62, "amd"))
	code, raw := e.register(t, "tok-a", nativeMapWorkflow("wf-map-amd", map[string]any{"artifact_digest": amd, "mode": "command"}))
	if code != http.StatusCreated {
		t.Fatalf("register: %d %s", code, raw)
	}
	var env struct {
		Data registerWorkflowResponse `json:"data"`
	}
	_ = json.Unmarshal(raw, &env)
	rec, err := e.cp.WorkflowRegistry().GetWorkflow(context.Background(), env.Data.WorkflowID)
	if err != nil {
		t.Fatal(err)
	}
	units, err := engine.DispatchableUnits(rec.Graph)
	if err != nil {
		t.Fatal(err)
	}
	var feats []string
	for _, u := range units {
		if u.Name != "m" {
			continue
		}
		for _, r := range u.Routing.Requirements {
			if r.Feature != "" {
				if r.NodeType != "xflow.native" {
					t.Fatalf("feature %q required on %q, want xflow.native", r.Feature, r.NodeType)
				}
				feats = append(feats, r.Feature)
			}
		}
	}
	if !(len(feats) == 2 && contains(feats, "native.sandbox.v1") && contains(feats, "arch.amd64")) {
		t.Fatalf("map task features = %v, want native.sandbox.v1 and arch.amd64", feats)
	}
}

func TestRegisterNativeMapBodyRejectsUnroutableDigests(t *testing.T) {
	e := newNativeServer(t)
	nativeDigest, _ := e.upload(t, "tok-a", "native", "a.bin", elfWithMachine(62, "amd"))
	scriptDigest, _ := e.upload(t, "tok-a", "script", "s.js", []byte("return 1"))
	missing := "sha256:" + hex.EncodeToString(func() []byte { h := sha256.Sum256([]byte("nope")); return h[:] }())

	cases := []struct {
		name   string
		token  string
		params map[string]any
		want   string
	}{
		{"unknown digest", "tok-a", map[string]any{"artifact_digest": missing, "mode": "command"}, "not uploaded in this namespace"},
		{"non-native digest", "tok-a", map[string]any{"artifact_digest": scriptDigest, "mode": "command"}, "not a native binary"},
		{"other namespace's digest", "tok-b", map[string]any{"artifact_digest": nativeDigest, "mode": "command"}, "not uploaded in this namespace"},
		{"expression digest", "tok-a", map[string]any{"artifact_digest": "{{ $vars.d }}", "mode": "command"}, "literal sha256"},
		{"missing digest", "tok-a", map[string]any{"mode": "command"}, "literal sha256"},
	}
	for _, c := range cases {
		code, raw := e.register(t, c.token, nativeMapWorkflow("wf-map-"+strings.ReplaceAll(c.name, " ", "-"), c.params))
		if code != http.StatusBadRequest || !strings.Contains(string(raw), "workflow_compile_failed") || !strings.Contains(string(raw), c.want) {
			t.Errorf("%s: %d %s, want 400 workflow_compile_failed containing %q", c.name, code, raw, c.want)
		}
	}

	body, _ := json.Marshal(validateWorkflowRequest{Workflow: nativeMapWorkflow("v", map[string]any{"artifact_digest": missing, "mode": "command"})})
	code, raw := e.do(t, http.MethodPost, "/v1/workflows/validate", "tok-a", body, "application/json")
	if code != http.StatusOK || !strings.Contains(string(raw), `"valid":false`) || !strings.Contains(string(raw), "not uploaded in this namespace") {
		t.Fatalf("validate: %d %s", code, raw)
	}
}
