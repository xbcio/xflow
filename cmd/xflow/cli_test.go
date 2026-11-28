package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func testEnv(t *testing.T) {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("XFLOW_CONFIG_FILE", filepath.Join(dir, "config.yaml"))
	t.Setenv("XFLOW_CREDENTIALS_FILE", filepath.Join(dir, "credentials"))
	for _, key := range []string{
		"XFLOW_API", "XFLOW_API_ADDR", "XFLOW_TOKEN", "XFLOW_API_TOKEN",
		"XFLOW_TOKEN_FILE", "XFLOW_PROFILE", "XFLOW_OUTPUT",
		"XFLOW_MAX_BYTES", "XFLOW_REQUEST_TIMEOUT", "NO_COLOR", "CLICOLOR", "TERM",
	} {
		t.Setenv(key, "")
	}
}

func runCmd(t *testing.T, stdin string, args ...string) (int, string, string) {
	t.Helper()
	var out, errBuf bytes.Buffer
	code := runCLI(args, strings.NewReader(stdin), &out, &errBuf)
	return code, out.String(), errBuf.String()
}

func mustJSON(t *testing.T, raw string) map[string]any {
	t.Helper()
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.UseNumber()
	var out map[string]any
	if err := dec.Decode(&out); err != nil {
		t.Fatalf("decode %q: %v", raw, err)
	}
	return out
}

func writeEnvelope(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"success": true,
		"code":    fmt.Sprint(status),
		"data":    data,
	})
}

func writeErrorEnvelope(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"success":   false,
		"code":      code,
		"message":   message,
		"retryable": status == http.StatusTooManyRequests || status >= 500,
		"trace_id":  "trace-test",
	})
}

func serverWithToken(t *testing.T, handler http.HandlerFunc) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-token" {
			writeErrorEnvelope(w, http.StatusUnauthorized, "unauthenticated", "bad token")
			return
		}
		handler(w, r)
	}))
	t.Cleanup(srv.Close)
	t.Setenv("XFLOW_TOKEN", "test-token")
	return srv
}

func TestCommandTreeAndAliases(t *testing.T) {
	testEnv(t)
	a := newApp(strings.NewReader(""), io.Discard, io.Discard)
	root := a.newRootCommand()

	want := map[string]string{
		"auth": "auth", "config": "config", "workflow": "wf", "run": "run",
		"overview": "overview", "node": "node", "schema": "schema",
		"version": "version", "completion": "completion", "ops": "ops",
	}
	got := map[string]bool{}
	for _, cmd := range root.Commands() {
		if cmd.Name() == "help" {
			continue
		}
		got[cmd.Name()] = true
		if alias, ok := want[cmd.Name()]; ok && alias != cmd.Name() && !cmd.HasAlias(alias) {
			t.Fatalf("%s missing alias %q", cmd.Name(), alias)
		}
	}
	for name := range want {
		if !got[name] {
			t.Fatalf("missing top-level command %q", name)
		}
	}
	for _, legacy := range []string{"dead-letter", "supply", "audit", "runner", "execution"} {
		if got[legacy] {
			t.Fatalf("legacy top-level command %q must not exist", legacy)
		}
	}
	if root.PersistentFlags().Lookup("token") != nil {
		t.Fatal("plaintext --token flag must not exist")
	}
	if root.PersistentFlags().Lookup("profile").Shorthand != "" {
		t.Fatal("--profile must not have a -P shorthand")
	}

	wf, _, err := root.Find([]string{"wf"})
	if err != nil || wf.Name() != "workflow" {
		t.Fatalf("wf alias: cmd=%v err=%v", wf, err)
	}
	ops, _, _ := root.Find([]string{"ops"})
	for _, name := range []string{"leader", "run", "runner", "pool", "dead-letter", "concurrency", "state", "supply", "audit"} {
		if _, _, err := ops.Find([]string{name}); err != nil {
			t.Fatalf("ops missing %s: %v", name, err)
		}
	}
	dlq, _, err := ops.Find([]string{"dlq"})
	if err != nil || dlq.Name() != "dead-letter" {
		t.Fatalf("dlq alias: %v %v", dlq, err)
	}
}

func TestConfigAllowlist(t *testing.T) {
	testEnv(t)
	if code, _, stderr := runCmd(t, "", "config", "set", "token", "secret"); code != exitUsage || !strings.Contains(stderr, "forbidden") {
		t.Fatalf("token key: code=%d stderr=%s", code, stderr)
	}
	if code, _, _ := runCmd(t, "", "config", "set", "bogus", "x"); code != exitUsage {
		t.Fatalf("unknown key code=%d", code)
	}
	if code, _, stderr := runCmd(t, "", "config", "set", "output", "json"); code != exitOK {
		t.Fatalf("set output: code=%d stderr=%s", code, stderr)
	}
	if code, _, _ := runCmd(t, "", "config", "set", "request_timeout", "nonsense"); code != exitUsage {
		t.Fatal("invalid duration must fail")
	}
	code, stdout, _ := runCmd(t, "", "config", "get", "output")
	if code != exitOK {
		t.Fatalf("get code=%d", code)
	}
	if got := mustJSON(t, stdout)["value"]; got != "json" {
		t.Fatalf("value=%v", got)
	}
	if code, _, _ := runCmd(t, "", "config", "unset", "output"); code != exitOK {
		t.Fatal("unset failed")
	}
	if code, _, _ := runCmd(t, "", "config", "use", "prod"); code != exitOK {
		t.Fatal("use failed")
	}
	code, stdout, _ = runCmd(t, "", "config", "list")
	if code != exitOK || mustJSON(t, stdout)["current_profile"] != "prod" {
		t.Fatalf("list after use: %s", stdout)
	}
	if code, _, _ := runCmd(t, "", "config", "delete", "prod"); code != exitOK {
		t.Fatal("delete failed")
	}
}

func TestAuthLoginAndWhoami(t *testing.T) {
	testEnv(t)
	cred := os.Getenv("XFLOW_CREDENTIALS_FILE")
	if code, _, stderr := runCmd(t, "tok-abc\n", "auth", "login", "--with-token"); code != exitOK {
		t.Fatalf("login: %d %s", code, stderr)
	}
	info, err := os.Stat(cred)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("credentials mode=%04o", info.Mode().Perm())
	}
	data, _ := os.ReadFile(cred)
	if strings.TrimSpace(string(data)) != "tok-abc" {
		t.Fatalf("credentials content=%q", data)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/current-user" {
			t.Errorf("path=%s", r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer tok-abc" {
			t.Errorf("auth=%q", r.Header.Get("Authorization"))
		}
		writeEnvelope(w, 200, map[string]any{
			"subject": "alice", "namespace": "prod", "scopes": []string{"workflow.read"},
			"allowed_workflows": []string{"wf-1"},
		})
	}))
	defer srv.Close()
	code, stdout, stderr := runCmd(t, "", "auth", "whoami", "--api", srv.URL)
	if code != exitOK {
		t.Fatalf("whoami code=%d stderr=%s", code, stderr)
	}
	user := mustJSON(t, stdout)
	if user["subject"] != "alice" || user["namespace"] != "prod" {
		t.Fatalf("whoami=%v", user)
	}
}

func TestTokenFilePermissionCheck(t *testing.T) {
	testEnv(t)
	path := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(path, []byte("secret\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	code, _, stderr := runCmd(t, "", "workflow", "list", "--api", "http://127.0.0.1:1", "--token-file", path)
	if code != exitUsage || !strings.Contains(stderr, "0600") {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
}

func TestWorkflowRunMutualExclusionAndTypedParams(t *testing.T) {
	testEnv(t)
	code, _, stderr := runCmd(t, "", "workflow", "run", "wf1", "--entry", "manual", "-p", "a=b")
	if code != exitUsage || !strings.Contains(stderr, "not --param/--params") {
		t.Fatalf("entry+param: code=%d stderr=%s", code, stderr)
	}
	if code, _, _ := runCmd(t, "", "workflow", "run", "wf1", "--input", `{"a":1}`); code != exitUsage {
		t.Fatal("input without entry must fail")
	}

	var submitBody map[string]any
	srv := serverWithToken(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/workflows/wf1/execute" {
			t.Errorf("%s %s", r.Method, r.URL.Path)
		}
		_ = json.NewDecoder(r.Body).Decode(&submitBody)
		writeEnvelope(w, 201, map[string]any{
			"execution_id": "run-1", "status": "queued", "queue_position": 2, "duplicate": false,
		})
	})
	code, stdout, stderr := runCmd(t, "", "workflow", "run", "wf1", "--api", srv.URL,
		"-p", "amount:=1580.50", "-p", "name=alice", "--params", `{"ok":true,"n":2}`)
	if code != exitOK {
		t.Fatalf("submit code=%d stderr=%s", code, stderr)
	}
	params, _ := submitBody["params"].(map[string]any)
	if params["amount"] != 1580.5 || params["name"] != "alice" || params["ok"] != true || params["n"] != float64(2) {
		t.Fatalf("params=%v", params)
	}
	if !strings.Contains(stdout, "run-1") {
		t.Fatalf("stdout=%s", stdout)
	}

	srv2 := serverWithToken(t, func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body["entry"] != "manual" {
			t.Errorf("entry=%v", body["entry"])
		}
		input, _ := body["input"].(map[string]any)
		if input["n"] != float64(3) || input["decision"] != "approve" {
			t.Errorf("input=%v", input)
		}
		writeEnvelope(w, 201, map[string]any{"execution_id": "run-2", "status": "queued"})
	})
	code, _, stderr = runCmd(t, "", "workflow", "run", "wf1", "--api", srv2.URL,
		"--entry", "manual", "--input-field", "n:=3", "--input-field", "decision=approve")
	if code != exitOK {
		t.Fatalf("invoke code=%d stderr=%s", code, stderr)
	}

	var signalBody map[string]any
	srv3 := serverWithToken(t, func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&signalBody)
		writeEnvelope(w, 200, map[string]any{"accepted": true, "outcome": "resumed", "resumed": true})
	})
	code, _, stderr = runCmd(t, "", "run", "signal", "run-1", "approval", "--api", srv3.URL,
		"-d", "decision=approve", "-d", "score:=9")
	if code != exitOK {
		t.Fatalf("signal code=%d stderr=%s", code, stderr)
	}
	data, _ := signalBody["data"].(map[string]any)
	if data["decision"] != "approve" || data["score"] != float64(9) {
		t.Fatalf("signal data=%v", data)
	}
}

func TestWorkflowApplyYAMLAndRevision(t *testing.T) {
	testEnv(t)
	var posts, puts int
	var posted map[string]any
	srv := serverWithToken(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPost:
			posts++
			_ = json.NewDecoder(r.Body).Decode(&posted)
			writeEnvelope(w, 201, map[string]any{"workflow_id": "wf-new"})
		case http.MethodPut:
			puts++
			writeEnvelope(w, 200, map[string]any{"workflow_id": r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]})
		case http.MethodGet:
			writeEnvelope(w, 200, map[string]any{"id": "wf-old", "registry_revision": 4})
		}
	})
	dir := t.TempDir()
	file := filepath.Join(dir, "flow.yaml")
	yamlDoc := "name: orders\nversion: \"1\"\nnodes:\n  - id: start\n    type: xflow.start\n"
	if err := os.WriteFile(file, []byte(yamlDoc), 0o600); err != nil {
		t.Fatal(err)
	}
	code, stdout, stderr := runCmd(t, "", "workflow", "apply", "-f", file, "--api", srv.URL)
	if code != exitOK || posts != 1 || puts != 0 {
		t.Fatalf("apply create code=%d posts=%d puts=%d stderr=%s", code, posts, puts, stderr)
	}
	if posted["name"] != "orders" || posted["version"] != "1" {
		t.Fatalf("posted=%v", posted)
	}
	if mustJSON(t, stdout)["workflow_id"] != "wf-new" {
		t.Fatalf("stdout=%s", stdout)
	}

	if code, _, stderr := runCmd(t, "", "workflow", "apply", "-f", file, "--id", "wf-old", "--expected-revision", "3", "--api", srv.URL); code != exitConflict {
		t.Fatalf("revision mismatch code=%d stderr=%s", code, stderr)
	}
	if code, _, stderr := runCmd(t, "", "workflow", "apply", "-f", file, "--id", "wf-old", "--expected-revision", "4", "--api", srv.URL); code != exitOK {
		t.Fatalf("revision match code=%d stderr=%s", code, stderr)
	}
	if puts != 1 {
		t.Fatalf("puts=%d", puts)
	}
	if code, _, _ := runCmd(t, "", "workflow", "apply", "-f", file, "--dry-run", "--api", srv.URL); code != exitOK {
		t.Fatal("dry run failed")
	}
	if posts != 1 || puts != 1 {
		t.Fatalf("dry run made a request: posts=%d puts=%d", posts, puts)
	}
}

func TestSingleStdinGuard(t *testing.T) {
	testEnv(t)
	code, _, stderr := runCmd(t, "", "workflow", "run", "wf1", "-f", "-", "--params", "-")
	if code != exitUsage || !strings.Contains(stderr, "more than one flag claims stdin") {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	code, _, stderr = runCmd(t, "", "workflow", "run", "wf1", "--token-file", "-", "-f", "-")
	if code != exitUsage || !strings.Contains(stderr, "more than one flag claims stdin") {
		t.Fatalf("token + file: code=%d stderr=%s", code, stderr)
	}
}

func TestRunRerunAndControl(t *testing.T) {
	testEnv(t)
	var seen []string
	var rerunBody map[string]any
	srv := serverWithToken(t, func(w http.ResponseWriter, r *http.Request) {
		seen = append(seen, r.Method+" "+r.URL.Path)
		switch {
		case strings.HasSuffix(r.URL.Path, "/rerun"):
			_ = json.NewDecoder(r.Body).Decode(&rerunBody)
			writeEnvelope(w, 200, map[string]any{"execution_id": "run-new", "status": "queued", "duplicate": false})
		case strings.HasSuffix(r.URL.Path, "/pause"), strings.HasSuffix(r.URL.Path, "/resume"):
			writeEnvelope(w, 200, map[string]any{"execution_id": "run-1", "status": "paused"})
		case strings.HasSuffix(r.URL.Path, "/signals/approval") && r.Method == http.MethodDelete:
			writeEnvelope(w, 200, map[string]any{"execution_id": "run-1", "status": "revoked"})
		default:
			writeEnvelope(w, 200, map[string]any{})
		}
	})
	if code, _, stderr := runCmd(t, "", "run", "pause", "run-1", "--api", srv.URL); code != exitOK {
		t.Fatalf("pause code=%d stderr=%s", code, stderr)
	}
	if code, _, stderr := runCmd(t, "", "run", "resume", "run-1", "--api", srv.URL); code != exitOK {
		t.Fatalf("resume code=%d stderr=%s", code, stderr)
	}
	if code, _, stderr := runCmd(t, "", "run", "revoke", "run-1", "approval", "--api", srv.URL); code != exitOK {
		t.Fatalf("revoke code=%d stderr=%s", code, stderr)
	}
	code, stdout, stderr := runCmd(t, "", "run", "rerun", "run-1", "--from", "call_payment",
		"--include-success", "--idempotency-key", "rerun-1", "--api", srv.URL)
	if code != exitOK {
		t.Fatalf("rerun code=%d stderr=%s", code, stderr)
	}
	if rerunBody["from_node"] != "call_payment" || rerunBody["include_success"] != true {
		t.Fatalf("rerun body=%v", rerunBody)
	}
	if !strings.Contains(stdout, "run-new") || len(seen) != 4 {
		t.Fatalf("stdout=%s seen=%v", stdout, seen)
	}
}

func TestRunRerunPatchFlags(t *testing.T) {
	testEnv(t)
	var rerunBody map[string]any
	srv := serverWithToken(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/rerun") {
			_ = json.NewDecoder(r.Body).Decode(&rerunBody)
			writeEnvelope(w, 200, map[string]any{
				"execution_id":  "run-new",
				"status":        "running",
				"patched_nodes": []string{"load", "validate"},
			})
			return
		}
		writeEnvelope(w, 200, map[string]any{})
	})

	file := filepath.Join(t.TempDir(), "validate.json")
	if err := os.WriteFile(file, []byte(`{"ok":true}`), 0o600); err != nil {
		t.Fatalf("write patch file: %v", err)
	}

	code, stdout, stderr := runCmd(t, "", "run", "rerun", "run-1", "--from", "work",
		"--workflow-version", "v2",
		"--override-param", "retry=true",
		"--override-param", "count:=3",
		"--override-params", `{"extra":"x"}`,
		"--patch-node", `load={"port":"main","output":{"n":1}}`,
		"--patch-node", "validate=@"+file,
		"--api", srv.URL)
	if code != exitOK {
		t.Fatalf("rerun code=%d stderr=%s", code, stderr)
	}
	if rerunBody["from_node"] != "work" || rerunBody["workflow_version"] != "v2" {
		t.Fatalf("rerun body=%v", rerunBody)
	}
	overrides, _ := rerunBody["override_params"].(map[string]any)
	if overrides["retry"] != "true" || overrides["count"] != float64(3) || overrides["extra"] != "x" {
		t.Fatalf("override_params=%v", overrides)
	}
	patches, _ := rerunBody["patch_node_outputs"].(map[string]any)
	load, _ := patches["load"].(map[string]any)
	if load["port"] != "main" {
		t.Fatalf("load patch=%v", load)
	}
	if out, _ := load["output"].(map[string]any); out["n"] != float64(1) {
		t.Fatalf("load output=%v", load["output"])
	}
	validate, _ := patches["validate"].(map[string]any)
	if out, _ := validate["output"].(map[string]any); out["ok"] != true {
		t.Fatalf("validate patch=%v", validate)
	}
	if !strings.Contains(stdout, "run-new") || !strings.Contains(stdout, "validate") {
		t.Fatalf("stdout=%s", stdout)
	}

	// The assignment shape is validated: a non-object value is a usage error.
	code, _, _ = runCmd(t, "", "run", "rerun", "run-1", "--from", "work",
		"--patch-node", "load=not-json", "--api", srv.URL)
	if code != exitUsage {
		t.Fatalf("invalid --patch-node code=%d, want %d", code, exitUsage)
	}
}

func TestAuthLogout(t *testing.T) {
	testEnv(t)
	if code, _, _ := runCmd(t, "tok\n", "auth", "login", "--with-token"); code != exitOK {
		t.Fatal("login failed")
	}
	cred := os.Getenv("XFLOW_CREDENTIALS_FILE")
	if _, err := os.Stat(cred); err != nil {
		t.Fatal(err)
	}
	if code, _, stderr := runCmd(t, "", "auth", "logout"); code != exitOK {
		t.Fatalf("logout code=%d stderr=%s", code, stderr)
	}
	if _, err := os.Stat(cred); !os.IsNotExist(err) {
		t.Fatalf("credentials still exist: %v", err)
	}
}

func TestFieldsProjectionAndErrors(t *testing.T) {
	testEnv(t)
	detail := map[string]any{
		"execution_id": "run-1",
		"status":       "failed",
		"nodes": []any{
			map[string]any{"name": "a", "status": "success", "output": map[string]any{"v": 1}},
			map[string]any{"name": "b", "status": "failed", "error": "boom"},
		},
	}
	srv := serverWithToken(t, func(w http.ResponseWriter, r *http.Request) {
		writeEnvelope(w, 200, detail)
	})
	code, stdout, stderr := runCmd(t, "", "run", "get", "run-1", "--api", srv.URL,
		"--fields", "execution_id,status,nodes.*.status")
	if code != exitOK {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	got := mustJSON(t, stdout)
	if got["execution_id"] != "run-1" || got["status"] != "failed" {
		t.Fatalf("got=%v", got)
	}
	nodes, ok := got["nodes"].(map[string]any)
	if !ok {
		t.Fatalf("nodes projection=%v", got["nodes"])
	}
	star, _ := nodes["*"].([]any)
	if len(star) != 2 {
		t.Fatalf("star=%v", star)
	}
	first, _ := star[0].(map[string]any)
	if first["status"] != "success" {
		t.Fatalf("first=%v", first)
	}

	code, stdout, stderr = runCmd(t, "", "run", "get", "run-1", "--api", srv.URL, "--fields", `nodes["b"].status`)
	if code != exitOK {
		t.Fatalf("quoted path code=%d stderr=%s", code, stderr)
	}
	if !strings.Contains(stdout, `"b":{"status":"failed"}`) {
		t.Fatalf("quoted path stdout=%s", stdout)
	}

	code, _, stderr = runCmd(t, "", "run", "get", "run-1", "--api", srv.URL, "--fields", "nope")
	if code != exitUsage || !strings.Contains(stderr, "Available fields") {
		t.Fatalf("unknown field code=%d stderr=%s", code, stderr)
	}

	code, _, stderr = runCmd(t, "", "run", "get", "run-1", "--api", srv.URL, "-q", "--fields", "status")
	if code != exitUsage {
		t.Fatalf("quiet+fields code=%d stderr=%s", code, stderr)
	}
}

func TestMaxBytesStructuralTruncation(t *testing.T) {
	testEnv(t)
	big := strings.Repeat("x", 4096)
	detail := map[string]any{
		"execution_id": "run-big",
		"status":       "failed",
		"error":        map[string]any{"code": "boom", "message": "failed"},
		"nodes": []any{
			map[string]any{"name": "a", "status": "success", "output": big},
			map[string]any{"name": "b", "status": "failed", "output": big},
		},
		"editor_metadata": map[string]any{"blob": big},
	}
	srv := serverWithToken(t, func(w http.ResponseWriter, r *http.Request) {
		writeEnvelope(w, 200, detail)
	})
	code, stdout, stderr := runCmd(t, "", "run", "get", "run-big", "--api", srv.URL, "--max-bytes", "700")
	if code != exitOK {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	if !json.Valid([]byte(strings.TrimSpace(stdout))) {
		t.Fatalf("invalid JSON after truncation: %s", stdout)
	}
	got := mustJSON(t, stdout)
	if got["execution_id"] != "run-big" || got["status"] != "failed" {
		t.Fatalf("protected skeleton lost: %v", got)
	}
	if !strings.Contains(stdout, "_truncated") {
		t.Fatalf("expected truncated leaves: %s", stdout)
	}

	code, stdout, _ = runCmd(t, "", "run", "get", "run-big", "--api", srv.URL, "--max-bytes", "16")
	if code != exitUsage {
		t.Fatalf("floor guard code=%d", code)
	}
	if stdout != "" {
		t.Fatalf("floor guard wrote stdout: %q", stdout)
	}
}

func TestMaxBytesListTailTruncation(t *testing.T) {
	testEnv(t)
	items := make([]any, 0, 40)
	for i := 0; i < 40; i++ {
		items = append(items, map[string]any{
			"execution_id": fmt.Sprintf("run-%02d", i),
			"status":       "success",
			"output":       strings.Repeat("y", 120),
		})
	}
	srv := serverWithToken(t, func(w http.ResponseWriter, r *http.Request) {
		writeEnvelope(w, 200, map[string]any{"list": items, "total": len(items)})
	})
	code, stdout, stderr := runCmd(t, "", "run", "list", "--api", srv.URL, "--max-bytes", "900")
	if code != exitOK {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	if !json.Valid([]byte(strings.TrimSpace(stdout))) {
		t.Fatalf("invalid JSON: %s", stdout)
	}
	got := mustJSON(t, stdout)
	if _, ok := got["_truncation"]; !ok {
		t.Fatalf("expected list tail truncation: %s", stdout)
	}
	list, _ := got["list"].([]any)
	if len(list) >= len(items) {
		t.Fatalf("list not truncated: %d", len(list))
	}
}

func TestExitCodeMapping(t *testing.T) {
	testEnv(t)
	cases := []struct {
		status int
		want   int
	}{
		{400, exitUsage}, {401, exitAuth}, {403, exitAuth}, {404, exitNotFound},
		{409, exitConflict}, {412, exitConflict}, {429, exitRateLimited}, {500, exitServer},
	}
	for _, tc := range cases {
		t.Run(fmt.Sprint(tc.status), func(t *testing.T) {
			srv := serverWithToken(t, func(w http.ResponseWriter, r *http.Request) {
				writeErrorEnvelope(w, tc.status, "test_code", "boom")
			})
			code, _, stderr := runCmd(t, "", "workflow", "get", "wf1", "--api", srv.URL)
			if code != tc.want {
				t.Fatalf("status %d -> code %d, want %d (%s)", tc.status, code, tc.want, stderr)
			}
			if !json.Valid([]byte(strings.TrimSpace(stderr))) {
				t.Fatalf("stderr not JSON: %s", stderr)
			}
		})
	}
	if codeOf(exitErrorf(exitStateDrift, "state_drift", "drift")) != exitStateDrift {
		t.Fatal("drift error lost its code")
	}
}

func TestWaitTimeoutAndAutoScaling(t *testing.T) {
	testEnv(t)
	var holds []string
	srv := serverWithToken(t, func(w http.ResponseWriter, r *http.Request) {
		holds = append(holds, r.URL.Query().Get("timeout"))
		writeEnvelope(w, http.StatusAccepted, map[string]any{"timed_out": true})
	})
	start := time.Now()
	code, stdout, _ := runCmd(t, "", "run", "wait", "run-1", "--api", srv.URL, "--timeout", "120ms")
	if code != exitWaitTimeout {
		t.Fatalf("code=%d", code)
	}
	if time.Since(start) > 3*time.Second {
		t.Fatal("wait exceeded budget by too much")
	}
	if len(holds) == 0 || holds[0] == "" {
		t.Fatalf("no server hold was requested: %v", holds)
	}
	if !strings.Contains(stdout, "timed_out") {
		t.Fatalf("stdout=%s", stdout)
	}

	// workflow run --wait prints the execution id and exits 6.
	srv2 := serverWithToken(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/execute"):
			writeEnvelope(w, 201, map[string]any{"execution_id": "run-wait", "status": "queued"})
		case strings.HasSuffix(r.URL.Path, "/wait"):
			writeEnvelope(w, 202, map[string]any{"timed_out": true})
		default:
			writeErrorEnvelope(w, 404, "not_found", "missing")
		}
	})
	code, stdout, _ = runCmd(t, "", "workflow", "run", "wf1", "--api", srv2.URL, "--wait", "120ms")
	if code != exitWaitTimeout || !strings.Contains(stdout, "run-wait") {
		t.Fatalf("run --wait code=%d stdout=%s", code, stdout)
	}
}

func TestDestructiveYesMatrix(t *testing.T) {
	testEnv(t)
	srv := serverWithToken(t, func(w http.ResponseWriter, r *http.Request) {
		writeEnvelope(w, 200, map[string]any{"ok": true})
	})
	cases := [][]string{
		{"workflow", "delete", "wf1"},
		{"workflow", "rollback", "wf1", "--to", "1"},
		{"ops", "runner", "revoke", "r1"},
		{"ops", "pool", "delete", "p1"},
		{"ops", "pool", "token", "revoke", "p1", "t1"},
		{"ops", "dead-letter", "replay", "run-1", "e1", "--reason", "why"},
	}
	for _, args := range cases {
		code, _, stderr := runCmd(t, "", append(args, "--api", srv.URL)...)
		if code != exitUsage || !strings.Contains(stderr, "-y") {
			t.Fatalf("%v: code=%d stderr=%s", args, code, stderr)
		}
	}
	// Routine single-target operations do not need -y.
	if code, _, stderr := runCmd(t, "", "run", "cancel", "run-1", "--api", srv.URL); code != exitOK {
		t.Fatalf("cancel: code=%d stderr=%s", code, stderr)
	}
	// Double-confirmation shape.
	code, _, stderr := runCmd(t, "", "ops", "concurrency", "reset", "orders", "--apply", "--include-live", "--api", srv.URL)
	if code != exitUsage || !strings.Contains(stderr, "confirm-workflow") {
		t.Fatalf("double confirm: code=%d stderr=%s", code, stderr)
	}
}

func TestSchemaCLIIndexAndScope(t *testing.T) {
	testEnv(t)
	code, stdout, stderr := runCmd(t, "", "schema", "cli")
	if code != exitOK {
		t.Fatalf("index code=%d stderr=%s", code, stderr)
	}
	if len(stdout) > 2400 {
		t.Fatalf("compact index is %d bytes, want <= 2400", len(stdout))
	}
	idx := mustJSON(t, stdout)
	for _, key := range []string{"global_flags", "exit_codes", "commands"} {
		if _, ok := idx[key]; !ok {
			t.Fatalf("index missing %s", key)
		}
	}

	code, stdout, _ = runCmd(t, "", "schema", "cli", "workflow", "apply")
	if code != exitOK {
		t.Fatal("scoped schema failed")
	}
	scoped := mustJSON(t, stdout)
	props, _ := scoped["properties"].(map[string]any)
	for _, key := range []string{"file", "id", "expected-revision", "dry-run"} {
		if _, ok := props[key]; !ok {
			t.Fatalf("scoped schema missing flag %s: %v", key, props)
		}
	}

	code, stdout, _ = runCmd(t, "", "schema", "cli", "--full")
	if code != exitOK || !strings.Contains(stdout, "\"commands\"") {
		t.Fatalf("full schema code=%d", code)
	}
}

func TestQuietAndJSONLOutput(t *testing.T) {
	testEnv(t)
	srv := serverWithToken(t, func(w http.ResponseWriter, r *http.Request) {
		writeEnvelope(w, 200, map[string]any{
			"list": []any{
				map[string]any{"execution_id": "run-1", "status": "success"},
				map[string]any{"execution_id": "run-2", "status": "failed"},
			},
			"total": 2,
		})
	})
	code, stdout, stderr := runCmd(t, "", "run", "list", "--api", srv.URL, "-q")
	if code != exitOK {
		t.Fatalf("quiet code=%d stderr=%s", code, stderr)
	}
	if strings.TrimSpace(stdout) != "run-1\nrun-2" {
		t.Fatalf("quiet stdout=%q", stdout)
	}
	code, stdout, _ = runCmd(t, "", "run", "list", "--api", srv.URL, "-o", "jsonl", "--fields", "status")
	if code != exitOK {
		t.Fatalf("jsonl code=%d", code)
	}
	lines := strings.Split(strings.TrimSpace(stdout), "\n")
	if len(lines) != 2 {
		t.Fatalf("jsonl lines=%v", lines)
	}
	for _, line := range lines {
		got := mustJSON(t, line)
		if _, ok := got["status"]; !ok || len(got) != 1 {
			t.Fatalf("jsonl projection=%v", got)
		}
	}
}

func TestStdinTokenFile(t *testing.T) {
	testEnv(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer from-stdin" {
			writeErrorEnvelope(w, 401, "unauthenticated", "bad")
			return
		}
		writeEnvelope(w, 200, map[string]any{"subject": "stdin"})
	}))
	defer srv.Close()
	code, stdout, stderr := runCmd(t, "from-stdin\n", "auth", "whoami", "--api", srv.URL, "--token-file", "-")
	if code != exitOK || !strings.Contains(stdout, "stdin") {
		t.Fatalf("code=%d stdout=%s stderr=%s", code, stdout, stderr)
	}
}

func TestSchedule202IsSuccess(t *testing.T) {
	testEnv(t)
	srv := serverWithToken(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPatch || r.URL.Path != "/v1/workflows/wf1/schedules/nightly" {
			t.Errorf("%s %s", r.Method, r.URL.Path)
		}
		writeEnvelope(w, http.StatusAccepted, map[string]any{"workflow_id": "wf1", "node": "nightly", "revision": 2})
	})
	code, stdout, stderr := runCmd(t, "", "workflow", "schedule", "set", "wf1", "nightly",
		"--expression", "0 3 * * *", "--api", srv.URL)
	if code != exitOK {
		t.Fatalf("202 schedule write code=%d stderr=%s", code, stderr)
	}
	if mustJSON(t, stdout)["revision"] == nil {
		t.Fatalf("stdout=%s", stdout)
	}
}

func TestStatsAndOverview(t *testing.T) {
	testEnv(t)
	var statsQuery, overviewQuery string
	srv := serverWithToken(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/executions/stats":
			statsQuery = r.URL.RawQuery
			writeEnvelope(w, 200, map[string]any{
				"window_start": "2026-11-26T00:00:00Z", "window_end": "2026-11-27T00:00:00Z",
				"total": 2, "counts_by_status": map[string]any{"success": 1, "failed": 1},
			})
		case "/v1/overview":
			overviewQuery = r.URL.RawQuery
			writeEnvelope(w, 200, map[string]any{"kpi": map[string]any{"runs": 2}})
		default:
			writeErrorEnvelope(w, 404, "not_found", r.URL.Path)
		}
	})
	code, stdout, stderr := runCmd(t, "", "run", "stats", "--api", srv.URL,
		"--since", "2026-11-26T00:00:00Z", "--until", "2026-11-27T00:00:00Z", "--bucket", "1h")
	if code != exitOK {
		t.Fatalf("stats code=%d stderr=%s", code, stderr)
	}
	if !strings.Contains(statsQuery, "created_after=") || !strings.Contains(statsQuery, "bucket=1h") {
		t.Fatalf("stats query=%s", statsQuery)
	}
	if mustJSON(t, stdout)["total"] == nil {
		t.Fatalf("stats stdout=%s", stdout)
	}
	code, _, stderr = runCmd(t, "", "overview", "--api", srv.URL, "--window", "7d")
	if code != exitOK || !strings.Contains(overviewQuery, "window=7d") {
		t.Fatalf("overview code=%d query=%s stderr=%s", code, overviewQuery, stderr)
	}
}

func TestVersionAndCompletion(t *testing.T) {
	testEnv(t)
	code, stdout, _ := runCmd(t, "", "version")
	if code != exitOK {
		t.Fatal("version failed")
	}
	v := mustJSON(t, stdout)
	if v["cli_version"] == "" || v["api_compat"] != "v1" {
		t.Fatalf("version=%v", v)
	}
	for _, shell := range []string{"bash", "zsh", "fish", "powershell"} {
		if code, stdout, stderr := runCmd(t, "", "completion", shell); code != exitOK || stdout == "" {
			t.Fatalf("%s completion code=%d stderr=%s", shell, code, stderr)
		}
	}
}

func TestWorkflowValidateCommand(t *testing.T) {
	testEnv(t)
	srv := serverWithToken(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/workflows/validate" {
			writeErrorEnvelope(w, http.StatusNotFound, "not_found", "unexpected route")
			return
		}
		writeEnvelope(w, http.StatusOK, map[string]any{
			"valid": true, "compile_errors": []any{}, "param_issues": []any{}, "warnings": []any{},
			"summary": map[string]any{"node_count": 1, "entry_nodes": []any{"end"}, "terminal_nodes": []any{"end"}},
		})
	})
	doc := "name: wf\nnodes:\n  - name: end\n    type: xflow.end\n"
	code, out, errOut := runCmd(t, doc, "--api", srv.URL, "workflow", "validate", "-f", "-")
	if code != exitOK {
		t.Fatalf("valid definition: code %d, stderr %s", code, errOut)
	}
	payload := mustJSON(t, out)
	if payload["valid"] != true {
		t.Fatalf("payload = %v, want valid=true", payload)
	}
	_ = errOut

	// Positional file path is equivalent to -f.
	dir := t.TempDir()
	path := filepath.Join(dir, "wf.yaml")
	if err := os.WriteFile(path, []byte(doc), 0o644); err != nil {
		t.Fatal(err)
	}
	if code, _, errOut := runCmd(t, "", "--api", srv.URL, "workflow", "validate", path); code != exitOK {
		t.Fatalf("positional file: code %d, stderr %s", code, errOut)
	}
}

func TestWorkflowValidateInvalidExitsTwo(t *testing.T) {
	testEnv(t)
	srv := serverWithToken(t, func(w http.ResponseWriter, r *http.Request) {
		writeEnvelope(w, http.StatusOK, map[string]any{
			"valid": false,
			"compile_errors": []any{
				map[string]any{"code": "workflow_compile_failed", "message": "boom"},
			},
			"param_issues": []any{}, "warnings": []any{},
			"summary": map[string]any{"node_count": 0, "entry_nodes": []any{}, "terminal_nodes": []any{}},
		})
	})
	code, _, errOut := runCmd(t, "name: wf\nnodes: []\n", "--api", srv.URL, "-o", "json", "workflow", "validate", "-f", "-")
	if code != exitUsage {
		t.Fatalf("code = %d, want %d; stderr %s", code, exitUsage, errOut)
	}
	var env map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSpace(errOut)), &env); err != nil {
		t.Fatalf("stderr is not JSON: %v\n%s", err, errOut)
	}
	if env["code"] != "workflow_invalid" {
		t.Fatalf("code = %v, want workflow_invalid", env["code"])
	}
	if _, ok := env["details"].(map[string]any); !ok {
		t.Fatalf("details missing the validation report: %v", env)
	}
}

func TestNodeFormatsAndSchemaDiscovery(t *testing.T) {
	testEnv(t)
	srv := serverWithToken(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/node-types":
			if r.URL.Query().Get("format") != "jsonschema" {
				t.Errorf("node list format = %q, want jsonschema", r.URL.Query().Get("format"))
			}
			writeEnvelope(w, http.StatusOK, map[string]any{
				"node_types": []any{map[string]any{"node_type": "xflow.http", "schema": map[string]any{"type": "object"}}},
			})
		case "/v1/node-types/xflow.http":
			if r.URL.Query().Get("format") != "jsonschema" {
				t.Errorf("node get format = %q, want jsonschema", r.URL.Query().Get("format"))
			}
			writeEnvelope(w, http.StatusOK, map[string]any{"type": "object", "properties": map[string]any{}})
		case "/v1/schemas/workflow.json":
			writeEnvelope(w, http.StatusOK, map[string]any{"type": "object", "title": "WorkflowDef"})
		case "/v1/expressions/reference":
			writeEnvelope(w, http.StatusOK, map[string]any{"title": "expr", "functions": []any{"len"}})
		default:
			writeErrorEnvelope(w, http.StatusNotFound, "not_found", "unexpected route")
		}
	})

	code, out, errOut := runCmd(t, "", "--api", srv.URL, "node", "list", "--format", "jsonschema")
	if code != exitOK {
		t.Fatalf("node list: code %d, stderr %s", code, errOut)
	}
	if list, _ := mustJSON(t, out)["list"].([]any); len(list) != 1 {
		t.Fatalf("node list payload = %s", out)
	}

	code, out, errOut = runCmd(t, "", "--api", srv.URL, "node", "get", "xflow.http", "--format", "jsonschema")
	if code != exitOK {
		t.Fatalf("node get: code %d, stderr %s", code, errOut)
	}
	if mustJSON(t, out)["type"] != "object" {
		t.Fatalf("node get payload = %s", out)
	}

	code, out, errOut = runCmd(t, "", "--api", srv.URL, "schema", "workflow")
	if code != exitOK || mustJSON(t, out)["title"] != "WorkflowDef" {
		t.Fatalf("schema workflow: code %d, out %s, stderr %s", code, out, errOut)
	}
	code, out, errOut = runCmd(t, "", "--api", srv.URL, "schema", "expr")
	if code != exitOK || mustJSON(t, out)["title"] != "expr" {
		t.Fatalf("schema expr: code %d, out %s, stderr %s", code, out, errOut)
	}
}

func TestRunChildrenAndIncludeFlags(t *testing.T) {
	testEnv(t)
	var seenPath, seenQuery string
	srv := serverWithToken(t, func(w http.ResponseWriter, r *http.Request) {
		seenPath, seenQuery = r.URL.Path, r.URL.Query().Encode()
		writeEnvelope(w, 200, map[string]any{
			"children":  []any{map[string]any{"execution_id": "child-1", "status": "success"}},
			"total":     1,
			"page":      2,
			"page_size": 10,
		})
	})
	code, stdout, stderr := runCmd(t, "", "run", "children", "run-1", "--api", srv.URL, "--page", "2", "--limit", "10")
	if code != exitOK {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	if seenPath != "/v1/executions/run-1/children" {
		t.Fatalf("path = %q", seenPath)
	}
	if !strings.Contains(seenQuery, "page=2") || !strings.Contains(seenQuery, "page_size=10") {
		t.Fatalf("query = %q", seenQuery)
	}
	if got := mustJSON(t, stdout)["total"]; got != float64(1) && got != json.Number("1") {
		t.Fatalf("total = %v", got)
	}

	seenQuery = ""
	code, _, stderr = runCmd(t, "", "run", "get", "run-1", "--api", srv.URL, "--include", "inputs,history")
	if code != exitOK {
		t.Fatalf("get include code=%d stderr=%s", code, stderr)
	}
	if !strings.Contains(seenQuery, "include=inputs%2Chistory") {
		t.Fatalf("include query = %q", seenQuery)
	}
}
