package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/types"
)

func TestOpsCommandGroups(t *testing.T) {
	testEnv(t)
	a := newApp(strings.NewReader(""), nil, nil)
	root := a.newRootCommand()
	ops, _, err := root.Find([]string{"ops"})
	if err != nil {
		t.Fatal(err)
	}
	groups := ops.Groups()
	if len(groups) != 2 {
		t.Fatalf("groups=%d", len(groups))
	}
	if groups[0].Title != "API-backed ops" || groups[1].Title != "Storage-direct ops" {
		t.Fatalf("groups=%v %v", groups[0].Title, groups[1].Title)
	}
}

func TestOpsAPICommands(t *testing.T) {
	testEnv(t)
	var seen []string
	srv := serverWithToken(t, func(w http.ResponseWriter, r *http.Request) {
		seen = append(seen, r.Method+" "+r.URL.Path)
		switch {
		case r.URL.Path == "/v1/management/leader":
			writeEnvelope(w, 200, map[string]any{"is_leader": true})
		case r.URL.Path == "/v1/management/executions/run-1":
			writeEnvelope(w, 200, map[string]any{"execution_id": "run-1", "status": "failed"})
		case r.URL.Path == "/v1/management/runners":
			writeEnvelope(w, 200, []any{map[string]any{"runner_id": "r1", "state": "online"}})
		case r.URL.Path == "/v1/management/runners/r1" && r.Method == http.MethodGet:
			writeEnvelope(w, 200, map[string]any{"runner_id": "r1", "capacity": 4})
		case strings.HasSuffix(r.URL.Path, "/drain") || strings.HasSuffix(r.URL.Path, "/resume"):
			writeEnvelope(w, 200, map[string]any{"runner_id": "r1", "desired_state": "draining"})
		case strings.HasSuffix(r.URL.Path, "/revoke-identity"):
			writeEnvelope(w, 200, map[string]any{"runner_id": "r1", "status": "revoked"})
		case r.URL.Path == "/v1/management/runner-pools" && r.Method == http.MethodPost:
			writeEnvelope(w, 201, map[string]any{"id": "p1", "name": "pool"})
		case r.URL.Path == "/v1/management/runner-pools" && r.Method == http.MethodGet:
			writeEnvelope(w, 200, []any{map[string]any{"id": "p1"}})
		case r.URL.Path == "/v1/management/runner-pools/p1" && r.Method == http.MethodGet:
			writeEnvelope(w, 200, map[string]any{"id": "p1"})
		case r.URL.Path == "/v1/management/runner-pools/p1" && r.Method == http.MethodPatch:
			writeEnvelope(w, 200, map[string]any{"id": "p1", "paused": true})
		case r.URL.Path == "/v1/management/runner-pools/p1" && r.Method == http.MethodDelete:
			writeEnvelope(w, 200, map[string]any{"id": "p1", "status": "deleted"})
		case r.URL.Path == "/v1/management/runner-pools/p1/runners":
			writeEnvelope(w, 200, []any{map[string]any{"system_id": "s1"}})
		case r.URL.Path == "/v1/management/runner-pools/p1/tokens" && r.Method == http.MethodGet:
			writeEnvelope(w, 200, []any{map[string]any{"id": "t1"}})
		case r.URL.Path == "/v1/management/runner-pools/p1/tokens" && r.Method == http.MethodPost:
			writeEnvelope(w, 200, map[string]any{"id": "t1", "code": "plaintext"})
		case r.URL.Path == "/v1/management/runner-pools/p1/tokens/t1" && r.Method == http.MethodDelete:
			writeEnvelope(w, 200, map[string]any{"id": "t1", "status": "revoked"})
		case r.URL.Path == "/v1/management/runner-pools/p1/tokens/t1/audit":
			writeEnvelope(w, 200, []any{map[string]any{"success": true}})
		case strings.HasSuffix(r.URL.Path, "/concurrency/reset"):
			writeEnvelope(w, 200, map[string]any{"reclaimed": 0, "candidates": []any{}})
		case strings.HasPrefix(r.URL.Path, "/v1/management/dead-letters/run-1") && r.Method == http.MethodGet:
			writeEnvelope(w, 200, map[string]any{"entries": []any{map[string]any{"entry_id": "e1"}}, "next_cursor": ""})
		case strings.HasSuffix(r.URL.Path, "/replay"):
			writeEnvelope(w, 200, map[string]any{"outcome": "replayed", "audit_id": "a1"})
		default:
			writeErrorEnvelope(w, 404, "not_found", r.URL.Path)
		}
	})

	cases := [][]string{
		{"ops", "leader"},
		{"ops", "run", "get", "run-1"},
		{"ops", "runner", "list"},
		{"ops", "runner", "get", "r1"},
		{"ops", "runner", "drain", "r1", "--reason", "upgrade", "--idempotency-key", "k1"},
		{"ops", "runner", "resume", "r1", "--reason", "done"},
		{"ops", "runner", "revoke", "r1", "-y"},
		{"ops", "pool", "create", "--name", "pool", "--allowed-namespaces", "prod"},
		{"ops", "pool", "list"},
		{"ops", "pool", "get", "p1"},
		{"ops", "pool", "update", "p1", "--paused"},
		{"ops", "pool", "delete", "p1", "-y"},
		{"ops", "pool", "runners", "p1"},
		{"ops", "pool", "token", "list", "p1"},
		{"ops", "pool", "token", "create", "p1", "--expires-in-seconds", "60"},
		{"ops", "pool", "token", "revoke", "p1", "t1", "-y"},
		{"ops", "pool", "token", "audit", "p1", "t1"},
		{"ops", "concurrency", "reset", "orders", "--apply", "--include-live", "--confirm-workflow", "orders"},
		{"ops", "dead-letter", "list", "run-1"},
		{"ops", "dead-letter", "replay", "run-1", "e1", "--reason", "why", "-y"},
	}
	for _, args := range cases {
		code, _, stderr := runCmd(t, "", append(args, "--api", srv.URL)...)
		if code != exitOK {
			t.Fatalf("%v: code=%d stderr=%s", args, code, stderr)
		}
	}
	if len(seen) < len(cases) {
		t.Fatalf("seen only %d requests: %v", len(seen), seen)
	}
}

func TestOpsStorageValidationAndDestructiveGate(t *testing.T) {
	testEnv(t)
	cases := []struct {
		args []string
		want int
		hint string
	}{
		{[]string{"ops", "supply", "keys"}, exitUsage, "--mysql-dsn"},
		{[]string{"ops", "supply", "reseal", "--mysql-dsn", "dsn"}, exitUsage, "-y"},
		{[]string{"ops", "supply", "reseal", "--dry-run"}, exitUsage, "--mysql-dsn"},
		{[]string{"ops", "audit", "reconcile", "--redis-addr", "a", "--mysql-dsn", "b"}, exitUsage, "-y"},
		{[]string{"ops", "audit", "reconcile", "--dry-run"}, exitUsage, "--mysql-dsn"},
		{[]string{"ops", "state", "diff", "run-1"}, exitUsage, "--mysql-dsn"},
		{[]string{"ops", "dead-letter", "reconcile", "--redis-addr", "a", "--mysql-dsn", "b"}, exitUsage, "-y"},
		{[]string{"ops", "dead-letter", "reconcile", "--dry-run"}, exitUsage, "--mysql-dsn"},
	}
	for _, tc := range cases {
		code, stdout, stderr := runCmd(t, "", tc.args...)
		if code != tc.want {
			t.Fatalf("%v: code=%d stderr=%s", tc.args, code, stderr)
		}
		if tc.hint != "" && !strings.Contains(stderr, tc.hint) {
			t.Fatalf("%v: stderr=%s, want hint %q", tc.args, stderr, tc.hint)
		}
		if stdout != "" {
			t.Fatalf("%v: wrote stdout %q", tc.args, stdout)
		}
	}
}

func TestNodeListAndJSONSchema(t *testing.T) {
	testEnv(t)
	srv := serverWithToken(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/node-types" {
			writeEnvelope(w, 200, map[string]any{
				"param_validation_mode": "warn",
				"node_types": []any{
					map[string]any{"node_type": "xflow.http", "category": "action", "display_name": "HTTP"},
					map[string]any{"node_type": "xflow.if", "category": "control", "display_name": "If"},
				},
			})
			return
		}
		if r.URL.Path == "/v1/node-types/xflow.http" {
			if r.URL.Query().Get("format") == "jsonschema" {
				writeEnvelope(w, 200, map[string]any{
					"type": "object",
					"properties": map[string]any{
						"url":     map[string]any{"type": "string", "description": "Target URL"},
						"retries": map[string]any{"type": "number"},
					},
					"required": []any{"url"},
				})
				return
			}
			writeEnvelope(w, 200, map[string]any{
				"spec": "node-form/v1", "node_type": "xflow.http", "node_version": 1, "kind": "action",
				"fields": []any{
					map[string]any{"name": "url", "type": "string", "required": true, "help": "Target URL"},
					map[string]any{"name": "retries", "type": "number", "default": 0},
				},
			})
			return
		}
		writeErrorEnvelope(w, 404, "not_found", r.URL.Path)
	})
	code, stdout, stderr := runCmd(t, "", "node", "list", "--api", srv.URL, "--query", "http", "--category", "action")
	if code != exitOK {
		t.Fatalf("list code=%d stderr=%s", code, stderr)
	}
	list := mustJSON(t, stdout)
	if fmt.Sprint(list["total"]) != "1" {
		t.Fatalf("list=%v", list)
	}
	code, stdout, stderr = runCmd(t, "", "node", "get", "xflow.http", "--api", srv.URL, "--format", "jsonschema")
	if code != exitOK {
		t.Fatalf("get code=%d stderr=%s", code, stderr)
	}
	schema := mustJSON(t, stdout)
	props, _ := schema["properties"].(map[string]any)
	url, _ := props["url"].(map[string]any)
	if url["type"] != "string" {
		t.Fatalf("schema=%v", schema)
	}
	required, _ := schema["required"].([]any)
	if len(required) != 1 || required[0] != "url" {
		t.Fatalf("required=%v", required)
	}
}

func TestDiffExecutionDetectsDrift(t *testing.T) {
	ns := namespace.Namespace("prod")
	redis := fakeExecutionReader{view: &executionView{Status: types.ExecutionStatusRunning}}
	sql := fakeExecutionReader{view: &executionView{Status: types.ExecutionStatusFailed}}
	result, err := diffExecution(context.Background(), redis, sql, ns, "run-1")
	if err != nil {
		t.Fatal(err)
	}
	if !result.Diverged() || len(result.Differences) != 1 {
		t.Fatalf("result=%v", result)
	}
	if codeOf(exitErrorf(exitStateDrift, "state_drift", "drift")) != exitStateDrift {
		t.Fatal("drift exit code")
	}
}

type fakeExecutionReader struct{ view *executionView }

func (f fakeExecutionReader) readExecution(context.Context, namespace.Namespace, types.ExecutionID) (*executionView, error) {
	return f.view, nil
}

func TestOpsDeadLetterAPIPayload(t *testing.T) {
	testEnv(t)
	var replay map[string]any
	srv := serverWithToken(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			_ = json.NewDecoder(r.Body).Decode(&replay)
			writeEnvelope(w, 200, map[string]any{"outcome": "replayed"})
			return
		}
		writeEnvelope(w, 200, map[string]any{"entries": []any{}, "next_cursor": "c1"})
	})
	if code, _, stderr := runCmd(t, "", "ops", "dead-letter", "list", "run-1", "--api", srv.URL); code != exitOK {
		t.Fatalf("list code=%d stderr=%s", code, stderr)
	}
	if code, _, stderr := runCmd(t, "", "ops", "dead-letter", "replay", "run-1", "e1",
		"--reason", "redeliver", "--idempotency-key", "idem-1", "-y", "--api", srv.URL); code != exitOK {
		t.Fatalf("replay code=%d stderr=%s", code, stderr)
	}
	if replay["entry_id"] != "e1" || replay["request_id"] != "idem-1" || replay["reason"] != "redeliver" {
		t.Fatalf("replay=%v", replay)
	}
}
