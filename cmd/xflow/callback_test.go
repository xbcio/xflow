package main

import (
	"encoding/json"
	"io"
	"net/http"
	"testing"
)

func TestRunCallbackCreate(t *testing.T) {
	testEnv(t)
	var gotPath, gotBody string
	srv := serverWithToken(t, func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		raw, _ := io.ReadAll(r.Body)
		gotBody = string(raw)
		writeEnvelope(w, http.StatusCreated, map[string]any{
			"token":        "signed.token",
			"callback_url": "https://api.example.com/v1/callbacks/resume/signed.token",
			"expires_at":   "2026-11-28T13:00:00Z",
			"signal_name":  "approval",
			"node":         "wait_approval",
		})
	})
	t.Setenv("XFLOW_API", srv.URL)
	code, stdout, stderr := runCmd(t, "", "run", "callback", "create", "exec-1",
		"--node", "wait_approval", "--signal", "approval", "--ttl", "30m")
	if code != exitOK {
		t.Fatalf("code = %d, stderr = %s", code, stderr)
	}
	if gotPath != "/v1/executions/exec-1/callbacks" {
		t.Fatalf("path = %q", gotPath)
	}
	var body map[string]any
	if err := json.Unmarshal([]byte(gotBody), &body); err != nil {
		t.Fatalf("body %q: %v", gotBody, err)
	}
	if body["node"] != "wait_approval" || body["signal_name"] != "approval" || body["ttl"] != "30m0s" {
		t.Fatalf("body = %#v", body)
	}
	out := mustJSON(t, stdout)
	if out["token"] != "signed.token" || out["signal_name"] != "approval" {
		t.Fatalf("stdout = %s", stdout)
	}
}

func TestRunCallbackCreateRequiresNode(t *testing.T) {
	testEnv(t)
	code, _, stderr := runCmd(t, "", "run", "callback", "create", "exec-1")
	if code != exitUsage {
		t.Fatalf("code = %d, stderr = %s", code, stderr)
	}
}
