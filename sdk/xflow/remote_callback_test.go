package xflow

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/xbcio/xflow/types"
)

func TestRemoteCreateResumeCallback(t *testing.T) {
	fake := newRemoteFakeServer(t, func(w http.ResponseWriter, _ *http.Request, _ []byte) {
		writeRemoteOK(t, w, http.StatusCreated, map[string]any{
			"token":        "signed.token",
			"callback_url": "https://api.example.com/v1/callbacks/resume/signed.token",
			"expires_at":   "2026-11-28T13:00:00Z",
			"signal_name":  "approval",
			"node":         "wait",
		})
	})
	remote := newRemoteForTest(t, fake)
	got, err := remote.CreateResumeCallback(context.Background(), types.ExecutionID("exec-1"), "wait", "approval", time.Hour)
	if err != nil {
		t.Fatalf("CreateResumeCallback() error = %v", err)
	}
	if got.Token != "signed.token" || got.SignalName != "approval" || got.Node != "wait" {
		t.Fatalf("CreateResumeCallback() = %+v", got)
	}
	if got.CallbackURL == "" || !got.ExpiresAt.Equal(time.Date(2026, 11, 28, 13, 0, 0, 0, time.UTC)) {
		t.Fatalf("CreateResumeCallback() = %+v, want url and expiry", got)
	}

	calls := fake.calls()
	if len(calls) != 1 {
		t.Fatalf("calls = %d, want 1", len(calls))
	}
	if calls[0].method != http.MethodPost || calls[0].path != "/v1/executions/exec-1/callbacks" {
		t.Fatalf("request = %s %s", calls[0].method, calls[0].path)
	}
	var body map[string]any
	if err := json.Unmarshal(calls[0].body, &body); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	if body["node"] != "wait" || body["signal_name"] != "approval" || body["ttl"] != "1h0m0s" {
		t.Fatalf("body = %#v", body)
	}
}

func TestRemoteCreateResumeCallbackRequiresIdentifiers(t *testing.T) {
	fake := newRemoteFakeServer(t, func(http.ResponseWriter, *http.Request, []byte) {})
	remote := newRemoteForTest(t, fake)
	if _, err := remote.CreateResumeCallback(context.Background(), "", "wait", "", 0); err == nil {
		t.Fatal("an empty execution id must be refused")
	}
	if _, err := remote.CreateResumeCallback(context.Background(), "exec-1", "", "", 0); err == nil {
		t.Fatal("an empty node must be refused")
	}
	if fake.callCount() != 0 {
		t.Fatal("an invalid request reached the server")
	}
}
