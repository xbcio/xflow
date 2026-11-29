package main

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
)

func TestRunWatchStreamsJSONLAndStopsAtTerminal(t *testing.T) {
	testEnv(t)
	var sawLastEventID string
	srv := serverWithToken(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/executions/run-1/events" {
			t.Errorf("path = %q, want the events route", r.URL.Path)
		}
		sawLastEventID = r.Header.Get("Last-Event-ID")
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, "id: 1-0\nevent: node.claimed\ndata: {\"id\":\"1-0\",\"type\":\"node.claimed\",\"execution_id\":\"run-1\",\"node\":\"start\",\"status\":\"running\",\"attempt\":1,\"timestamp\":\"2026-08-15T12:00:00Z\"}\n\n")
		fmt.Fprint(w, "id: 2-0\nevent: execution.status\ndata: {\"id\":\"2-0\",\"type\":\"execution.status\",\"execution_id\":\"run-1\",\"status\":\"success\",\"timestamp\":\"2026-08-15T12:00:01Z\"}\n\n")
	})

	code, stdout, stderr := runCmd(t, "", "run", "watch", "run-1", "--api", srv.URL, "-o", "jsonl", "--last-event-id", "0-0")
	if code != exitOK {
		t.Fatalf("watch code=%d stderr=%s", code, stderr)
	}
	if sawLastEventID != "0-0" {
		t.Fatalf("Last-Event-ID = %q, want 0-0", sawLastEventID)
	}
	lines := strings.Split(strings.TrimSpace(stdout), "\n")
	if len(lines) != 2 {
		t.Fatalf("stdout has %d lines, want 2:\n%s", len(lines), stdout)
	}
	first := mustJSON(t, lines[0])
	if first["type"] != "node.claimed" || first["node"] != "start" {
		t.Fatalf("first event = %v", first)
	}
	second := mustJSON(t, lines[1])
	if second["type"] != "execution.status" || second["status"] != "success" {
		t.Fatalf("second event = %v", second)
	}
}

func TestRunWatchRejectsNonJSONLOutput(t *testing.T) {
	testEnv(t)
	code, stdout, stderr := runCmd(t, "", "run", "watch", "run-1", "--api", "http://127.0.0.1:1", "-o", "json")
	if code != exitUsage {
		t.Fatalf("code = %d, want %d (usage); stderr=%s", code, exitUsage, stderr)
	}
	if stdout != "" {
		t.Fatalf("stdout = %q, want empty", stdout)
	}
	if !strings.Contains(stderr, "jsonl") {
		t.Fatalf("stderr = %s, want a jsonl hint", stderr)
	}
}

func TestRunWatchStreamEndingWithoutTerminalIsInterrupted(t *testing.T) {
	testEnv(t)
	srv := serverWithToken(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, "id: 7-0\nevent: node.claimed\ndata: {\"id\":\"7-0\",\"type\":\"node.claimed\",\"execution_id\":\"run-1\",\"node\":\"start\",\"status\":\"running\",\"attempt\":1,\"timestamp\":\"2026-08-15T12:00:00Z\"}\n\n")
	})
	code, _, stderr := runCmd(t, "", "run", "watch", "run-1", "--api", srv.URL, "-o", "jsonl")
	if code != exitServer {
		t.Fatalf("code=%d, want %d; stderr=%s", code, exitServer, stderr)
	}
	env := mustJSON(t, strings.TrimSpace(stderr))
	if env["code"] != "stream_interrupted" || env["retryable"] != true {
		t.Fatalf("stderr=%s", stderr)
	}
	details, _ := env["details"].(map[string]any)
	if details["last_event_id"] != "7-0" {
		t.Fatalf("details=%v, want last_event_id 7-0", details)
	}
}
