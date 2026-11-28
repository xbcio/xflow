package xflow

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/types"
)

// TestRemoteStreamExecutionEvents parses SSE frames into typed events and sends
// the Last-Event-ID resume header.
func TestRemoteStreamExecutionEvents(t *testing.T) {
	terminal := engine.ExecutionStreamEvent{
		ID:          "1700000000002-0",
		Type:        engine.ExecutionStreamEventExecutionStatus,
		ExecutionID: "exec-1",
		Status:      string(types.ExecutionStatusSuccess),
		Timestamp:   time.Date(2026, 8, 15, 12, 0, 0, 0, time.UTC),
	}
	f := newRemoteFakeServer(t, func(w http.ResponseWriter, r *http.Request, _ []byte) {
		if r.URL.Path != "/v1/executions/exec-1/events" {
			t.Errorf("path = %q, want the events route", r.URL.Path)
		}
		if got := r.Header.Get("Accept"); got != "text/event-stream" {
			t.Errorf("Accept = %q, want text/event-stream", got)
		}
		if got := r.Header.Get("Last-Event-ID"); got != "1700000000001-0" {
			t.Errorf("Last-Event-ID = %q, want the caller's cursor", got)
		}
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		fmt.Fprint(w, ": keepalive\n\n")
		fmt.Fprint(w, "id: 1700000000001-0\nevent: node.claimed\n")
		fmt.Fprint(w, `data: {"id":"","type":"","execution_id":"exec-1","node":"start","status":"running","attempt":1,"timestamp":"2026-08-15T12:00:00Z"}`+"\n\n")
		fmt.Fprintf(w, "id: %s\nevent: %s\ndata: {\"id\":\"%s\",\"type\":\"%s\",\"execution_id\":\"exec-1\",\"status\":\"success\",\"timestamp\":\"2026-08-15T12:00:00Z\"}\n\n",
			terminal.ID, terminal.Type, terminal.ID, terminal.Type)
		if flusher != nil {
			flusher.Flush()
		}
	})
	r := newRemoteForTest(t, f)

	ch, err := r.StreamExecutionEvents(context.Background(), "exec-1", "1700000000001-0")
	if err != nil {
		t.Fatalf("StreamExecutionEvents() error = %v", err)
	}
	var got []engine.ExecutionStreamEvent
	for event := range ch {
		got = append(got, event)
	}
	if len(got) != 2 {
		t.Fatalf("got %d events, want 2: %+v", len(got), got)
	}
	if got[0].ID != "1700000000001-0" || got[0].Type != engine.ExecutionStreamEventNodeClaimed || got[0].Node != "start" {
		t.Fatalf("first event = %+v, want the node.claimed frame", got[0])
	}
	if !got[1].IsTerminalExecution() {
		t.Fatalf("second event = %+v, want a terminal execution.status event", got[1])
	}
}

// TestRemoteStreamExecutionEventsPropagatesRefusal pins the initial-request
// error path: a 429 stream-limit refusal is a *RemoteError with the server code.
func TestRemoteStreamExecutionEventsPropagatesRefusal(t *testing.T) {
	f := newRemoteFakeServer(t, func(w http.ResponseWriter, _ *http.Request, _ []byte) {
		writeRemoteFail(w, http.StatusTooManyRequests, "sse_limit_exceeded", "too many event stream connections")
	})
	r := newRemoteForTest(t, f)

	ch, err := r.StreamExecutionEvents(context.Background(), "exec-1", "")
	if ch != nil {
		t.Fatalf("channel = %v, want nil", ch)
	}
	remoteErr, ok := err.(*RemoteError)
	if !ok {
		t.Fatalf("error = %T %v, want *RemoteError", err, err)
	}
	if remoteErr.Status != http.StatusTooManyRequests || remoteErr.Code != "sse_limit_exceeded" {
		t.Fatalf("error = %+v, want 429 sse_limit_exceeded", remoteErr)
	}
}

// TestRemoteStreamExecutionEventsRequiresID pins the argument guard.
func TestRemoteStreamExecutionEventsRequiresID(t *testing.T) {
	r, err := NewRemote("http://127.0.0.1:1")
	if err != nil {
		t.Fatalf("NewRemote: %v", err)
	}
	if _, err := r.StreamExecutionEvents(context.Background(), "", ""); err == nil {
		t.Fatal("StreamExecutionEvents(\"\") error = nil, want an argument error")
	}
}
