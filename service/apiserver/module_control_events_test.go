package apiserver

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/types"
)

func newEventsControlMux(f *fakeControlFacade) http.Handler {
	m := &workflowControlModule{eng: f}
	mux := http.NewServeMux()
	m.RegisterHTTP(mux)
	return mux
}

// TestExecutionEventsStreamsSSEFrames pins the framing: text/event-stream
// headers, id/event/data lines, the Last-Event-ID resume input, and a clean end
// after the terminal execution event.
func TestExecutionEventsStreamsSSEFrames(t *testing.T) {
	f := &fakeControlFacade{
		inspect: engine.ExecutionDetail{ExecutionID: "exec-1", WorkflowID: "wf-1", Status: types.ExecutionStatusRunning},
		streamEvents: []engine.ExecutionStreamEvent{
			{
				ID: "1-0", Type: engine.ExecutionStreamEventNodeClaimed, ExecutionID: "exec-1",
				Node: "start", Status: string(types.NodeStatusRunning), Attempt: 1,
				Timestamp: time.Date(2026, 8, 15, 12, 0, 0, 0, time.UTC),
			},
			{
				ID: "2-0", Type: engine.ExecutionStreamEventExecutionStatus, ExecutionID: "exec-1",
				Status:    string(types.ExecutionStatusSuccess),
				Timestamp: time.Date(2026, 8, 15, 12, 0, 0, 0, time.UTC),
			},
		},
	}
	mux := newEventsControlMux(f)

	req := httptest.NewRequest(http.MethodGet, "/v1/executions/exec-1/events", nil)
	req.Header.Set("Last-Event-ID", "0-0")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Content-Type"); !strings.HasPrefix(got, "text/event-stream") {
		t.Fatalf("Content-Type = %q, want text/event-stream", got)
	}
	if got := rec.Header().Get("Cache-Control"); got != "no-cache" {
		t.Fatalf("Cache-Control = %q, want no-cache", got)
	}
	if got := rec.Header().Get("X-Accel-Buffering"); got != "no" {
		t.Fatalf("X-Accel-Buffering = %q, want no", got)
	}
	if f.lastEventID != "0-0" {
		t.Fatalf("StreamExecutionEvents lastEventID = %q, want 0-0", f.lastEventID)
	}
	body := rec.Body.String()
	for _, want := range []string{
		"id: 1-0\n", "event: node.claimed\n", `"node":"start"`,
		"id: 2-0\n", "event: execution.status\n", `"status":"success"`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("SSE body does not contain %q:\n%s", want, body)
		}
	}
	if !strings.HasSuffix(body, "\n\n") {
		t.Errorf("SSE body does not end with a frame terminator:\n%q", body)
	}
}

// TestExecutionEventsUnknownExecutionIs404 pins the existence check: an
// unknown (or cross-namespace) id never opens an idle stream.
func TestExecutionEventsUnknownExecutionIs404(t *testing.T) {
	f := &fakeControlFacade{inspectErr: engine.ErrExecutionNotFound}
	mux := newEventsControlMux(f)

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/executions/missing/events", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404: %s", rec.Code, rec.Body.String())
	}
}

// TestExecutionEventsStreamingUnsupportedIs501 pins the optional-capability
// answer.
func TestExecutionEventsStreamingUnsupportedIs501(t *testing.T) {
	f := &fakeControlFacade{
		inspect:   engine.ExecutionDetail{ExecutionID: "exec-1", WorkflowID: "wf-1"},
		streamErr: engine.ErrStreamingUnsupported,
	}
	mux := newEventsControlMux(f)

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/executions/exec-1/events", nil))
	if rec.Code != http.StatusNotImplemented {
		t.Fatalf("status = %d, want 501: %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "streaming_unsupported") {
		t.Fatalf("body = %s, want streaming_unsupported", rec.Body.String())
	}
}

// TestExecutionEventsInvalidLastEventIDIs400 pins the stream-id sanitizer so an
// arbitrary value never reaches a backend range query.
func TestExecutionEventsInvalidLastEventIDIs400(t *testing.T) {
	f := &fakeControlFacade{inspect: engine.ExecutionDetail{ExecutionID: "exec-1", WorkflowID: "wf-1"}}
	mux := newEventsControlMux(f)

	req := httptest.NewRequest(http.MethodGet, "/v1/executions/exec-1/events", nil)
	req.Header.Set("Last-Event-ID", "not an id")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400: %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "last_event_id_invalid") {
		t.Fatalf("body = %s, want last_event_id_invalid", rec.Body.String())
	}
}

// TestExecutionEventsLimitIs429 pins the dedicated stream quota (independent of
// the execute inflight pool) and its machine-readable refusal.
func TestExecutionEventsLimitIs429(t *testing.T) {
	f := &fakeControlFacade{inspect: engine.ExecutionDetail{ExecutionID: "exec-1", WorkflowID: "wf-1"}}
	guard := newSSEGuard(SSELimits{MaxPerNamespace: 1, MaxPerReplica: 1})
	ns := string(namespace.FromContext(context.Background()))
	if !guard.acquire(ns) {
		t.Fatal("could not pre-acquire the single stream slot")
	}
	defer guard.release(ns)
	m := &workflowControlModule{eng: f, sse: guard}
	mux := http.NewServeMux()
	m.RegisterHTTP(mux)

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/executions/exec-1/events", nil))
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429: %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "sse_limit_exceeded") {
		t.Fatalf("body = %s, want sse_limit_exceeded", rec.Body.String())
	}
}

// TestExecutionEventsShutdownReleasesStream pins the shutdown broadcast: an
// open keepalive stream exits as soon as the server tells it to, so
// httpSrv.Shutdown never waits out its budget for it.
func TestExecutionEventsShutdownReleasesStream(t *testing.T) {
	hold := make(chan struct{})
	defer close(hold)
	f := &fakeControlFacade{
		inspect:    engine.ExecutionDetail{ExecutionID: "exec-1", WorkflowID: "wf-1"},
		streamHold: hold,
	}
	shutdown := make(chan struct{})
	m := &workflowControlModule{eng: f, shutdownCh: shutdown, sse: newSSEGuard(SSELimits{})}
	mux := http.NewServeMux()
	m.RegisterHTTP(mux)

	done := make(chan struct{})
	go func() {
		defer close(done)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/executions/exec-1/events", nil))
	}()
	close(shutdown)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not exit after the shutdown broadcast")
	}
}
