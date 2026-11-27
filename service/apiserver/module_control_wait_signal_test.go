package apiserver

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/xbcio/xflow/backend/providers/local"
	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/service/control"
	"github.com/xbcio/xflow/types"
)

func TestParseShortWait(t *testing.T) {
	cases := []struct {
		name    string
		query   string
		want    time.Duration
		present bool
		ok      bool
	}{
		{name: "absent", query: "", present: false, ok: true},
		{name: "valid", query: "?wait=1500ms", want: 1500 * time.Millisecond, present: true, ok: true},
		{name: "cap boundary", query: "?wait=60s", want: 60 * time.Second, present: true, ok: true},
		{name: "over cap", query: "?wait=61s", ok: false},
		{name: "negative", query: "?wait=-1s", ok: false},
		{name: "zero", query: "?wait=0s", ok: false},
		{name: "garbage", query: "?wait=soon", ok: false},
		{name: "empty", query: "?wait=", ok: false},
		{name: "repeated", query: "?wait=1s&wait=2s", ok: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodPost, "/v1/workflows/wf-1/execute"+tc.query, nil)
			if err != nil {
				t.Fatal(err)
			}
			rec := newResponseRecorder()
			got, present, ok := parseShortWait(rec, req)
			if ok != tc.ok || present != tc.present || got != tc.want {
				t.Fatalf("parseShortWait(%q) = (%v, %v, %v), want (%v, %v, %v)",
					tc.query, got, present, ok, tc.want, tc.present, tc.ok)
			}
			if !ok && rec.status != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400", rec.status)
			}
		})
	}
}

// responseRecorder is the minimal writer parseShortWait needs.
type responseRecorder struct {
	header http.Header
	status int
	body   []byte
}

func newResponseRecorder() *responseRecorder { return &responseRecorder{header: make(http.Header)} }

func (r *responseRecorder) Header() http.Header { return r.header }

func (r *responseRecorder) WriteHeader(code int) {
	if r.status == 0 {
		r.status = code
	}
}

func (r *responseRecorder) Write(b []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	r.body = append(r.body, b...)
	return len(b), nil
}

func registeredWorkflowMux(t *testing.T, f *fakeControlFacade) http.Handler {
	t.Helper()
	backend := local.New()
	registerSeedWorkflow(t, backend)
	cp, err := control.NewControlPlane(control.Config{Backend: backend})
	if err != nil {
		t.Fatalf("NewControlPlane: %v", err)
	}
	m := &workflowControlModule{cp: cp, eng: f}
	mux := http.NewServeMux()
	m.RegisterHTTP(mux)
	return mux
}

// TestExecuteByIDShortWaitReturnsSuspendedDetail pins the ?wait= terminal
// condition: a run that suspends on a signal/approval answers 200 immediately
// with the execution detail, not a 202 timeout.
func TestExecuteByIDShortWaitReturnsSuspendedDetail(t *testing.T) {
	f := &fakeControlFacade{
		submitID: "exec-wait",
		inspect: engine.ExecutionDetail{
			ExecutionID: "exec-wait",
			Status:      types.ExecutionStatusRunning,
			Nodes:       []engine.NodeDetail{{Name: "approve", Status: types.NodeStatusSuspended}},
		},
	}
	mux := registeredWorkflowMux(t, f)

	resp := doJSON(t, mux, http.MethodPost, "/v1/workflows/wf-1/execute?wait=1s", executeRegisteredRequest{})
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	var detail engine.ExecutionDetail
	env := decodeEnvelope(t, resp, &detail)
	if !env.Success || detail.ExecutionID != "exec-wait" {
		t.Fatalf("envelope = %+v detail = %+v, want the execution detail", env, detail)
	}
	if len(detail.Nodes) != 1 || detail.Nodes[0].Status != types.NodeStatusSuspended {
		t.Fatalf("nodes = %+v, want the suspended node", detail.Nodes)
	}
}

func TestExecuteByIDShortWaitExpiresTo202(t *testing.T) {
	f := &fakeControlFacade{
		submitID: "exec-wait-timeout",
		inspect: engine.ExecutionDetail{
			ExecutionID: "exec-wait-timeout",
			Status:      types.ExecutionStatusRunning,
		},
	}
	mux := registeredWorkflowMux(t, f)

	start := time.Now()
	resp := doJSON(t, mux, http.MethodPost, "/v1/workflows/wf-1/execute?wait=50ms", executeRegisteredRequest{})
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", resp.StatusCode)
	}
	var out waitTimeoutResponse
	decodeEnvelope(t, resp, &out)
	if !out.TimedOut || out.ExecutionID != "exec-wait-timeout" {
		t.Fatalf("timeout body = %+v, want timed_out for exec-wait-timeout", out)
	}
	if elapsed := time.Since(start); elapsed < 40*time.Millisecond {
		t.Fatalf("returned after %v, want the wait window to elapse", elapsed)
	}
}

func TestExecuteByIDRejectsInvalidWaitBeforeSubmitting(t *testing.T) {
	f := &fakeControlFacade{submitID: "must-not-submit"}
	mux := newControlMux(f)
	resp := doJSON(t, mux, http.MethodPost, "/v1/workflows/wf-1/execute?wait=nope", executeRegisteredRequest{})
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", resp.StatusCode)
	}
	if env := decodeEnvelope(t, resp, nil); env.Code != "wait_invalid" {
		t.Fatalf("code = %q, want wait_invalid", env.Code)
	}
}

func TestWaitUntilSuspendedReturnsOnSuspendedNode(t *testing.T) {
	f := &fakeControlFacade{inspect: engine.ExecutionDetail{
		ExecutionID: "exec-1",
		Status:      types.ExecutionStatusRunning,
		Nodes:       []engine.NodeDetail{{Name: "approve", Status: types.NodeStatusSuspended}},
	}}
	mux := newControlMux(f)
	resp := doJSON(t, mux, http.MethodGet, "/v1/executions/exec-1/wait?timeout=1s&until=suspended", nil)
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	var detail engine.ExecutionDetail
	decodeEnvelope(t, resp, &detail)
	if detail.ExecutionID != "exec-1" || detail.Nodes[0].Status != types.NodeStatusSuspended {
		t.Fatalf("detail = %+v, want the suspended node", detail)
	}
}

func TestWaitUntilInvalidIs400(t *testing.T) {
	mux := newControlMux(&fakeControlFacade{})
	resp := doJSON(t, mux, http.MethodGet, "/v1/executions/exec-1/wait?until=soon", nil)
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", resp.StatusCode)
	}
	if env := decodeEnvelope(t, resp, nil); env.Code != "wait_until_invalid" {
		t.Fatalf("code = %q, want wait_until_invalid", env.Code)
	}
}

// signalIdemFacade adds the outcome-reporting signal capability and captures the
// idempotency key the handler put in the context.
type signalIdemFacade struct {
	*fakeControlFacade
	key      string
	delivery engine.SignalDelivery
	err      error
}

func (f *signalIdemFacade) DeliverSignalResult(ctx context.Context, _ types.ExecutionID, _ string, _ map[string]any) (engine.SignalDelivery, error) {
	f.key = engine.SignalIdempotencyKeyFromContext(ctx)
	return f.delivery, f.err
}

func TestSignalRoutePropagatesIdempotencyKey(t *testing.T) {
	f := &signalIdemFacade{
		fakeControlFacade: &fakeControlFacade{},
		delivery:          engine.SignalDelivery{Outcome: engine.SignalOutcomeBuffered},
	}
	m := &workflowControlModule{eng: f}
	mux := http.NewServeMux()
	m.RegisterHTTP(mux)

	body := signalRequest{Name: "approve", Data: map[string]any{"by": "alice"}}
	req, err := http.NewRequest(http.MethodPost, "/v1/executions/exec-1/signals", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Idempotency-Key", "sig-key-1")
	req.Header.Set("Content-Type", "application/json")
	writeJSONBody(t, req, body)
	rec := newResponseRecorder()
	mux.ServeHTTP(rec, req)

	if rec.status != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.status)
	}
	if f.key != "sig-key-1" {
		t.Fatalf("engine saw idempotency key %q, want sig-key-1", f.key)
	}
}

func TestSignalRouteDuplicateAndConflictMapping(t *testing.T) {
	t.Run("duplicate", func(t *testing.T) {
		f := &signalIdemFacade{
			fakeControlFacade: &fakeControlFacade{},
			delivery:          engine.SignalDelivery{Outcome: engine.SignalOutcomeBuffered, Duplicate: true},
		}
		m := &workflowControlModule{eng: f}
		mux := http.NewServeMux()
		m.RegisterHTTP(mux)
		req, _ := http.NewRequest(http.MethodPost, "/v1/executions/exec-1/signals", nil)
		req.Header.Set("Content-Type", "application/json")
		writeJSONBody(t, req, signalRequest{Name: "approve"})
		rec := newResponseRecorder()
		mux.ServeHTTP(rec, req)
		if rec.status != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.status)
		}
		var out signalResponse
		decodeRecorderEnvelope(t, rec, &out)
		if !out.Duplicate || out.Outcome != string(engine.SignalOutcomeBuffered) {
			t.Fatalf("response = %+v, want cached buffered duplicate", out)
		}
	})
	t.Run("conflict", func(t *testing.T) {
		f := &signalIdemFacade{
			fakeControlFacade: &fakeControlFacade{},
			err:               engine.ErrSignalIdempotencyConflict,
		}
		m := &workflowControlModule{eng: f}
		mux := http.NewServeMux()
		m.RegisterHTTP(mux)
		req, _ := http.NewRequest(http.MethodPost, "/v1/executions/exec-1/signals", nil)
		req.Header.Set("Content-Type", "application/json")
		writeJSONBody(t, req, signalRequest{Name: "approve"})
		rec := newResponseRecorder()
		mux.ServeHTTP(rec, req)
		if rec.status != http.StatusConflict {
			t.Fatalf("status = %d, want 409", rec.status)
		}
		var env struct {
			Code string `json:"code"`
		}
		if err := json.Unmarshal(rec.body, &env); err != nil {
			t.Fatalf("decode error envelope: %v", err)
		}
		if env.Code != "idempotency_key_conflict" {
			t.Fatalf("code = %q, want idempotency_key_conflict", env.Code)
		}
	})
}

func TestSignalIdempotencyUnsupportedMapsTo503(t *testing.T) {
	f := &signalIdemFacade{fakeControlFacade: &fakeControlFacade{}, err: engine.ErrIdempotencyUnsupported}
	m := &workflowControlModule{eng: f}
	mux := http.NewServeMux()
	m.RegisterHTTP(mux)
	req, _ := http.NewRequest(http.MethodPost, "/v1/executions/exec-1/signals", nil)
	req.Header.Set("Content-Type", "application/json")
	writeJSONBody(t, req, signalRequest{Name: "approve"})
	rec := newResponseRecorder()
	mux.ServeHTTP(rec, req)
	if rec.status != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.status)
	}
	var env struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal(rec.body, &env); err != nil {
		t.Fatalf("decode error envelope: %v", err)
	}
	if env.Code != "idempotency_unsupported" {
		t.Fatalf("code = %q, want idempotency_unsupported", env.Code)
	}
}

// writeJSONBody mirrors doJSON for tests that need a responseRecorder.
func writeJSONBody(t *testing.T, req *http.Request, body any) {
	t.Helper()
	data, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	req.Body = io.NopCloser(bytes.NewReader(data))
	req.ContentLength = int64(len(data))
}

func decodeRecorderEnvelope(t *testing.T, rec *responseRecorder, out any) {
	t.Helper()
	var env struct {
		Success bool            `json:"success"`
		Code    string          `json:"code"`
		Data    json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(rec.body, &env); err != nil {
		t.Fatalf("decode envelope: %v", err)
	}
	if !env.Success {
		t.Fatalf("envelope success = false: %s", rec.body)
	}
	if out != nil && len(env.Data) > 0 {
		if err := json.Unmarshal(env.Data, out); err != nil {
			t.Fatalf("decode data: %v", err)
		}
	}
}
