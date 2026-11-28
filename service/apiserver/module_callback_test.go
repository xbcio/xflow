package apiserver

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/types"
)

var testCallbackKey = []byte("test-resume-callback-key-0123456789")

type testResumeNonces struct {
	mu     sync.Mutex
	claims map[string]time.Time
}

func (n *testResumeNonces) ConsumeResumeNonce(_ context.Context, ns namespace.Namespace, nonce string, ttl time.Duration) (bool, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.claims == nil {
		n.claims = map[string]time.Time{}
	}
	key := string(ns) + "/" + nonce
	now := time.Now()
	if expires, ok := n.claims[key]; ok && now.Before(expires) {
		return false, nil
	}
	n.claims[key] = now.Add(ttl)
	return true, nil
}

// callbackHarness wires the mint and consume routes without the authz wrapper,
// so the tests can drive the token lifecycle directly.
type callbackHarness struct {
	eng     *fakeControlFacade
	nonces  *testResumeNonces
	mint    *workflowControlModule
	consume *resumeCallbackModule
}

func newCallbackHarness() *callbackHarness {
	eng := &fakeControlFacade{inspect: engine.ExecutionDetail{
		ExecutionID: "exec-1",
		Status:      types.ExecutionStatusRunning,
		Nodes: []engine.NodeDetail{{
			Name:   "wait_approval",
			Status: types.NodeStatusSuspended,
		}},
	}}
	h := &callbackHarness{eng: eng, nonces: &testResumeNonces{}}
	h.mint = &workflowControlModule{
		eng:               eng,
		resumeCallbackKey: testCallbackKey,
	}
	h.consume = &resumeCallbackModule{
		eng:    eng,
		nonces: h.nonces,
		key:    testCallbackKey,
	}
	return h
}

func (h *callbackHarness) mintToken(t *testing.T, body string) (resumeCallbackResponse, int, string) {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/v1/executions/exec-1/callbacks", strings.NewReader(body))
	req = req.WithContext(namespace.WithNamespace(req.Context(), namespace.Default))
	rec := httptest.NewRecorder()
	h.mint.handleCreateResumeCallback(rec, req, types.ExecutionID("exec-1"))
	if rec.Code != http.StatusCreated {
		return resumeCallbackResponse{}, rec.Code, rec.Body.String()
	}
	var env struct {
		Data resumeCallbackResponse `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("decode mint response %q: %v", rec.Body.String(), err)
	}
	return env.Data, rec.Code, rec.Body.String()
}

func (h *callbackHarness) consumeToken(t *testing.T, token, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/v1/callbacks/resume/"+token, strings.NewReader(body))
	req.SetPathValue("token", token)
	rec := httptest.NewRecorder()
	h.consume.handleResumeCallback(rec, req)
	return rec
}

func TestResumeCallbackRoundTripAndReplay(t *testing.T) {
	h := newCallbackHarness()
	minted, status, raw := h.mintToken(t, `{"node":"wait_approval","signal_name":"approval","ttl":"30m"}`)
	if status != http.StatusCreated {
		t.Fatalf("mint = %d %s", status, raw)
	}
	if minted.Token == "" || minted.CallbackURL == "" || minted.SignalName != "approval" || minted.Node != "wait_approval" {
		t.Fatalf("minted = %+v", minted)
	}

	rec := h.consumeToken(t, minted.Token, `{"approved":true}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("consume = %d %s", rec.Code, rec.Body.String())
	}
	if h.eng.signalName != "approval" {
		t.Fatalf("delivered signal = %q, want approval", h.eng.signalName)
	}
	if h.eng.signalData["approved"] != true {
		t.Fatalf("delivered data = %#v", h.eng.signalData)
	}

	replay := h.consumeToken(t, minted.Token, `{}`)
	if replay.Code != http.StatusConflict || !strings.Contains(replay.Body.String(), "callback_token_used") {
		t.Fatalf("replay = %d %s, want 409 callback_token_used", replay.Code, replay.Body.String())
	}
}

func TestResumeCallbackRejectsTamperedAndExpiredTokens(t *testing.T) {
	h := newCallbackHarness()
	minted, status, raw := h.mintToken(t, `{"node":"wait_approval","signal_name":"approval"}`)
	if status != http.StatusCreated {
		t.Fatalf("mint = %d %s", status, raw)
	}

	tampered := minted.Token[:len(minted.Token)-1] + "x"
	if rec := h.consumeToken(t, tampered, `{}`); rec.Code != http.StatusUnauthorized {
		t.Fatalf("tampered token = %d %s, want 401", rec.Code, rec.Body.String())
	}

	expired, err := signResumeCallbackToken(testCallbackKey, resumeCallbackTokenPayload{
		Namespace: "default", ExecutionID: "exec-1", Node: "wait_approval", Signal: "approval",
		Exp: time.Now().Add(-time.Minute).Unix(), Nonce: "expired-nonce",
	})
	if err != nil {
		t.Fatal(err)
	}
	if rec := h.consumeToken(t, expired, `{}`); rec.Code != http.StatusGone {
		t.Fatalf("expired token = %d %s, want 410", rec.Code, rec.Body.String())
	}
}

func TestResumeCallbackUnsupportedWithoutKey(t *testing.T) {
	h := newCallbackHarness()
	h.mint.resumeCallbackKey = nil
	h.consume.key = nil
	_, status, body := h.mintToken(t, `{"node":"wait_approval","signal_name":"approval"}`)
	if status != http.StatusNotImplemented || !strings.Contains(body, "resume_callback_unsupported") {
		t.Fatalf("mint without key = %d %s, want 501", status, body)
	}
	rec := h.consumeToken(t, "x.y", `{}`)
	if rec.Code != http.StatusNotImplemented || !strings.Contains(rec.Body.String(), "resume_callback_unsupported") {
		t.Fatalf("consume without key = %d %s, want 501", rec.Code, rec.Body.String())
	}
}

// TestResumeCallbackRateLimited is the behavioral proof the admission route
// table names: the public consume route is charged to the webhook class after
// a valid signature, and an exhausted budget answers 429.
func TestResumeCallbackRateLimited(t *testing.T) {
	h := newCallbackHarness()
	minted, _, _ := h.mintToken(t, `{"node":"wait_approval","signal_name":"approval"}`)
	h.consume.admission = &apiAdmission{limiter: denyRate{}}
	rec := h.consumeToken(t, minted.Token, `{}`)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("consume with exhausted rate = %d %s, want 429", rec.Code, rec.Body.String())
	}
}

type denyRate struct{}

func (denyRate) allow(context.Context, string) (bool, time.Duration) { return false, time.Second }
