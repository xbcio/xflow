package apiserver

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/service/control"
	"github.com/xbcio/xflow/types"
)

const (
	// minResumeCallbackKeyBytes is the floor for an HMAC key. A shorter key is
	// treated exactly like an absent one: the feature answers 501 rather than
	// signing with a secret too weak to protect a bearer-like token.
	minResumeCallbackKeyBytes = 16
	// defaultResumeCallbackTTL and maxResumeCallbackTTL bound one mint. The
	// ceiling keeps a callback from outliving the execution retention it is
	// meant to resume.
	defaultResumeCallbackTTL = time.Hour
	maxResumeCallbackTTL     = 7 * 24 * time.Hour
	// resumeCallbackBodyLimit is the public consume route's body cap (1 MiB).
	resumeCallbackBodyLimit = int64(1 << 20)
	// resumeCallbackTokenLimit bounds the parsed payload before JSON decoding.
	resumeCallbackTokenLimit = 8 << 10
)

var (
	errResumeCallbackTokenInvalid = errors.New("resume callback token is invalid")
	errResumeCallbackTokenExpired = errors.New("resume callback token has expired")
	errResumeCallbackSignalNeeded = errors.New("callback signal name is required")
	errResumeCallbackTarget       = errors.New("callback node is not a waiting node")
)

// resumeCallbackTokenPayload is the signed payload of a one-time callback. The
// JSON names are the wire contract; exp is Unix seconds (UTC).
type resumeCallbackTokenPayload struct {
	Namespace   string `json:"ns"`
	ExecutionID string `json:"execution_id"`
	Node        string `json:"node"`
	Signal      string `json:"signal"`
	Exp         int64  `json:"exp"`
	Nonce       string `json:"nonce"`
}

// resumeCallbackModule serves the public one-time consume route. It is mounted
// outside the authz wrapper because the signed token is its authentication:
// the token binds namespace, execution, node, signal, expiry and a nonce, and
// the nonce is claimed atomically so a replay cannot deliver twice.
type resumeCallbackModule struct {
	cp        *control.ControlPlane
	eng       control.EngineFacade
	nonces    engine.ResumeNonceStore
	key       []byte
	admission *apiAdmission
	log       engine.Logger
}

func newResumeCallbackModule(cp *control.ControlPlane) *resumeCallbackModule {
	m := &resumeCallbackModule{cp: cp}
	if cp != nil {
		m.eng = cp.Engine()
		if provider := cp.Backend(); provider != nil {
			if state := provider.State(); state != nil {
				m.nonces, _ = state.(engine.ResumeNonceStore)
			}
		}
	}
	return m
}

func (m *resumeCallbackModule) Name() string { return "resume-callback" }

func (m *resumeCallbackModule) RegisterHTTP(mux *http.ServeMux) {
	mux.HandleFunc("POST "+PathResumeCallback, m.admission.guard(routeClassWebhook, writeServerOverloaded, m.handleResumeCallback))
}

// handleResumeCallback verifies, expires and consumes a signed token, then
// delivers its signal. The token, its nonce and its signature never reach a log
// line, an error message or the response body.
func (m *resumeCallbackModule) handleResumeCallback(w http.ResponseWriter, r *http.Request) {
	if len(m.key) < minResumeCallbackKeyBytes || m.nonces == nil || m.eng == nil {
		writeFail(w, r, http.StatusNotImplemented, "resume_callback_unsupported",
			"resume callbacks are not supported on this server")
		return
	}
	token := r.PathValue("token")
	payload, err := verifyResumeCallbackToken(m.key, token, time.Now())
	if err != nil {
		switch {
		case errors.Is(err, errResumeCallbackTokenExpired):
			writeFail(w, r, http.StatusGone, "callback_token_expired", "callback token has expired")
		default:
			writeFail(w, r, http.StatusUnauthorized, "callback_token_invalid", "callback token is invalid")
		}
		return
	}

	// Charge the rate only to a cryptographically valid token: an unsigned
	// flood is the inflight guard's to shed, and charging before verification
	// would let a prober spend a legitimate execution's budget.
	if ok, retry := m.admission.allowRate(r.Context(), routeClassWebhook,
		"callback:"+payload.Namespace+"/"+payload.ExecutionID); !ok {
		writeRateLimited(w, r, retry)
		return
	}

	ttl := time.Until(time.Unix(payload.Exp, 0))
	if ttl < time.Second {
		ttl = time.Second
	}
	firstUse, err := m.nonces.ConsumeResumeNonce(r.Context(), namespace.Namespace(payload.Namespace), payload.Nonce, ttl)
	if err != nil {
		m.logError("resume_callback_nonce_failed", "execution_id", payload.ExecutionID)
		writeFail(w, r, http.StatusInternalServerError, "internal_error", "internal server error")
		return
	}
	if !firstUse {
		writeFail(w, r, http.StatusConflict, "callback_token_used", "callback token has already been used")
		return
	}

	data, ok := readResumeCallbackBody(w, r)
	if !ok {
		return
	}
	ctx := namespace.WithNamespace(r.Context(), namespace.Namespace(payload.Namespace))
	ctx = engine.WithSignalIdempotencyKey(ctx, "callback:"+payload.Nonce)
	if err := m.eng.DeliverSignal(ctx, types.ExecutionID(payload.ExecutionID), payload.Signal, data); err != nil {
		m.logError("resume_callback_delivery_failed",
			"execution_id", payload.ExecutionID, "node", payload.Node)
		writeExecEngineFail(w, r, err)
		return
	}
	writeData(w, r, http.StatusOK, resumeCallbackDeliveryResponse{
		ExecutionID: payload.ExecutionID,
		SignalName:  payload.Signal,
		Status:      "delivered",
	})
}

type resumeCallbackDeliveryResponse struct {
	ExecutionID string `json:"execution_id"`
	SignalName  string `json:"signal_name"`
	Status      string `json:"status"`
}

// readResumeCallbackBody reads an optional JSON object under 1 MiB. An empty
// body is an empty payload, not an error: a callback URL can be opened by a
// browser or a bare HTTP client.
func readResumeCallbackBody(w http.ResponseWriter, r *http.Request) (map[string]any, bool) {
	if r.Body == nil {
		return map[string]any{}, true
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, resumeCallbackBodyLimit+1))
	_ = r.Body.Close()
	if err != nil {
		writeFail(w, r, http.StatusBadRequest, "callback_payload_invalid", "callback payload is invalid")
		return nil, false
	}
	if int64(len(raw)) > resumeCallbackBodyLimit {
		writeFail(w, r, http.StatusRequestEntityTooLarge, "request_too_large", "request body too large")
		return nil, false
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		return map[string]any{}, true
	}
	var data map[string]any
	if err := json.Unmarshal(raw, &data); err != nil {
		writeFail(w, r, http.StatusBadRequest, "callback_payload_invalid", "callback payload is invalid")
		return nil, false
	}
	if data == nil {
		data = map[string]any{}
	}
	return data, true
}

// signResumeCallbackToken renders base64url(payload).base64url(HMAC-SHA256).
func signResumeCallbackToken(key []byte, payload resumeCallbackTokenPayload) (string, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("marshal callback token: %w", err)
	}
	mac := hmac.New(sha256.New, key)
	mac.Write(raw)
	return base64.RawURLEncoding.EncodeToString(raw) + "." +
		base64.RawURLEncoding.EncodeToString(mac.Sum(nil)), nil
}

// verifyResumeCallbackToken verifies the signature before decoding the payload,
// then checks expiry. Every malformed shape is the same invalid error; only a
// validly signed token whose exp has passed reports expired, so a prober cannot
// learn anything from the difference.
func verifyResumeCallbackToken(key []byte, token string, now time.Time) (resumeCallbackTokenPayload, error) {
	rawPart, sigPart, ok := strings.Cut(token, ".")
	if !ok || rawPart == "" || sigPart == "" || strings.Contains(sigPart, ".") {
		return resumeCallbackTokenPayload{}, errResumeCallbackTokenInvalid
	}
	raw, err := base64.RawURLEncoding.DecodeString(rawPart)
	if err != nil || len(raw) == 0 || len(raw) > resumeCallbackTokenLimit {
		return resumeCallbackTokenPayload{}, errResumeCallbackTokenInvalid
	}
	sig, err := base64.RawURLEncoding.DecodeString(sigPart)
	if err != nil || len(sig) != sha256.Size {
		return resumeCallbackTokenPayload{}, errResumeCallbackTokenInvalid
	}
	mac := hmac.New(sha256.New, key)
	mac.Write(raw)
	if !hmac.Equal(sig, mac.Sum(nil)) {
		return resumeCallbackTokenPayload{}, errResumeCallbackTokenInvalid
	}
	var payload resumeCallbackTokenPayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		return resumeCallbackTokenPayload{}, errResumeCallbackTokenInvalid
	}
	if payload.Namespace == "" || payload.ExecutionID == "" || payload.Node == "" ||
		payload.Signal == "" || payload.Exp <= 0 || payload.Nonce == "" {
		return resumeCallbackTokenPayload{}, errResumeCallbackTokenInvalid
	}
	if now.Unix() >= payload.Exp {
		return resumeCallbackTokenPayload{}, errResumeCallbackTokenExpired
	}
	return payload, nil
}

// newResumeCallbackNonce mints a 128-bit URL-safe nonce.
func newResumeCallbackNonce() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b[:]), nil
}

// callbackTTL accepts the three wire forms the API advertises: a Go duration
// string ("1h"), a JSON number of seconds, or an omitted value.
type callbackTTL time.Duration

func (d *callbackTTL) UnmarshalJSON(raw []byte) error {
	text := strings.TrimSpace(string(raw))
	if text == "null" || text == "" {
		*d = 0
		return nil
	}
	if strings.HasPrefix(text, `"`) {
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return fmt.Errorf("ttl must be a duration string or seconds")
		}
		parsed, err := time.ParseDuration(s)
		if err != nil {
			return fmt.Errorf("ttl must be a duration string or seconds")
		}
		*d = callbackTTL(parsed)
		return nil
	}
	var seconds float64
	if err := json.Unmarshal(raw, &seconds); err != nil {
		return fmt.Errorf("ttl must be a duration string or seconds")
	}
	*d = callbackTTL(seconds * float64(time.Second))
	return nil
}

type resumeCallbackRequest struct {
	Node       string      `json:"node"`
	SignalName string      `json:"signal_name,omitempty"`
	TTL        callbackTTL `json:"ttl,omitempty"`
}

type resumeCallbackResponse struct {
	Token       string    `json:"token"`
	CallbackURL string    `json:"callback_url"`
	ExpiresAt   time.Time `json:"expires_at"`
	SignalName  string    `json:"signal_name"`
	Node        string    `json:"node"`
}

// handleCreateResumeCallback mints a signed, one-time resume callback URL for
// one waiting node. The token is a bearer-like credential: it is returned once
// and never logged.
func (m *workflowControlModule) handleCreateResumeCallback(w http.ResponseWriter, r *http.Request, id types.ExecutionID) {
	if !m.restrictExecution(w, r, id) {
		return
	}
	if len(m.resumeCallbackKey) < minResumeCallbackKeyBytes {
		writeFail(w, r, http.StatusNotImplemented, "resume_callback_unsupported",
			"resume callbacks are not supported on this server")
		return
	}
	var req resumeCallbackRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	if req.Node == "" {
		writeFail(w, r, http.StatusBadRequest, "callback_node_required", "node is required")
		return
	}
	ttl := time.Duration(req.TTL)
	if ttl == 0 {
		ttl = defaultResumeCallbackTTL
	}
	if ttl <= 0 || ttl > maxResumeCallbackTTL {
		writeFail(w, r, http.StatusBadRequest, "callback_ttl_invalid",
			"ttl must be positive and at most 168h")
		return
	}
	signalName, err := m.resolveResumeCallbackSignal(r.Context(), id, req.Node, req.SignalName)
	if err != nil {
		switch {
		case errors.Is(err, errResumeCallbackSignalNeeded):
			writeFail(w, r, http.StatusBadRequest, "callback_signal_required",
				"signal_name is required: the waiting node does not resolve to exactly one signal")
		default:
			writeFail(w, r, http.StatusBadRequest, "callback_target_invalid",
				"node is not a waiting node of this execution")
		}
		return
	}
	nonce, err := newResumeCallbackNonce()
	if err != nil {
		writeFail(w, r, http.StatusInternalServerError, "internal_error", "internal server error")
		return
	}
	expiresAt := time.Now().Add(ttl).UTC().Truncate(time.Second)
	ns := namespace.FromContext(r.Context())
	if ns == "" {
		ns = namespace.Default
	}
	payload := resumeCallbackTokenPayload{
		Namespace:   string(ns),
		ExecutionID: string(id),
		Node:        req.Node,
		Signal:      signalName,
		Exp:         expiresAt.Unix(),
		Nonce:       nonce,
	}
	token, err := signResumeCallbackToken(m.resumeCallbackKey, payload)
	if err != nil {
		writeFail(w, r, http.StatusInternalServerError, "internal_error", "internal server error")
		return
	}
	writeData(w, r, http.StatusCreated, resumeCallbackResponse{
		Token:       token,
		CallbackURL: m.callbackBaseURL(r) + strings.Replace(PathResumeCallback, "{token}", url.PathEscape(token), 1),
		ExpiresAt:   expiresAt,
		SignalName:  signalName,
		Node:        req.Node,
	})
}

// resolveResumeCallbackSignal validates the target node and resolves the signal
// it is waiting on. An explicit signal is used as given after the node is
// confirmed to exist; otherwise the node must be Suspended and the compiled
// graph must name exactly one signal.
func (m *workflowControlModule) resolveResumeCallbackSignal(ctx context.Context, id types.ExecutionID, node, explicit string) (string, error) {
	detail, err := m.eng.Inspect(ctx, id)
	if err != nil {
		return "", err
	}
	var target *engine.NodeDetail
	for i := range detail.Nodes {
		if detail.Nodes[i].Name == node {
			target = &detail.Nodes[i]
			break
		}
	}
	if target == nil {
		return "", errResumeCallbackTarget
	}
	if explicit != "" {
		return explicit, nil
	}
	if target.Status != types.NodeStatusSuspended {
		return "", errResumeCallbackTarget
	}
	if m.cp == nil || detail.WorkflowID == "" {
		return "", errResumeCallbackSignalNeeded
	}
	registry := m.cp.WorkflowRegistry()
	if registry == nil {
		return "", errResumeCallbackSignalNeeded
	}
	rec, err := registry.GetWorkflow(ctx, detail.WorkflowID)
	if err != nil || rec.Graph == nil {
		return "", errResumeCallbackSignalNeeded
	}
	idx, ok := rec.Graph.NodeIndex(node)
	if !ok {
		return "", errResumeCallbackTarget
	}
	params := rec.Graph.NodeAt(idx).Parameters
	name, _ := params["signal_name"].(string)
	if name != "" && !strings.Contains(name, "{{") {
		return name, nil
	}
	if raw, ok := params["signals"]; ok {
		if list, ok := raw.([]any); ok && len(list) == 1 {
			if only, ok := list[0].(string); ok && only != "" && !strings.Contains(only, "{{") {
				return only, nil
			}
		}
	}
	return "", errResumeCallbackSignalNeeded
}

// callbackBaseURL returns the configured public base, or one derived from the
// mint request. The derived form is only as trustworthy as the Host header,
// which is why the response is authenticated and operators can pin the value.
func (m *workflowControlModule) callbackBaseURL(r *http.Request) string {
	if base := strings.TrimRight(strings.TrimSpace(m.publicBaseURL), "/"); base != "" {
		return base
	}
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	return scheme + "://" + r.Host
}

func (m *resumeCallbackModule) logError(msg string, args ...any) {
	if m.log == nil {
		return
	}
	m.log.Error(msg, args...)
}
