package xflow

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/xbcio/xflow/backend"
	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/engine/graph"
	"github.com/xbcio/xflow/store"
	"github.com/xbcio/xflow/types"
)

// DefaultRemoteRequestTimeout bounds one ordinary request the Remote makes
// (registration, submission, control, reads). It is deliberately not an
// http.Client.Timeout: the wait route is a hold, and a client-wide timeout
// would cut every hold short of the server's own.
const DefaultRemoteRequestTimeout = 30 * time.Second

// maxRemoteErrorBody caps how much of a NON-enveloped failure body the error
// message carries. A 502 from a proxy in front of the server is not ours to
// parse, and its body is useful for diagnosis only up to a point; an unbounded
// copy of it would end up in whatever log records the error.
const maxRemoteErrorBody = 256

// Remote is the out-of-process control client for a standalone xflow server:
// it drives the server's public /v1 HTTP API (register, invoke, wait, signal,
// cancel, inspect, list) over an endpoint and a bearer token.
//
// It is the fourth mode next to NewLocal, NewCluster and NewServer: where
// those own the engine, the store and the runners, a Remote owns none of them
// and requires no Redis, MySQL, node registry or handler registration. The
// server is the only holder of state.
//
// # Identity
//
// The tenant is bound by the token server-side (the principal's namespace),
// never by anything this client sends: a Remote carries no namespace knob, so
// two tenants are two tokens. This mirrors the API's IDOR defense — a
// cross-namespace id resolves to not-found, not to data.
//
// # Method correspondence
//
// The method set is the remotely expressible subset of *Engine / *Server, with
// the same signatures where they exist: AddWorkflow, ReplaceWorkflow,
// RemoveWorkflow, Invoke, Wait, Signal, RevokeSignal, Cancel, Pause, Resume,
// Rerun, Inspect, ListExecutions. The first four are deliberate deviations the
// HTTP face forces and are documented per method:
//
//   - ReplaceWorkflow takes the workflow id explicitly, because the server
//     mints ids (a uuid per registration) and the PUT route addresses the
//     resource by id; *Server.ReplaceWorkflow resolves by (name, version)
//     in-process and has no id to hand out.
//   - Invoke cannot honour WithExecutionTTL or WithRuntime: the execute routes
//     have no fields for them. Those options are refused rather than dropped
//     silently.
//   - ListExecutions has no *Engine counterpart; it is the collection read
//     (GET /v1/executions) exposed on the Remote only.
type Remote struct {
	endpoint string
	token    string
	client   *http.Client

	// requestTimeout bounds one ordinary request; zero disables the bound and
	// leaves pacing to the caller's context. The wait loop is exempt either
	// way (see send).
	requestTimeout time.Duration
}

// remoteConfig accumulates RemoteOptions.
type remoteConfig struct {
	token          string
	client         *http.Client
	requestTimeout time.Duration
	caFile         string
	certFile       string
	keyFile        string
}

// RemoteOption configures NewRemote.
type RemoteOption func(*remoteConfig)

// WithRemoteToken sets the bearer token every request carries. The server maps
// it to a (subject, namespace, scopes) principal; a token that maps to nothing
// is answered 401. The token travels only in the Authorization header and is
// never logged or embedded in an error message.
func WithRemoteToken(token string) RemoteOption {
	return func(c *remoteConfig) { c.token = token }
}

// WithRemoteHTTPClient injects the client every request uses, for callers that
// need their own transport (a proxy, a trace-injecting RoundTripper, a client
// certificate beyond WithRemoteTLSCert). It cannot be combined with
// WithRemoteCA or WithRemoteTLSCert: the injected client owns its TLS
// configuration, and accepting both would leave the caller guessing which won.
//
// An injected client's own Timeout applies to the wait route too — a timeout
// shorter than the server's hold turns every Wait into a transport error, so
// leave it unset or above 30s.
func WithRemoteHTTPClient(client *http.Client) RemoteOption {
	return func(c *remoteConfig) { c.client = client }
}

// WithRemoteTimeout bounds one ordinary request (registration, submission,
// control, reads). Zero disables the bound and leaves pacing entirely to each
// call's context. It never applies to Wait: the wait route is a hold, and this
// bound exists to keep one request from hanging, not to cap how long a caller
// is willing to wait for an execution.
func WithRemoteTimeout(d time.Duration) RemoteOption {
	return func(c *remoteConfig) { c.requestTimeout = d }
}

// WithRemoteCA trusts the PEM certificate(s) in caFile when verifying the
// server. An https endpoint whose certificate is not in the system pool needs
// this (or WithRemoteHTTPClient).
func WithRemoteCA(caFile string) RemoteOption {
	return func(c *remoteConfig) { c.caFile = caFile }
}

// WithRemoteTLSCert presents a client certificate, for servers that require
// mTLS. Both files are required together; a private CA is usually paired via
// WithRemoteCA.
func WithRemoteTLSCert(certFile, keyFile string) RemoteOption {
	return func(c *remoteConfig) { c.certFile = certFile; c.keyFile = keyFile }
}

// NewRemote validates the endpoint and builds the client. The endpoint is the
// server's base URL (http or https, optionally with a base path); the /v1
// routes are appended to it.
func NewRemote(endpoint string, opts ...RemoteOption) (*Remote, error) {
	cfg := remoteConfig{requestTimeout: DefaultRemoteRequestTimeout}
	for _, opt := range opts {
		opt(&cfg)
	}
	base, err := parseRemoteEndpoint(endpoint)
	if err != nil {
		return nil, err
	}
	if cfg.requestTimeout < 0 {
		return nil, fmt.Errorf("xflow: WithRemoteTimeout must not be negative, got %s", cfg.requestTimeout)
	}
	if cfg.client != nil && (cfg.caFile != "" || cfg.certFile != "" || cfg.keyFile != "") {
		return nil, errors.New("xflow: WithRemoteHTTPClient cannot be combined with WithRemoteCA or WithRemoteTLSCert: the injected client owns its TLS configuration")
	}
	client := cfg.client
	if client == nil {
		tlsCfg, err := buildRemoteTLSConfig(cfg.caFile, cfg.certFile, cfg.keyFile)
		if err != nil {
			return nil, err
		}
		client = &http.Client{}
		if tlsCfg != nil {
			client.Transport = &http.Transport{TLSClientConfig: tlsCfg}
		}
	}
	return &Remote{
		endpoint:       base,
		token:          cfg.token,
		client:         client,
		requestTimeout: cfg.requestTimeout,
	}, nil
}

// Stop releases the client's idle connections. A Remote owns no other resource
// — no engine, no store, no goroutine — so this is not a shutdown, and calls
// after it still work.
func (r *Remote) Stop() {
	if r == nil || r.client == nil {
		return
	}
	r.client.CloseIdleConnections()
}

// Endpoint returns the normalized base URL requests are sent to.
func (r *Remote) Endpoint() string { return r.endpoint }

// parseRemoteEndpoint validates the base URL and normalizes away a trailing
// slash. A path is allowed (the server may sit behind a prefix); a query or
// fragment is not, because routes are appended to the path and a base URL with
// its own query would silently apply it to every request.
func parseRemoteEndpoint(endpoint string) (string, error) {
	if strings.TrimSpace(endpoint) == "" {
		return "", errors.New("xflow: remote endpoint is required")
	}
	u, err := url.Parse(endpoint)
	if err != nil {
		return "", fmt.Errorf("xflow: remote endpoint %q is not a URL: %w", endpoint, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return "", fmt.Errorf("xflow: remote endpoint %q must use http or https", endpoint)
	}
	if u.Host == "" {
		return "", fmt.Errorf("xflow: remote endpoint %q has no host", endpoint)
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return "", fmt.Errorf("xflow: remote endpoint %q must not carry a query or fragment", endpoint)
	}
	return strings.TrimRight(u.String(), "/"), nil
}

// buildRemoteTLSConfig mirrors the runner's TLS construction shape (CA file ->
// root pool, cert+key pair together) without depending on runner config: the
// Remote is a control-plane client, and the two may legitimately trust
// different things.
func buildRemoteTLSConfig(caFile, certFile, keyFile string) (*tls.Config, error) {
	if caFile == "" && certFile == "" && keyFile == "" {
		return nil, nil
	}
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if caFile != "" {
		caPEM, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("xflow: read remote CA: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caPEM) {
			return nil, fmt.Errorf("xflow: remote CA %q contains no valid certificates", caFile)
		}
		tlsCfg.RootCAs = pool
	}
	switch {
	case certFile == "" && keyFile == "":
		// TLS without client auth.
	case certFile != "" && keyFile != "":
		cert, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			return nil, fmt.Errorf("xflow: load remote client keypair: %w", err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	default:
		return nil, errors.New("xflow: WithRemoteTLSCert requires both a certificate and a key file")
	}
	return tlsCfg, nil
}

// remoteEnvelope is the response shape every user-facing /v1 endpoint returns
// (API-SPECIFICATION §3): a success flag, a stable machine-readable code, a
// human message, and the payload. Data is raw so each method decodes only what
// it asked for.
type remoteEnvelope struct {
	Success   bool            `json:"success"`
	Code      string          `json:"code"`
	Message   string          `json:"message"`
	Data      json.RawMessage `json:"data"`
	Retryable *bool           `json:"retryable,omitempty"`
	Details   json.RawMessage `json:"details,omitempty"`
	// TraceID is the server's correlation id for this request. It is diagnostic
	// metadata, not business data: callers surface it so a failure can be
	// matched to the server's logs.
	TraceID string `json:"trace_id,omitempty"`
}

// remoteResponse is a decoded success: the status (the envelope's code is
// always "200" on success, so the HTTP status is what carries the finer
// distinction — 201 created, 202 the wait hold expiring) plus the envelope.
type remoteResponse struct {
	status   int
	envelope remoteEnvelope
}

// remoteRequest is one call's shape.
type remoteRequest struct {
	method string
	// path is the /v1 route, appended to the Remote's endpoint.
	path string
	// body is marshalled as JSON when non-nil.
	body any
	// headers are added to the request in addition to Authorization and
	// Content-Type (an empty value omits the header).
	headers map[string]string
	// noTimeout exempts this request from requestTimeout. The wait route sets
	// it: a hold is supposed to take as long as the server holds it.
	noTimeout bool
	// retryTransport permits exactly one retry when the request produced no
	// response at all (connection refused, reset, timeout). A response — any
	// response — is never retried here; whether a status is worth retrying is
	// the caller's decision, made from the returned error.
	retryTransport bool
}

// send performs one request and decodes the envelope.
//
// The request timeout, when configured, bounds the whole call — including the
// retry below — so a caller knows the worst case. A failure that consumed the
// budget (a dial timeout) leaves the retry nothing to run with and it fails
// immediately; the retry is for the fast failures (connection refused or
// reset) where a second attempt plausibly succeeds. A response of any status
// is never retried here: whether a status is worth retrying is the caller's
// decision, made from the returned *RemoteError.
func (r *Remote) send(ctx context.Context, req remoteRequest) (remoteResponse, error) {
	if !req.noTimeout && r.requestTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, r.requestTimeout)
		defer cancel()
	}
	env, err := r.do(ctx, req)
	if err == nil {
		return env, nil
	}
	if !req.retryTransport || !isRemoteTransportError(err) {
		return remoteResponse{}, err
	}
	return r.do(ctx, req)
}

func (r *Remote) do(ctx context.Context, req remoteRequest) (remoteResponse, error) {
	var body io.Reader
	if req.body != nil {
		encoded, err := json.Marshal(req.body)
		if err != nil {
			return remoteResponse{}, fmt.Errorf("xflow: encode request body: %w", err)
		}
		body = bytes.NewReader(encoded)
	}
	httpReq, err := http.NewRequestWithContext(ctx, req.method, r.endpoint+req.path, body)
	if err != nil {
		return remoteResponse{}, fmt.Errorf("xflow: build remote request: %w", err)
	}
	if req.body != nil {
		httpReq.Header.Set("Content-Type", "application/json")
	}
	// The token goes in the header only: never a query parameter (org policy
	// §6 bans credentials in URLs), never a log field.
	if r.token != "" {
		httpReq.Header.Set("Authorization", "Bearer "+r.token)
	}
	for k, v := range req.headers {
		if v != "" {
			httpReq.Header.Set(k, v)
		}
	}

	resp, err := r.client.Do(httpReq)
	if err != nil {
		return remoteResponse{}, &remoteTransportError{err: fmt.Errorf("xflow: remote %s %s: %w", req.method, req.path, err)}
	}
	defer func() { _ = resp.Body.Close() }()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return remoteResponse{}, &remoteTransportError{err: fmt.Errorf("xflow: read remote response: %w", err)}
	}
	var env remoteEnvelope
	decoded := json.Unmarshal(raw, &env) == nil && env.Code != ""
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return remoteResponse{}, remoteErrorFrom(resp, raw, decoded, env)
	}
	if !decoded {
		// A 2xx that is not an envelope means something between the client and
		// the server answered — a proxy's captive page, a misrouted host. The
		// caller must not read a success out of it.
		return remoteResponse{}, &RemoteError{
			Status:  resp.StatusCode,
			Message: fmt.Sprintf("unexpected non-envelope response: %s", summarizeRemoteBody(raw)),
		}
	}
	if !env.Success {
		// An envelope with success:false on a 2xx is a contract violation, but
		// the envelope is the server speaking, so its code and message stand.
		return remoteResponse{}, remoteErrorFromEnvelope(resp.StatusCode, env, nil)
	}
	return remoteResponse{status: resp.StatusCode, envelope: env}, nil
}

// remoteErrorFrom builds the error for a non-2xx answer. An enveloped failure
// carries the server's stable code and message; anything else (a proxy's 502,
// an HTML error page) keeps only the status and a bounded excerpt.
func remoteErrorFrom(resp *http.Response, raw []byte, decoded bool, env remoteEnvelope) *RemoteError {
	err := &RemoteError{
		Status:     resp.StatusCode,
		RetryAfter: parseRemoteRetryAfter(resp.Header.Get("Retry-After")),
	}
	if decoded {
		return remoteErrorFromEnvelope(resp.StatusCode, env, err)
	}
	err.Message = fmt.Sprintf("unexpected response: %s", summarizeRemoteBody(raw))
	return err
}

// remoteErrorFromEnvelope copies every machine-readable field the server sent.
// ParamIssues travels under data.param_issues on a ParamInvalidErrorEnvelope;
// Details and Retryable are envelope-level fields.
func remoteErrorFromEnvelope(status int, env remoteEnvelope, err *RemoteError) *RemoteError {
	if err == nil {
		err = &RemoteError{Status: status}
	}
	err.Code = env.Code
	err.Message = env.Message
	err.ServerRetryable = env.Retryable
	err.TraceID = env.TraceID
	if len(env.Details) > 0 {
		err.Details = append(json.RawMessage(nil), env.Details...)
	}
	if len(env.Data) > 0 {
		var payload struct {
			ParamIssues []graph.ParamIssue `json:"param_issues"`
		}
		if json.Unmarshal(env.Data, &payload) == nil && len(payload.ParamIssues) > 0 {
			err.ParamIssues = payload.ParamIssues
		}
	}
	return err
}

// parseRemoteRetryAfter reads a Retry-After as either the delay-seconds form
// (what this server sends) or an HTTP-date. An unparseable value is zero: the
// caller then paces itself instead of reading a garbage duration out of a
// header.
func parseRemoteRetryAfter(v string) time.Duration {
	if v == "" {
		return 0
	}
	if secs, err := strconv.Atoi(strings.TrimSpace(v)); err == nil {
		if secs < 0 {
			return 0
		}
		return time.Duration(secs) * time.Second
	}
	if when, err := http.ParseTime(v); err == nil {
		if d := time.Until(when); d > 0 {
			return d
		}
	}
	return 0
}

// summarizeRemoteBody renders a bounded, trimmed excerpt of a body that was
// not an envelope.
func summarizeRemoteBody(raw []byte) string {
	text := strings.TrimSpace(string(raw))
	if text == "" {
		return "(empty body)"
	}
	if len(text) > maxRemoteErrorBody {
		return text[:maxRemoteErrorBody] + "…"
	}
	return text
}

// remoteTransportError marks a failure to get any answer from the server, as
// opposed to an answer the server sent. Only the former is retried (and only
// when the request says so): a *RemoteError is the server having decided, and
// repeating a decided request does not change its mind.
type remoteTransportError struct{ err error }

func (e *remoteTransportError) Error() string { return e.err.Error() }
func (e *remoteTransportError) Unwrap() error { return e.err }

// isRemoteTransportError reports whether err is a failure to get any answer —
// safe to retry only when the operation is idempotent or carries an
// idempotency key.
func isRemoteTransportError(err error) bool {
	var transportErr *remoteTransportError
	return errors.As(err, &transportErr)
}

// remoteSignalRequest is the body of POST /v1/executions/{id}/signals.
type remoteSignalRequest struct {
	Name string         `json:"name"`
	Data map[string]any `json:"data,omitempty"`
}

// Signal delivers a named signal to a suspended node within the execution.
// Signal names and their meaning are the workflow's (see Engine.Signal); the
// server records the authenticated caller as the signal's verified actor.
func (r *Remote) Signal(ctx context.Context, id types.ExecutionID, name string, data map[string]any) error {
	_, err := r.SignalWithIdempotencyKey(ctx, id, name, data, "")
	return err
}

// RemoteSignalResult is what a signal route reports: the accepted/outcome
// fields plus Duplicate, true when an Idempotency-Key had already delivered the
// same signal.
type RemoteSignalResult struct {
	Accepted  bool   `json:"accepted"`
	Outcome   string `json:"outcome"`
	Resumed   bool   `json:"resumed"`
	Buffered  bool   `json:"buffered"`
	Duplicate bool   `json:"duplicate,omitempty"`
}

// SignalWithIdempotency delivers a signal under an Idempotency-Key. An exact
// retry returns the cached outcome with Duplicate=true; reusing the key for a
// different name or payload is 409 idempotency_key_conflict.
func (r *Remote) SignalWithIdempotency(ctx context.Context, id types.ExecutionID, name string, data map[string]any, key string) (RemoteSignalResult, error) {
	return r.SignalWithIdempotencyKey(ctx, id, name, data, key)
}

// SignalWithIdempotencyKey is the explicit-key spelling of
// SignalWithIdempotency.
func (r *Remote) SignalWithIdempotencyKey(ctx context.Context, id types.ExecutionID, name string, data map[string]any, key string) (RemoteSignalResult, error) {
	if id == "" {
		return RemoteSignalResult{}, errors.New("xflow: Signal requires an execution id")
	}
	if name == "" {
		return RemoteSignalResult{}, errors.New("xflow: Signal requires a signal name")
	}
	headers := map[string]string{}
	if key != "" {
		headers["Idempotency-Key"] = key
	}
	env, err := r.send(ctx, remoteRequest{
		method:  http.MethodPost,
		path:    "/v1/executions/" + url.PathEscape(string(id)) + "/signals",
		body:    remoteSignalRequest{Name: name, Data: data},
		headers: headers,
		// Only a keyed signal is safe to repeat.
		retryTransport: key != "",
	})
	if err != nil {
		return RemoteSignalResult{}, err
	}
	var out RemoteSignalResult
	if err := json.Unmarshal(env.envelope.Data, &out); err != nil {
		return RemoteSignalResult{}, fmt.Errorf("xflow: decode signal response: %w", err)
	}
	return out, nil
}

// RevokeSignal revokes a pre-delivered signal that has not yet been consumed.
// A signal that already resumed a node is 409 signal_consumed
// (errors.Is(err, engine.ErrSignalConsumed)).
func (r *Remote) RevokeSignal(ctx context.Context, id types.ExecutionID, name string) error {
	if id == "" {
		return errors.New("xflow: RevokeSignal requires an execution id")
	}
	if name == "" {
		return errors.New("xflow: RevokeSignal requires a signal name")
	}
	_, err := r.send(ctx, remoteRequest{
		method: http.MethodDelete,
		path:   "/v1/executions/" + url.PathEscape(string(id)) + "/signals/" + url.PathEscape(name),
	})
	return err
}

// Cancel cancels a running execution and releases suspended nodes. Like
// Engine.Cancel it is best-effort for work already leased to a runner.
func (r *Remote) Cancel(ctx context.Context, id types.ExecutionID) error {
	return r.executionAction(ctx, id, "cancel")
}

// Pause suspends dispatch of a running execution. The server answers with the
// execution view, which is deliberately not returned here: Engine.Pause
// reports the outcome as an error and callers that want the view call
// Inspect.
func (r *Remote) Pause(ctx context.Context, id types.ExecutionID) error {
	return r.executionAction(ctx, id, "pause")
}

// Resume returns a paused execution to dispatch and queues what the pause
// held.
func (r *Remote) Resume(ctx context.Context, id types.ExecutionID) error {
	return r.executionAction(ctx, id, "resume")
}

// executionAction posts one of the parameterless execution controls and
// discards its body. The failures come back through the mapped sentinels:
// engine.ErrExecutionNotPausable / ErrExecutionNotPaused for the two 409s,
// engine.ErrPauseUnsupported for a deployment without pause.
func (r *Remote) executionAction(ctx context.Context, id types.ExecutionID, verb string) error {
	if id == "" {
		return fmt.Errorf("xflow: %s requires an execution id", verb)
	}
	_, err := r.send(ctx, remoteRequest{
		method: http.MethodPost,
		path:   "/v1/executions/" + url.PathEscape(string(id)) + "/" + verb,
	})
	return err
}

// remoteRerunRequest is the body of POST /v1/executions/{id}/rerun. The
// idempotency key is not a body field: the route reads it from the
// Idempotency-Key header, exactly as the execute route does.
type remoteRerunRequest struct {
	FromNode              string `json:"from_node"`
	IncludeSuccess        bool   `json:"include_success,omitempty"`
	AllowCyclicCheckpoint bool   `json:"allow_cyclic_checkpoint,omitempty"`
	// PatchNodeOutputs / OverrideParams / WorkflowVersion are the controlled
	// patch-and-resume half. They require the execution.rerun.patch scope on
	// the server; the SDK does not (and cannot) decide that, so a token without
	// it receives the same flat 403 as any other under-scoped call.
	PatchNodeOutputs map[string]engine.PatchedNodeOutput `json:"patch_node_outputs,omitempty"`
	OverrideParams   map[string]any                      `json:"override_params,omitempty"`
	WorkflowVersion  string                              `json:"workflow_version,omitempty"`
}

// Rerun derives a new execution from a terminal one, starting at fromNode; see
// Engine.Rerun for the semantics, which are the server's here.
//
// RerunIdempotencyKey, when given, travels as the Idempotency-Key header and
// makes the call safe to retry: a transport failure (no response) is then
// retried once with the same key, and a replayed request returns the rerun the
// first one created with Duplicate set. Without a key nothing is retried —
// deriving a second execution from one lost response is the outcome the key
// exists to prevent.
func (r *Remote) Rerun(ctx context.Context, id types.ExecutionID, fromNode string, opts ...RerunOption) (engine.RerunResult, error) {
	if id == "" {
		return engine.RerunResult{}, errors.New("xflow: Rerun requires an execution id")
	}
	if fromNode == "" {
		return engine.RerunResult{}, errors.New("xflow: rerun requires a from node")
	}
	req := engine.RerunRequest{ExecutionID: id, FromNode: fromNode}
	for _, opt := range opts {
		opt(&req)
	}
	return r.rerun(ctx, req)
}

// RerunWithOptions is Rerun for a caller that already holds a rerun request,
// including the high-risk patch/override/version fields. It exists so an SDK
// consumer does not have to grow an option for every future field; the option
// form of Rerun stays the convenient surface and remains backwards compatible.
//
// TargetGraph is deliberately NOT sent: a compiled graph is process-local and
// the server resolves cross-version targets from its own registry via
// req.TargetWorkflowVersion. A caller that sets TargetGraph on a Remote request
// gets the version-based path (or the parent's graph when no version is set).
func (r *Remote) RerunWithOptions(ctx context.Context, req engine.RerunRequest) (engine.RerunResult, error) {
	if req.ExecutionID == "" {
		return engine.RerunResult{}, errors.New("xflow: Rerun requires an execution id")
	}
	if req.FromNode == "" {
		return engine.RerunResult{}, errors.New("xflow: rerun requires a from node")
	}
	return r.rerun(ctx, req)
}

// rerun is the shared HTTP half of Rerun and RerunWithOptions.
func (r *Remote) rerun(ctx context.Context, req engine.RerunRequest) (engine.RerunResult, error) {
	headers := map[string]string{}
	if req.IdempotencyKey != "" {
		headers["Idempotency-Key"] = req.IdempotencyKey
	}
	env, err := r.send(ctx, remoteRequest{
		method: http.MethodPost,
		path:   "/v1/executions/" + url.PathEscape(string(req.ExecutionID)) + "/rerun",
		body: remoteRerunRequest{
			FromNode:              req.FromNode,
			IncludeSuccess:        req.IncludeSuccess,
			AllowCyclicCheckpoint: req.AllowCyclicCheckpoint,
			PatchNodeOutputs:      req.PatchNodeOutputs,
			OverrideParams:        req.OverrideParams,
			WorkflowVersion:       req.TargetWorkflowVersion,
		},
		headers: headers,
		// Only a keyed rerun is safe to repeat.
		retryTransport: req.IdempotencyKey != "",
	})
	if err != nil {
		return engine.RerunResult{}, err
	}
	var out remoteSubmissionResult
	if err := json.Unmarshal(env.envelope.Data, &out); err != nil {
		return engine.RerunResult{}, fmt.Errorf("xflow: decode rerun response: %w", err)
	}
	res := engine.RerunResult{
		ExecutionID:   out.ExecutionID,
		QueuePosition: out.QueuePosition,
		Duplicate:     out.Duplicate,
		PatchedNodes:  append([]string(nil), out.PatchedNodes...),
	}
	if out.Status == types.ExecutionStatusQueued {
		res.Queued = true
	}
	return res, nil
}

// RemoteResumeCallback is the mint response of
// POST /v1/executions/{id}/callbacks. Token is a bearer-like credential for the
// one-time callback URL: it must not be logged, and presenting it twice is
// refused after the first successful delivery.
type RemoteResumeCallback struct {
	Token       string    `json:"token"`
	CallbackURL string    `json:"callback_url"`
	ExpiresAt   time.Time `json:"expires_at"`
	SignalName  string    `json:"signal_name"`
	Node        string    `json:"node"`
}

// CreateResumeCallback mints a signed, one-time resume callback URL for a
// waiting node. signalName may be empty when the node resolves to exactly one
// signal; ttl may be zero for the server default (1h, max 7d).
func (r *Remote) CreateResumeCallback(ctx context.Context, id types.ExecutionID, node, signalName string, ttl time.Duration) (RemoteResumeCallback, error) {
	if id == "" {
		return RemoteResumeCallback{}, errors.New("xflow: CreateResumeCallback requires an execution id")
	}
	if node == "" {
		return RemoteResumeCallback{}, errors.New("xflow: CreateResumeCallback requires a node")
	}
	body := map[string]any{"node": node}
	if signalName != "" {
		body["signal_name"] = signalName
	}
	if ttl > 0 {
		body["ttl"] = ttl.String()
	}
	env, err := r.send(ctx, remoteRequest{
		method: http.MethodPost,
		path:   "/v1/executions/" + url.PathEscape(string(id)) + "/callbacks",
		body:   body,
	})
	if err != nil {
		return RemoteResumeCallback{}, err
	}
	var out RemoteResumeCallback
	if err := json.Unmarshal(env.envelope.Data, &out); err != nil {
		return RemoteResumeCallback{}, fmt.Errorf("xflow: decode resume callback: %w", err)
	}
	return out, nil
}

// RemoteExecution is one row of the execution collection (GET /v1/executions).
//
// WorkflowName, not a workflow id: the server's executions table stores no
// workflow id column, so a name is the only workflow identity a row carries —
// and a display string, not an identity (two namespaces can share one).
type RemoteExecution struct {
	ExecutionID  types.ExecutionID     `json:"execution_id"`
	Namespace    string                `json:"namespace"`
	WorkflowID   types.WorkflowID      `json:"workflow_id"`
	WorkflowName string                `json:"workflow_name"`
	Status       types.ExecutionStatus `json:"status"`
	Error        string                `json:"error"`
	CreatedAt    time.Time             `json:"created_at"`
	UpdatedAt    time.Time             `json:"updated_at"`
}

// RemoteExecutionQuery narrows ListExecutions. The zero value pages from the
// start with the server's default page size and applies no filter — the four
// filters the route supports, and nothing more.
//
// Status, when set, must be a lifecycle status (pending, queued, paused,
// running, success, failed, canceling, canceled, timeout); anything else is
// refused by the server with 400 execution_status_invalid rather than served
// as an empty page. The time bounds are exclusive at both ends.
type RemoteExecutionQuery struct {
	// WorkflowID narrows the page to one workflow identity. The route's filter
	// is by id, not by name (a name is a display string, not an identity).
	WorkflowID    types.WorkflowID
	Status        types.ExecutionStatus
	CreatedAfter  time.Time
	CreatedBefore time.Time
	Page          int
	PageSize      int
}

// RemoteExecutionPage is one page of the collection plus the total matching
// the filter (not just this page).
type RemoteExecutionPage struct {
	Executions []RemoteExecution
	Total      int
}

// ListExecutions returns one page of this token's namespace's executions.
//
// There is no *Engine counterpart — an embedded engine has no execution
// collection to page — so this is Remote's own surface. The namespace is the
// token's, server-side; there is no parameter for it anywhere, by design.
func (r *Remote) ListExecutions(ctx context.Context, query RemoteExecutionQuery) (RemoteExecutionPage, error) {
	q := url.Values{}
	if query.WorkflowID != "" {
		q.Set("workflow_id", string(query.WorkflowID))
	}
	if query.Status != "" {
		q.Set("status", string(query.Status))
	}
	if !query.CreatedAfter.IsZero() {
		q.Set("created_after", query.CreatedAfter.Format(time.RFC3339Nano))
	}
	if !query.CreatedBefore.IsZero() {
		q.Set("created_before", query.CreatedBefore.Format(time.RFC3339Nano))
	}
	if query.Page > 0 {
		q.Set("page", strconv.Itoa(query.Page))
	}
	if query.PageSize > 0 {
		q.Set("page_size", strconv.Itoa(query.PageSize))
	}
	path := "/v1/executions"
	if encoded := q.Encode(); encoded != "" {
		path += "?" + encoded
	}
	env, err := r.send(ctx, remoteRequest{method: http.MethodGet, path: path, retryTransport: true})
	if err != nil {
		return RemoteExecutionPage{}, err
	}
	var out struct {
		List  []RemoteExecution `json:"list"`
		Total int               `json:"total"`
	}
	if err := json.Unmarshal(env.envelope.Data, &out); err != nil {
		return RemoteExecutionPage{}, fmt.Errorf("xflow: decode execution list: %w", err)
	}
	return RemoteExecutionPage{Executions: out.List, Total: out.Total}, nil
}

// RemoteError is a failure the remote server reported (or, for a body that was
// not an envelope, that the client observed on the wire).
//
// Status is the HTTP status; Code is the server's stable snake_case business
// code when the response was enveloped; Message is the server's message (for
// an enveloped failure) or a bounded excerpt of a non-enveloped body;
// RetryAfter carries the Retry-After the server sent with a refusal that is
// worth waiting out (a concurrency limit, an idempotency claim still in
// progress), zero when it sent none.
//
// Is maps the server's stable codes onto the SDK's sentinels, so a caller can
// keep writing errors.Is(err, engine.ErrConcurrencyLimit) against a Remote
// exactly as it does against an Engine — the two backends answer one question
// with the same vocabulary.
type RemoteError struct {
	Status     int
	Code       string
	Message    string
	RetryAfter time.Duration
	// ParamIssues carries data.param_issues from a ParamInvalidErrorEnvelope
	// (400 workflow_param_invalid). Empty when the server did not send any.
	ParamIssues []graph.ParamIssue
	// Details carries the envelope's structured details, verbatim.
	Details json.RawMessage
	// ServerRetryable is the server's own retryable classification when it sent
	// one. It wins over the client-side status/code table below: the server
	// knows whether a refusal is permanent for this deployment.
	ServerRetryable *bool
	// TraceID is the server's correlation id for the failed request, when the
	// server sent an envelope. Empty for a non-enveloped failure.
	TraceID string
}

func (e *RemoteError) Error() string {
	msg := fmt.Sprintf("xflow: remote %d", e.Status)
	if e.Code != "" {
		msg += " " + e.Code
	}
	if e.Message != "" {
		msg += ": " + e.Message
	}
	if e.RetryAfter > 0 {
		msg += fmt.Sprintf(" (retry after %s)", e.RetryAfter)
	}
	return msg
}

// remoteCapabilityCodes are the server's answers that say "this deployment will
// not do this", not "it cannot right now". Retrying one asks the same question
// of the same process and gets the same answer, so a caller looping on
// Retryable must treat them as terminal. They are also why the status alone is
// not enough: the server answers 503 for idempotency_unsupported, which is
// otherwise a transient class.
var remoteCapabilityCodes = map[string]bool{
	"idempotency_unsupported":          true, // 503: this server holds no idempotency claims
	"workflow_concurrency_unavailable": true, // 503: this workflow's slot policy is exhausted
	"execution_control_unsupported":    true, // 501: pause/resume not implemented
	"execution_rerun_unsupported":      true, // 501: rerun not implemented
	"runner_listing_unsupported":       true, // 501: no runner directory
	"runner_control_unsupported":       true, // 501: no runner control
}

// Retryable reports whether the failure is the server's own state rather than
// this request's content: a 5xx, except a 501 or one of the capability answers
// in remoteCapabilityCodes.
//
// 501 is a capability answer by status (and execution_control_unsupported /
// execution_rerun_unsupported arrive that way), while idempotency_unsupported
// arrives as a 503 that a bare status rule would call retryable — a caller
// looping on Retryable would then retry "this server cannot hold idempotency
// keys" forever. A 429 is excluded too, but for the opposite reason: the server
// sent a Retry-After with it because retrying is a decision about WHEN, and the
// caller is the only side that knows whether it can wait.
func (e *RemoteError) Retryable() bool {
	if e.ServerRetryable != nil {
		return *e.ServerRetryable
	}
	if remoteCapabilityCodes[e.Code] {
		return false
	}
	return e.Status >= http.StatusInternalServerError && e.Status != http.StatusNotImplemented
}

// Is maps the failure onto the SDK's sentinels by the server's stable code
// (and, for authentication, the status — the 401/403 codes differ across the
// API's auth paths, the statuses do not).
//
// Unmapped codes match nothing: the caller still has the *RemoteError itself
// for Status/Code/Message/RetryAfter, and an invented correspondence would be
// worse than none.
func (e *RemoteError) Is(target error) bool {
	if target == ErrRemoteUnauthenticated {
		return e.Status == http.StatusUnauthorized
	}
	// A code-specific answer wins over the status class. The two 403 rows are
	// the reason: rerun_patch_forbidden is a precise permission verdict that a
	// caller may want to handle differently from a generic missing scope, while
	// an unmapped 403 still reads as ErrRemoteForbidden. Keeping the mapping
	// exclusive means errors.Is never answers "yes" to two sentinels at once.
	if mapped, ok := e.codeSentinel(); ok {
		return target == mapped
	}
	return target == ErrRemoteForbidden && e.Status == http.StatusForbidden
}

// codeSentinel maps the server's stable code to the SDK sentinel it names.
func (e *RemoteError) codeSentinel() (error, bool) {
	switch e.Code {
	case "workflow_not_found", "execution_not_found", "route_not_found":
		return store.ErrNotFound, true
	case "workflow_conflict":
		return backend.ErrWorkflowConflict, true
	case "idempotency_key_conflict":
		return engine.ErrIdempotencyConflict, true
	case "idempotency_key_in_progress":
		return engine.ErrIdempotencyInProgress, true
	case "idempotency_unsupported":
		return engine.ErrIdempotencyUnsupported, true
	case "workflow_concurrency_limit", "workflow_concurrency_unavailable":
		return engine.ErrConcurrencyLimit, true
	case "workflow_concurrency_queue_full":
		return engine.ErrConcurrencyQueueFull, true
	case "signal_consumed":
		return engine.ErrSignalConsumed, true
	case "execution_not_pausable":
		return engine.ErrExecutionNotPausable, true
	case "execution_not_paused":
		return engine.ErrExecutionNotPaused, true
	case "execution_control_unsupported":
		return engine.ErrPauseUnsupported, true
	case "execution_not_rerunnable":
		return engine.ErrExecutionNotRerunnable, true
	case "rerun_node_not_found":
		return engine.ErrRerunNodeNotFound, true
	case "rerun_upstream_incomplete":
		return engine.ErrRerunUpstreamIncomplete, true
	case "rerun_graph_unsupported":
		return engine.ErrRerunGraphUnsupported, true
	case "rerun_patch_forbidden":
		return engine.ErrRerunPatchForbidden, true
	case "rerun_patch_invalid":
		return engine.ErrRerunPatchInvalid, true
	case "rerun_port_incompatible":
		return engine.ErrRerunPortIncompatible, true
	case "execution_rerun_unsupported":
		return engine.ErrRerunUnsupported, true
	}
	return nil, false
}

// ErrRemoteUnauthenticated reports a token the server would not accept (401):
// absent, expired, or unknown.
var ErrRemoteUnauthenticated = errors.New("xflow: remote server rejected the token")

// ErrRemoteForbidden reports a token the server accepted but that does not
// carry the scope this operation needs (403).
var ErrRemoteForbidden = errors.New("xflow: remote token lacks the required scope")

// remoteWorkflowRegistration is the answer to POST /v1/workflows and PUT
// /v1/workflows/{id}.
type remoteWorkflowRegistration struct {
	WorkflowID types.WorkflowID `json:"workflow_id"`
}

// AddWorkflow registers wf on the remote server and returns the id the server
// assigned. The definition is sent as the builder built it (Definition()), and
// the server owns compilation, conflict detection and id minting.
//
// The server's non-fatal diagnostics (compiler warnings, ParamSpec warnings)
// are not returned: they are also logged server-side, and both in-process
// registration calls that return only an id (Server.AddWorkflow,
// Engine.AddWorkflow) set that precedent.
func (r *Remote) AddWorkflow(ctx context.Context, wf *WorkflowBuilder) (types.WorkflowID, error) {
	def, err := wf.Definition()
	if err != nil {
		return "", err
	}
	return r.AddWorkflowDef(ctx, def)
}

// AddWorkflowDef registers a raw definition. It is AddWorkflow for callers that
// already hold a *types.WorkflowDef (a decoded YAML file, a stored definition)
// and do not have a builder.
func (r *Remote) AddWorkflowDef(ctx context.Context, def *types.WorkflowDef) (types.WorkflowID, error) {
	if def == nil {
		return "", errors.New("xflow: AddWorkflowDef requires a definition")
	}
	env, err := r.send(ctx, remoteRequest{method: http.MethodPost, path: "/v1/workflows", body: def})
	if err != nil {
		return "", err
	}
	var out remoteWorkflowRegistration
	if err := json.Unmarshal(env.envelope.Data, &out); err != nil {
		return "", fmt.Errorf("xflow: decode workflow registration: %w", err)
	}
	return out.WorkflowID, nil
}

// ReplaceWorkflow replaces the definition registered under workflowID.
//
// It deviates from *Server.ReplaceWorkflow by taking the id: the HTTP PUT
// addresses the resource by path id, and server-minted ids are uuids (the
// embedded path resolves by name+version instead and never needs one), so
// there is nothing the builder alone could name. A registration under a
// different id that collides with the new definition's (name, version) key
// answers 409 workflow_conflict.
func (r *Remote) ReplaceWorkflow(ctx context.Context, workflowID types.WorkflowID, wf *WorkflowBuilder) (types.WorkflowID, error) {
	if workflowID == "" {
		return "", errors.New("xflow: ReplaceWorkflow requires a workflow id")
	}
	def, err := wf.Definition()
	if err != nil {
		return "", err
	}
	return r.ReplaceWorkflowDef(ctx, workflowID, def)
}

// ReplaceWorkflowDef replaces the definition registered under workflowID with a
// raw *types.WorkflowDef.
func (r *Remote) ReplaceWorkflowDef(ctx context.Context, workflowID types.WorkflowID, def *types.WorkflowDef) (types.WorkflowID, error) {
	if workflowID == "" {
		return "", errors.New("xflow: ReplaceWorkflowDef requires a workflow id")
	}
	if def == nil {
		return "", errors.New("xflow: ReplaceWorkflowDef requires a definition")
	}
	env, err := r.send(ctx, remoteRequest{
		method: http.MethodPut,
		path:   "/v1/workflows/" + url.PathEscape(string(workflowID)),
		body:   def,
	})
	if err != nil {
		return "", err
	}
	var out remoteWorkflowRegistration
	if err := json.Unmarshal(env.envelope.Data, &out); err != nil {
		return "", fmt.Errorf("xflow: decode workflow replacement: %w", err)
	}
	return out.WorkflowID, nil
}

// RemoveWorkflow deregisters a workflow and clears its entry activations, so
// its triggers stop. It is idempotent in the HTTP sense only: an unknown id is
// 404 (errors.Is(err, store.ErrNotFound)).
func (r *Remote) RemoveWorkflow(ctx context.Context, workflowID types.WorkflowID) error {
	if workflowID == "" {
		return errors.New("xflow: RemoveWorkflow requires a workflow id")
	}
	_, err := r.send(ctx, remoteRequest{
		method: http.MethodDelete,
		path:   "/v1/workflows/" + url.PathEscape(string(workflowID)),
	})
	return err
}

// remoteSubmissionResult is what the execute and rerun routes report about the
// execution they created (executeWorkflowResponse / rerunExecutionResponse on
// the server).
type remoteSubmissionResult struct {
	ExecutionID   types.ExecutionID     `json:"execution_id"`
	Status        types.ExecutionStatus `json:"status"`
	QueuePosition int                   `json:"queue_position"`
	Duplicate     bool                  `json:"duplicate"`
	// PatchedNodes is reported only by a controlled Patch-and-Resume rerun.
	PatchedNodes []string `json:"patched_nodes,omitempty"`
}

// remoteExecuteRequest is the body of POST /v1/workflows/{id}/execute. An
// empty entry means "let the engine pick the workflow's default start node"
// (Submit); a non-empty one pins the entry (Invoke). Params and Version are part
// of the request so a Remote caller can drive a params-only DAG and pin a
// historical version.
type remoteExecuteRequest struct {
	Entry   string         `json:"entry,omitempty"`
	Input   map[string]any `json:"input,omitempty"`
	Params  map[string]any `json:"params,omitempty"`
	Test    bool           `json:"test,omitempty"`
	Version string         `json:"version,omitempty"`
}

// Invoke submits a run of a registered workflow, addressed by id, starting at
// the given entry node. It returns the execution the server created.
//
// The signature is Engine.Invoke's, with two options the execute routes cannot
// express refused rather than dropped: WithExecutionTTL (no TTL field on the
// route) and WithRuntime (no runtime field). Silently ignoring either would
// promise a run whose lifetime or inputs differ from what the caller asked
// for. WithTraceID is refused for the same reason.
//
// # Idempotency is not optional here
//
// Every Invoke carries an Idempotency-Key: WithIdempotencyKey's when the
// caller set one, a fresh 128-bit random key otherwise. On a network, "the
// request went out but the response never came back" is an ordinary outcome,
// and without a key the retry it invites creates a second execution nobody can
// reconcile. With one, the retry is answered with the first execution
// (Duplicate: true in InvokeWithResult).
//
// A transport failure — no response at all — is retried once with the same
// key; a response of any status is not retried, because the server has
// decided and a repeat would only ask the same question again. Callers that
// want a key spanning several of their own retries pass WithIdempotencyKey.
func (r *Remote) Invoke(ctx context.Context, workflowID types.WorkflowID, entry Entry, input map[string]any, opts ...InvokeOption) (types.ExecutionID, error) {
	res, err := r.invoke(ctx, workflowID, entry, input, opts...)
	return res.ExecutionID, err
}

// InvokeResult is what InvokeWithResult reports about a submission: the
// execution id Invoke also returns, plus the fields the server sends and
// Invoke has no place for. Duplicate is true when the Idempotency-Key had
// already started this execution — the id is then the ORIGINAL execution and
// this call created nothing.
type InvokeResult struct {
	ExecutionID   types.ExecutionID
	Status        types.ExecutionStatus
	QueuePosition int
	Duplicate     bool
}

// InvokeWithResult is Invoke, additionally reporting where the submission
// landed. It exists because "queued behind the workflow's own concurrency
// limit" and "running" are indistinguishable from an execution id, and
// Duplicate is the only way a caller can tell its own replay from a first
// submission.
func (r *Remote) InvokeWithResult(ctx context.Context, workflowID types.WorkflowID, entry Entry, input map[string]any, opts ...InvokeOption) (InvokeResult, error) {
	res, err := r.invoke(ctx, workflowID, entry, input, opts...)
	if err != nil {
		return InvokeResult{}, err
	}
	return InvokeResult{
		ExecutionID:   res.ExecutionID,
		Status:        res.Status,
		QueuePosition: res.QueuePosition,
		Duplicate:     res.Duplicate,
	}, nil
}

func (r *Remote) invoke(ctx context.Context, workflowID types.WorkflowID, entry Entry, input map[string]any, opts ...InvokeOption) (remoteSubmissionResult, error) {
	if workflowID == "" {
		return remoteSubmissionResult{}, errors.New("xflow: Invoke requires a workflow id")
	}
	if entry.nodeName == "" {
		return remoteSubmissionResult{}, errors.New("entry node name is required")
	}
	return r.submit(ctx, workflowID, entry.nodeName, input, nil, opts...)
}

// Submit starts a registered workflow without naming an entry node: the
// server's default start node (or the graph's params-driven entry) drives the
// run. params are sent as the execute request's params object, which is what a
// params-only DAG consumes.
func (r *Remote) Submit(ctx context.Context, workflowID types.WorkflowID, params map[string]any, opts ...InvokeOption) (types.ExecutionID, error) {
	res, err := r.SubmitWithResult(ctx, workflowID, params, opts...)
	return res.ExecutionID, err
}

// SubmitWithResult is Submit reporting where the submission landed.
func (r *Remote) SubmitWithResult(ctx context.Context, workflowID types.WorkflowID, params map[string]any, opts ...InvokeOption) (InvokeResult, error) {
	if workflowID == "" {
		return InvokeResult{}, errors.New("xflow: Submit requires a workflow id")
	}
	res, err := r.submit(ctx, workflowID, "", nil, params, opts...)
	if err != nil {
		return InvokeResult{}, err
	}
	return InvokeResult{
		ExecutionID:   res.ExecutionID,
		Status:        res.Status,
		QueuePosition: res.QueuePosition,
		Duplicate:     res.Duplicate,
	}, nil
}

// SubmitAndWait is Submit followed by a short ?wait= hold and, when the hold
// expires without a terminal or suspended execution, the ordinary Wait loop.
func (r *Remote) SubmitAndWait(ctx context.Context, workflowID types.WorkflowID, params map[string]any, wait time.Duration, opts ...InvokeOption) (types.Result, error) {
	if workflowID == "" {
		return types.Result{}, errors.New("xflow: SubmitAndWait requires a workflow id")
	}
	return r.submitAndWait(ctx, workflowID, "", nil, params, wait, opts...)
}

// InvokeAndWait is Invoke followed by a short ?wait= hold and, when the hold
// expires without a terminal or suspended execution, the ordinary Wait loop.
// A wait of zero or less skips the short hold and goes straight to Wait; a
// positive wait above 60s is clamped, matching the server's cap.
func (r *Remote) InvokeAndWait(ctx context.Context, workflowID types.WorkflowID, entry Entry, input map[string]any, wait time.Duration, opts ...InvokeOption) (types.Result, error) {
	if workflowID == "" {
		return types.Result{}, errors.New("xflow: InvokeAndWait requires a workflow id")
	}
	if entry.nodeName == "" {
		return types.Result{}, errors.New("entry node name is required")
	}
	return r.submitAndWait(ctx, workflowID, entry.nodeName, input, nil, wait, opts...)
}

// RemoteWaitOutcome is what a bounded execute hold reports. TimedOut is true
// when the server's hold expired with the execution still running: the
// execution exists (ExecutionID is set), but no detail satisfied the wait.
// Detail is nil in that case.
type RemoteWaitOutcome struct {
	ExecutionID types.ExecutionID
	Status      types.ExecutionStatus
	TimedOut    bool
	Detail      *engine.ExecutionDetail
}

// SubmitWithWait is Submit with the server's ?wait= hold, bounded by wait. A
// terminal or suspended execution comes back as Detail; an expired hold comes
// back as TimedOut with the execution's current status, so the caller can
// report the execution id instead of losing it to a timeout.
func (r *Remote) SubmitWithWait(ctx context.Context, workflowID types.WorkflowID, params map[string]any, wait time.Duration, opts ...InvokeOption) (RemoteWaitOutcome, error) {
	if workflowID == "" {
		return RemoteWaitOutcome{}, errors.New("xflow: SubmitWithWait requires a workflow id")
	}
	return r.submitWithWait(ctx, workflowID, "", nil, params, wait, opts...)
}

// InvokeWithWait is Invoke with the server's ?wait= hold; see SubmitWithWait.
func (r *Remote) InvokeWithWait(ctx context.Context, workflowID types.WorkflowID, entry Entry, input map[string]any, wait time.Duration, opts ...InvokeOption) (RemoteWaitOutcome, error) {
	if workflowID == "" {
		return RemoteWaitOutcome{}, errors.New("xflow: InvokeWithWait requires a workflow id")
	}
	if entry.nodeName == "" {
		return RemoteWaitOutcome{}, errors.New("entry node name is required")
	}
	return r.submitWithWait(ctx, workflowID, entry.nodeName, input, nil, wait, opts...)
}

func (r *Remote) submitWithWait(ctx context.Context, workflowID types.WorkflowID, entry string, input, params map[string]any, wait time.Duration, opts ...InvokeOption) (RemoteWaitOutcome, error) {
	if wait <= 0 {
		return RemoteWaitOutcome{}, errors.New("xflow: the wait must be positive")
	}
	if wait > shortWaitMax {
		wait = shortWaitMax
	}
	cfg, key, err := r.prepareExecute(opts...)
	if err != nil {
		return RemoteWaitOutcome{}, err
	}
	env, err := r.send(ctx, remoteRequest{
		method: http.MethodPost,
		path:   "/v1/workflows/" + url.PathEscape(string(workflowID)) + "/execute?wait=" + url.QueryEscape(wait.String()),
		body: remoteExecuteRequest{
			Entry: entry, Input: input, Params: params, Test: cfg.testRun, Version: cfg.workflowVersion,
		},
		headers:        map[string]string{"Idempotency-Key": key},
		retryTransport: true,
		// The execute hold is a long poll; the ordinary request timeout would
		// cut it short at 30s.
		noTimeout: true,
	})
	if err != nil {
		return RemoteWaitOutcome{}, err
	}
	var head struct {
		ExecutionID types.ExecutionID     `json:"execution_id"`
		Status      types.ExecutionStatus `json:"status"`
		TimedOut    bool                  `json:"timed_out"`
	}
	if err := json.Unmarshal(env.envelope.Data, &head); err != nil {
		return RemoteWaitOutcome{}, fmt.Errorf("xflow: decode execute response: %w", err)
	}
	if head.ExecutionID == "" {
		return RemoteWaitOutcome{}, errors.New("xflow: execute response carried no execution id")
	}
	if env.status == http.StatusAccepted || head.TimedOut {
		return RemoteWaitOutcome{ExecutionID: head.ExecutionID, Status: head.Status, TimedOut: true}, nil
	}
	var detail engine.ExecutionDetail
	if err := json.Unmarshal(env.envelope.Data, &detail); err != nil {
		return RemoteWaitOutcome{}, fmt.Errorf("xflow: decode execution detail: %w", err)
	}
	if detail.ExecutionID == "" {
		detail.ExecutionID = head.ExecutionID
	}
	if detail.Status == "" {
		detail.Status = head.Status
	}
	if !types.IsTerminalExecutionStatus(detail.Status) && !detailHasSuspendedNode(detail) {
		// An older server ignored ?wait= and answered the plain submission.
		// Finish the hold on the wait route so the caller still gets the
		// bounded behavior it asked for.
		waited, timedOut, err := r.WaitUntil(ctx, head.ExecutionID, waitUntilSuspended, wait)
		if err != nil {
			return RemoteWaitOutcome{}, err
		}
		if timedOut {
			return RemoteWaitOutcome{ExecutionID: head.ExecutionID, Status: waited.Status, TimedOut: true}, nil
		}
		return RemoteWaitOutcome{ExecutionID: head.ExecutionID, Status: waited.Status, Detail: &waited}, nil
	}
	return RemoteWaitOutcome{ExecutionID: head.ExecutionID, Status: detail.Status, Detail: &detail}, nil
}

func (r *Remote) submit(ctx context.Context, workflowID types.WorkflowID, entry string, input, params map[string]any, opts ...InvokeOption) (remoteSubmissionResult, error) {
	cfg, key, err := r.prepareExecute(opts...)
	if err != nil {
		return remoteSubmissionResult{}, err
	}
	env, err := r.send(ctx, remoteRequest{
		method: http.MethodPost,
		path:   "/v1/workflows/" + url.PathEscape(string(workflowID)) + "/execute",
		body: remoteExecuteRequest{
			Entry: entry, Input: input, Params: params, Test: cfg.testRun, Version: cfg.workflowVersion,
		},
		headers:        map[string]string{"Idempotency-Key": key},
		retryTransport: true,
	})
	if err != nil {
		return remoteSubmissionResult{}, err
	}
	var out remoteSubmissionResult
	if err := json.Unmarshal(env.envelope.Data, &out); err != nil {
		return remoteSubmissionResult{}, fmt.Errorf("xflow: decode execute response: %w", err)
	}
	return out, nil
}

func (r *Remote) submitAndWait(ctx context.Context, workflowID types.WorkflowID, entry string, input, params map[string]any, wait time.Duration, opts ...InvokeOption) (types.Result, error) {
	cfg, key, err := r.prepareExecute(opts...)
	if err != nil {
		return types.Result{}, err
	}
	if wait < 0 {
		return types.Result{}, errors.New("xflow: wait must not be negative")
	}
	if wait > shortWaitMax {
		wait = shortWaitMax
	}
	path := "/v1/workflows/" + url.PathEscape(string(workflowID)) + "/execute"
	if wait > 0 {
		path += "?wait=" + url.QueryEscape(wait.String())
	}
	env, err := r.send(ctx, remoteRequest{
		method: http.MethodPost,
		path:   path,
		body: remoteExecuteRequest{
			Entry: entry, Input: input, Params: params, Test: cfg.testRun, Version: cfg.workflowVersion,
		},
		headers:        map[string]string{"Idempotency-Key": key},
		retryTransport: true,
		// A ?wait= execute is a hold; the ordinary request timeout would cut it
		// short at 30s.
		noTimeout: wait > 0,
	})
	if err != nil {
		return types.Result{}, err
	}
	var submitted struct {
		ExecutionID types.ExecutionID     `json:"execution_id"`
		Status      types.ExecutionStatus `json:"status"`
		TimedOut    bool                  `json:"timed_out"`
	}
	if err := json.Unmarshal(env.envelope.Data, &submitted); err != nil {
		return types.Result{}, fmt.Errorf("xflow: decode execute response: %w", err)
	}
	if submitted.ExecutionID == "" {
		return types.Result{}, errors.New("xflow: execute response carried no execution id")
	}
	if env.status == http.StatusAccepted || submitted.TimedOut {
		return r.Wait(ctx, submitted.ExecutionID)
	}
	var detail engine.ExecutionDetail
	if err := json.Unmarshal(env.envelope.Data, &detail); err == nil {
		if types.IsTerminalExecutionStatus(detail.Status) || detailHasSuspendedNode(detail) {
			return resultFromDetail(detail), nil
		}
	}
	// Either the hold expired without reaching the requested state, or this is
	// an older server that ignored ?wait=. Fall back to the wait route.
	return r.Wait(ctx, submitted.ExecutionID)
}

func detailHasSuspendedNode(detail engine.ExecutionDetail) bool {
	for _, node := range detail.Nodes {
		if node.Status == types.NodeStatusSuspended || node.Status == types.NodeStatusWaiting {
			return true
		}
	}
	return false
}

// prepareExecute applies the shared InvokeOptions and mints the Idempotency-Key.
func (r *Remote) prepareExecute(opts ...InvokeOption) (*invokeConfig, string, error) {
	cfg := &invokeConfig{}
	for _, opt := range opts {
		opt(cfg)
	}
	if err := checkRemoteInvokeOptions(cfg); err != nil {
		return nil, "", err
	}
	key := cfg.idempotencyKey
	if key == "" {
		var err error
		key, err = remoteIdempotencyKey()
		if err != nil {
			return nil, "", err
		}
	}
	return cfg, key, nil
}

// shortWaitMax mirrors the server's ?wait= cap.
const shortWaitMax = 60 * time.Second

// remoteIdempotencyKey returns a fresh key: 128 bits of crypto/rand as 32 hex
// characters, the shape the design specifies. Collision is not a concern at
// this width, and the key is scoped server-side to one workflow, so a
// collision across workflows would not matter either.
func remoteIdempotencyKey() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("xflow: generate idempotency key: %w", err)
	}
	return hex.EncodeToString(b[:]), nil
}

// checkRemoteInvokeOptions refuses the InvokeOptions the HTTP execute route has
// no field for. Each message names the option, so a caller that expected it to
// work learns which call it cannot make remotely instead of getting a run
// whose TTL or runtime differs from the request.
func checkRemoteInvokeOptions(cfg *invokeConfig) error {
	switch {
	case cfg.execTTL > 0:
		return errors.New("xflow: WithExecutionTTL has no remote equivalent: the execute route carries no execution TTL")
	case cfg.runtime != nil:
		return errors.New("xflow: WithRuntime has no remote equivalent: the execute route carries no runtime payload")
	case cfg.traceID != "" || cfg.spanID != "":
		return errors.New("xflow: WithTraceID has no remote equivalent: trace context travels in HTTP headers, not in the execute body")
	}
	return nil
}

// remoteWaitHold is the hold Wait asks the server for on each request.
//
// The route's own default is 5s, which would turn a long wait into a stream of
// requests; its cap is 10m, which would make ctx cancellation wait out the
// hold before it is noticed. 30s is the design's recommended middle: few
// requests, prompt cancellation at the next boundary.
const remoteWaitHold = 30 * time.Second

// Wait blocks until the execution reaches a terminal state or ctx is canceled.
//
// It is a loop over the server's wait route (GET /v1/executions/{id}/wait):
// 200 carries the terminal detail, 202 means the server's hold expired with
// the execution still running, and the loop asks again. Cancellation is
// promptly visible: the in-flight request is aborted by ctx, and ctx.Err() is
// what the caller gets.
//
// The result is rebuilt through resultFromDetail, the same conversion the
// embedded engine's Wait applies to the same detail — so a remote wait and a
// local wait return the same Result shape for the same execution.
func (r *Remote) Wait(ctx context.Context, id types.ExecutionID) (types.Result, error) {
	if id == "" {
		return types.Result{}, errors.New("xflow: Wait requires an execution id")
	}
	for {
		if err := ctx.Err(); err != nil {
			return types.Result{}, err
		}
		env, err := r.send(ctx, remoteRequest{
			method:         http.MethodGet,
			path:           "/v1/executions/" + url.PathEscape(string(id)) + "/wait?timeout=" + url.QueryEscape(remoteWaitHold.String()),
			noTimeout:      true,
			retryTransport: true,
		})
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return types.Result{}, ctxErr
			}
			return types.Result{}, err
		}
		if env.status == http.StatusAccepted {
			continue
		}
		var detail engine.ExecutionDetail
		if err := json.Unmarshal(env.envelope.Data, &detail); err != nil {
			return types.Result{}, fmt.Errorf("xflow: decode wait response: %w", err)
		}
		if !types.IsTerminalExecutionStatus(detail.Status) {
			// A 200 that is not terminal should not happen (the route writes
			// 200 only for a terminal detail). Treating it as terminal would
			// hand the caller a Result that claims a finished execution, so
			// the loop asks again instead.
			continue
		}
		return resultFromDetail(detail), nil
	}
}

// WaitUntil is Wait with two explicit knobs: what satisfies the wait, and how
// long one request may hold.
//
// until is "terminal" (the default behavior of Wait), or "suspended", which
// also returns as soon as any node of the execution is suspended or waiting —
// the state an approval or external-event workflow parks in. A terminal
// execution satisfies both.
//
// timeout bounds the server-side hold, not the whole call: the route answers
// 202 with the execution's current status when the hold expires, which is
// reported as timedOut=true and a detail carrying ExecutionID and Status only.
// The server caps the hold at 10 minutes; a larger timeout is clamped here so a
// client cannot ask for a hold the server would silently shorten.
func (r *Remote) WaitUntil(ctx context.Context, id types.ExecutionID, until string, timeout time.Duration) (engine.ExecutionDetail, bool, error) {
	if id == "" {
		return engine.ExecutionDetail{}, false, errors.New("xflow: WaitUntil requires an execution id")
	}
	switch until {
	case "", waitUntilTerminal:
		until = waitUntilTerminal
	case waitUntilSuspended:
	default:
		return engine.ExecutionDetail{}, false, fmt.Errorf("xflow: WaitUntil until must be %q or %q, got %q", waitUntilTerminal, waitUntilSuspended, until)
	}
	if timeout <= 0 {
		return engine.ExecutionDetail{}, false, errors.New("xflow: WaitUntil requires a positive timeout")
	}
	if timeout > remoteWaitUntilMax {
		timeout = remoteWaitUntilMax
	}
	q := url.Values{}
	q.Set("until", until)
	q.Set("timeout", timeout.String())
	env, err := r.send(ctx, remoteRequest{
		method:         http.MethodGet,
		path:           "/v1/executions/" + url.PathEscape(string(id)) + "/wait?" + q.Encode(),
		noTimeout:      true,
		retryTransport: true,
	})
	if err != nil {
		return engine.ExecutionDetail{}, false, err
	}
	if env.status == http.StatusAccepted {
		var out struct {
			ExecutionID types.ExecutionID     `json:"execution_id"`
			Status      types.ExecutionStatus `json:"status"`
			TimedOut    bool                  `json:"timed_out"`
		}
		if err := json.Unmarshal(env.envelope.Data, &out); err != nil {
			return engine.ExecutionDetail{}, false, fmt.Errorf("xflow: decode wait response: %w", err)
		}
		if out.ExecutionID == "" {
			out.ExecutionID = id
		}
		return engine.ExecutionDetail{ExecutionID: out.ExecutionID, Status: out.Status}, true, nil
	}
	var detail engine.ExecutionDetail
	if err := json.Unmarshal(env.envelope.Data, &detail); err != nil {
		return engine.ExecutionDetail{}, false, fmt.Errorf("xflow: decode wait response: %w", err)
	}
	return detail, false, nil
}

// waitUntilTerminal and waitUntilSuspended mirror the server's ?until= values.
const (
	waitUntilTerminal  = "terminal"
	waitUntilSuspended = "suspended"
)

// remoteWaitUntilMax mirrors the server's ?timeout= cap on the wait route.
const remoteWaitUntilMax = 10 * time.Minute

// StreamExecutionEvents opens GET /v1/executions/{id}/events and exposes the
// Server-Sent Events stream as a channel of engine.ExecutionStreamEvent.
//
// lastEventID resumes strictly after that event; an empty value replays the
// server's retained tail. The channel is closed when the server ends the
// stream (the terminal execution event), the underlying connection ends, or
// ctx is canceled. A failure to establish the stream is returned as an error;
// a mid-stream transport failure closes the channel — the caller reconnects
// with the last id it received.
func (r *Remote) StreamExecutionEvents(ctx context.Context, executionID types.ExecutionID, lastEventID string) (<-chan engine.ExecutionStreamEvent, error) {
	if executionID == "" {
		return nil, errors.New("xflow: StreamExecutionEvents requires an execution id")
	}
	path := "/v1/executions/" + url.PathEscape(string(executionID)) + "/events"
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, r.endpoint+path, nil)
	if err != nil {
		return nil, fmt.Errorf("xflow: build event stream request: %w", err)
	}
	httpReq.Header.Set("Accept", "text/event-stream")
	if r.token != "" {
		httpReq.Header.Set("Authorization", "Bearer "+r.token)
	}
	if lastEventID != "" {
		httpReq.Header.Set("Last-Event-ID", lastEventID)
	}

	resp, err := r.client.Do(httpReq)
	if err != nil {
		return nil, &remoteTransportError{err: fmt.Errorf("xflow: remote GET %s: %w", path, err)}
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		defer resp.Body.Close()
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		var env remoteEnvelope
		decoded := json.Unmarshal(raw, &env) == nil && env.Code != ""
		return nil, remoteErrorFrom(resp, raw, decoded, env)
	}
	if contentType := resp.Header.Get("Content-Type"); !strings.HasPrefix(contentType, "text/event-stream") {
		_ = resp.Body.Close()
		return nil, &RemoteError{
			Status:  resp.StatusCode,
			Message: fmt.Sprintf("unexpected event stream content type %q", contentType),
		}
	}

	out := make(chan engine.ExecutionStreamEvent, 16)
	go func() {
		defer close(out)
		defer resp.Body.Close()
		readRemoteSSE(ctx, resp.Body, out)
	}()
	return out, nil
}

// readRemoteSSE parses SSE frames (id/event/data, comments and blank-line
// dispatch) and forwards each event until the body or ctx ends.
func readRemoteSSE(ctx context.Context, body io.Reader, out chan<- engine.ExecutionStreamEvent) {
	reader := bufio.NewReader(body)
	var id, eventName string
	var data []string

	dispatch := func() bool {
		if len(data) == 0 {
			return true
		}
		payload := strings.Join(data, "\n")
		var event engine.ExecutionStreamEvent
		if err := json.Unmarshal([]byte(payload), &event); err != nil {
			return true // a malformed frame is dropped; the stream stays live
		}
		if event.ID == "" {
			event.ID = id
		}
		if event.Type == "" && eventName != "" {
			event.Type = engine.ExecutionStreamEventType(eventName)
		}
		select {
		case out <- event:
			return true
		case <-ctx.Done():
			return false
		}
	}

	for {
		line, readErr := reader.ReadString('\n')
		if len(line) > 0 {
			line = strings.TrimRight(line, "\r\n")
			switch {
			case line == "":
				if !dispatch() {
					return
				}
				id, eventName, data = "", "", nil
			case strings.HasPrefix(line, ":"):
				// keepalive comment
			case strings.HasPrefix(line, "id:"):
				id = strings.TrimSpace(line[len("id:"):])
			case strings.HasPrefix(line, "event:"):
				eventName = strings.TrimSpace(line[len("event:"):])
			case strings.HasPrefix(line, "data:"):
				data = append(data, strings.TrimPrefix(line[len("data:"):], " "))
			}
		}
		if readErr != nil {
			// A frame that ended without a trailing blank line is still a frame.
			if len(data) > 0 {
				dispatch()
			}
			return
		}
		select {
		case <-ctx.Done():
			return
		default:
		}
	}
}

// Inspect returns execution and node status details for audit and UI flows.
//
// The GET route has no node-selection parameter: the server always returns the
// whole graph's view, so when nodeNames are given the filtering happens here,
// on that same snapshot. The result is what Engine.Inspect documents — the
// named nodes only, latest state — fetched with one request either way, with
// one difference: a name with no row in the snapshot is DROPPED here, where
// Engine.Inspect builds a placeholder row for it (pending, no output), because
// the embedded side knows the graph and can tell "not run yet" from "not a
// node", while this side sees only the rows the server sent. A caller that
// needs one row per requested name must fill the gaps itself.
func (r *Remote) Inspect(ctx context.Context, id types.ExecutionID, nodeNames ...string) (engine.ExecutionDetail, error) {
	if id == "" {
		return engine.ExecutionDetail{}, errors.New("xflow: Inspect requires an execution id")
	}
	env, err := r.send(ctx, remoteRequest{
		method:         http.MethodGet,
		path:           "/v1/executions/" + url.PathEscape(string(id)),
		retryTransport: true,
	})
	if err != nil {
		return engine.ExecutionDetail{}, err
	}
	var detail engine.ExecutionDetail
	if err := json.Unmarshal(env.envelope.Data, &detail); err != nil {
		return engine.ExecutionDetail{}, fmt.Errorf("xflow: decode execution detail: %w", err)
	}
	if len(nodeNames) == 0 {
		return detail, nil
	}
	wanted := make(map[string]bool, len(nodeNames))
	for _, n := range nodeNames {
		wanted[n] = true
	}
	kept := make([]engine.NodeDetail, 0, len(nodeNames))
	for _, n := range detail.Nodes {
		if wanted[n.Name] {
			kept = append(kept, n)
		}
	}
	detail.Nodes = kept
	return detail, nil
}

// InspectOptions selects the optional projections of InspectWithOptions.
//
// The zero value is exactly Inspect's payload. Include accepts the HTTP
// selector tokens "inputs" and "history"; Nodes is the server-side node filter.
type InspectOptions struct {
	Nodes   []string
	Include []string
}

// InspectWithOptions fetches an execution with the opt-in diagnostic
// projections. Unknown Include tokens are refused by the server with 400
// invalid_include; the client does not silently drop them.
func (r *Remote) InspectWithOptions(ctx context.Context, id types.ExecutionID, opts InspectOptions) (engine.ExecutionDetail, error) {
	if id == "" {
		return engine.ExecutionDetail{}, errors.New("xflow: InspectWithOptions requires an execution id")
	}
	path := "/v1/executions/" + url.PathEscape(string(id))
	q := url.Values{}
	if len(opts.Nodes) > 0 {
		q.Set("nodes", strings.Join(opts.Nodes, ","))
	}
	if len(opts.Include) > 0 {
		q.Set("include", strings.Join(opts.Include, ","))
	}
	if encoded := q.Encode(); encoded != "" {
		path += "?" + encoded
	}
	env, err := r.send(ctx, remoteRequest{method: http.MethodGet, path: path, retryTransport: true})
	if err != nil {
		return engine.ExecutionDetail{}, err
	}
	var detail engine.ExecutionDetail
	if err := json.Unmarshal(env.envelope.Data, &detail); err != nil {
		return engine.ExecutionDetail{}, fmt.Errorf("xflow: decode execution detail: %w", err)
	}
	return detail, nil
}

// RemoteChildExecution is one row of GET /v1/executions/{id}/children.
type RemoteChildExecution struct {
	ExecutionID types.ExecutionID     `json:"execution_id"`
	WorkflowID  types.WorkflowID      `json:"workflow_id"`
	Status      types.ExecutionStatus `json:"status"`
	TriggerKind string                `json:"trigger_kind"`
	ParentNode  string                `json:"parent_node"`
	RerunFrom   string                `json:"rerun_from"`
	CreatedAt   *time.Time            `json:"created_at"`
	FinishedAt  *time.Time            `json:"finished_at"`
}

// RemoteChildExecutionPage is one page of a parent's children plus the total
// permitted set.
type RemoteChildExecutionPage struct {
	Children []RemoteChildExecution
	Total    int
	Page     int
	PageSize int
}

// ListChildExecutions returns one page of an execution's children — the merged
// live and durable view. Page is 1-based; pageSize <= 0 lets the server apply
// its default.
func (r *Remote) ListChildExecutions(ctx context.Context, parentID types.ExecutionID, page, pageSize int) (RemoteChildExecutionPage, error) {
	if parentID == "" {
		return RemoteChildExecutionPage{}, errors.New("xflow: ListChildExecutions requires an execution id")
	}
	q := url.Values{}
	if page > 0 {
		q.Set("page", strconv.Itoa(page))
	}
	if pageSize > 0 {
		q.Set("page_size", strconv.Itoa(pageSize))
	}
	path := "/v1/executions/" + url.PathEscape(string(parentID)) + "/children"
	if encoded := q.Encode(); encoded != "" {
		path += "?" + encoded
	}
	env, err := r.send(ctx, remoteRequest{method: http.MethodGet, path: path, retryTransport: true})
	if err != nil {
		return RemoteChildExecutionPage{}, err
	}
	var out struct {
		Children []RemoteChildExecution `json:"children"`
		Total    int                    `json:"total"`
		Page     int                    `json:"page"`
		PageSize int                    `json:"page_size"`
	}
	if err := json.Unmarshal(env.envelope.Data, &out); err != nil {
		return RemoteChildExecutionPage{}, fmt.Errorf("xflow: decode child executions: %w", err)
	}
	return RemoteChildExecutionPage{Children: out.Children, Total: out.Total, Page: out.Page, PageSize: out.PageSize}, nil
}

// InspectNodes returns an execution detail with the named nodes only, filtered
// server-side via ?nodes=a,b. When no names are given it behaves like Inspect
// with no filter.
func (r *Remote) InspectNodes(ctx context.Context, id types.ExecutionID, nodeNames ...string) (engine.ExecutionDetail, error) {
	if id == "" {
		return engine.ExecutionDetail{}, errors.New("xflow: InspectNodes requires an execution id")
	}
	path := "/v1/executions/" + url.PathEscape(string(id))
	if len(nodeNames) > 0 {
		q := url.Values{}
		q.Set("nodes", strings.Join(nodeNames, ","))
		path += "?" + q.Encode()
	}
	env, err := r.send(ctx, remoteRequest{method: http.MethodGet, path: path, retryTransport: true})
	if err != nil {
		return engine.ExecutionDetail{}, err
	}
	var detail engine.ExecutionDetail
	if err := json.Unmarshal(env.envelope.Data, &detail); err != nil {
		return engine.ExecutionDetail{}, fmt.Errorf("xflow: decode execution detail: %w", err)
	}
	return detail, nil
}

// InlineExecuteRequest is the body of POST /v1/workflows/execute: compile an
// anonymous definition and run it immediately.
type InlineExecuteRequest struct {
	Entry          string
	Input          map[string]any
	Params         map[string]any
	Test           bool
	IdempotencyKey string
}

// ExecuteInline compiles def and starts an execution, without registering the
// definition first.
func (r *Remote) ExecuteInline(ctx context.Context, def *types.WorkflowDef, req InlineExecuteRequest) (InvokeResult, error) {
	if def == nil {
		return InvokeResult{}, errors.New("xflow: ExecuteInline requires a definition")
	}
	key := req.IdempotencyKey
	if key == "" {
		var err error
		key, err = remoteIdempotencyKey()
		if err != nil {
			return InvokeResult{}, err
		}
	}
	body := struct {
		Workflow *types.WorkflowDef `json:"workflow"`
		Entry    string             `json:"entry,omitempty"`
		Input    map[string]any     `json:"input,omitempty"`
		Params   map[string]any     `json:"params,omitempty"`
		Test     bool               `json:"test,omitempty"`
	}{Workflow: def, Entry: req.Entry, Input: req.Input, Params: req.Params, Test: req.Test}
	env, err := r.send(ctx, remoteRequest{
		method:         http.MethodPost,
		path:           "/v1/workflows/execute",
		body:           body,
		headers:        map[string]string{"Idempotency-Key": key},
		retryTransport: true,
	})
	if err != nil {
		return InvokeResult{}, err
	}
	var out remoteSubmissionResult
	if err := json.Unmarshal(env.envelope.Data, &out); err != nil {
		return InvokeResult{}, fmt.Errorf("xflow: decode execute response: %w", err)
	}
	return InvokeResult{
		ExecutionID:   out.ExecutionID,
		Status:        out.Status,
		QueuePosition: out.QueuePosition,
		Duplicate:     out.Duplicate,
	}, nil
}

// RemoteWorkflowQuery narrows ListWorkflows. The zero value pages from the start
// with the server's default page size.
type RemoteWorkflowQuery struct {
	Q        string
	Page     int
	PageSize int
	Include  string
	Window   string
}

// RemoteLatestExecution is one workflow row's latest execution summary.
type RemoteLatestExecution struct {
	ExecutionID types.ExecutionID     `json:"execution_id"`
	Status      types.ExecutionStatus `json:"status"`
	CreatedAt   time.Time             `json:"created_at"`
	UpdatedAt   time.Time             `json:"updated_at"`
}

// RemoteWorkflow is one row of GET /v1/workflows.
type RemoteWorkflow struct {
	ID               string                 `json:"id"`
	Name             string                 `json:"name"`
	Version          string                 `json:"version"`
	DefinitionHash   string                 `json:"definition_hash"`
	RegistryRevision uint64                 `json:"registry_revision"`
	Description      string                 `json:"description,omitempty"`
	Triggers         []string               `json:"triggers"`
	CronExpressions  []string               `json:"cron_expressions,omitempty"`
	LatestExecution  *RemoteLatestExecution `json:"latest_execution,omitempty"`
	UpdatedAt        *time.Time             `json:"updated_at,omitempty"`
}

// RemoteWorkflowPage is one page of the workflow collection.
type RemoteWorkflowPage struct {
	Workflows []RemoteWorkflow
	Total     int
}

// ListWorkflows returns one page of this token's namespace's workflows. The
// optional query narrows the page; omitting it starts from the first page.
func (r *Remote) ListWorkflows(ctx context.Context, queries ...RemoteWorkflowQuery) (RemoteWorkflowPage, error) {
	var query RemoteWorkflowQuery
	if len(queries) > 0 {
		query = queries[0]
	}
	q := url.Values{}
	if query.Q != "" {
		q.Set("q", query.Q)
	}
	if query.Page > 0 {
		q.Set("page", strconv.Itoa(query.Page))
	}
	if query.PageSize > 0 {
		q.Set("page_size", strconv.Itoa(query.PageSize))
	}
	if query.Include != "" {
		q.Set("include", query.Include)
	}
	if query.Window != "" {
		q.Set("window", query.Window)
	}
	path := "/v1/workflows"
	if encoded := q.Encode(); encoded != "" {
		path += "?" + encoded
	}
	env, err := r.send(ctx, remoteRequest{method: http.MethodGet, path: path, retryTransport: true})
	if err != nil {
		return RemoteWorkflowPage{}, err
	}
	var out struct {
		List  []RemoteWorkflow `json:"list"`
		Total int              `json:"total"`
	}
	if err := json.Unmarshal(env.envelope.Data, &out); err != nil {
		return RemoteWorkflowPage{}, fmt.Errorf("xflow: decode workflow list: %w", err)
	}
	return RemoteWorkflowPage{Workflows: out.List, Total: out.Total}, nil
}

// GetWorkflow reads one workflow. The optional first argument is view (full,
// summary or def); the optional second is version. When version is non-empty,
// that version is read (the current one is served by the live record). The
// payload is returned raw because the three views have different shapes.
func (r *Remote) GetWorkflow(ctx context.Context, id types.WorkflowID, opts ...string) (json.RawMessage, error) {
	if id == "" {
		return nil, errors.New("xflow: GetWorkflow requires a workflow id")
	}
	var view, version string
	if len(opts) > 0 {
		view = opts[0]
	}
	if len(opts) > 1 {
		version = opts[1]
	}
	path := "/v1/workflows/" + url.PathEscape(string(id))
	if version != "" && version != "current" {
		path += "/versions/" + url.PathEscape(version)
	}
	q := url.Values{}
	if view != "" {
		q.Set("view", view)
	}
	if encoded := q.Encode(); encoded != "" {
		path += "?" + encoded
	}
	env, err := r.send(ctx, remoteRequest{method: http.MethodGet, path: path, retryTransport: true})
	if err != nil {
		return nil, err
	}
	return append(json.RawMessage(nil), env.envelope.Data...), nil
}

// RemoteWorkflowVersion is one row of a workflow's version history.
type RemoteWorkflowVersion struct {
	Version          string `json:"version"`
	DefinitionHash   string `json:"definition_hash"`
	RegistryRevision uint64 `json:"registry_revision"`
	Current          bool   `json:"current"`
	Archived         bool   `json:"archived"`
}

// RemoteWorkflowVersionPage is one page of version history.
type RemoteWorkflowVersionPage struct {
	Versions []RemoteWorkflowVersion
	Total    int
}

// ListWorkflowVersions returns the version history of one workflow.
func (r *Remote) ListWorkflowVersions(ctx context.Context, id types.WorkflowID) (RemoteWorkflowVersionPage, error) {
	if id == "" {
		return RemoteWorkflowVersionPage{}, errors.New("xflow: ListWorkflowVersions requires a workflow id")
	}
	env, err := r.send(ctx, remoteRequest{
		method:         http.MethodGet,
		path:           "/v1/workflows/" + url.PathEscape(string(id)) + "/versions",
		retryTransport: true,
	})
	if err != nil {
		return RemoteWorkflowVersionPage{}, err
	}
	var out struct {
		List  []RemoteWorkflowVersion `json:"list"`
		Total int                     `json:"total"`
	}
	if err := json.Unmarshal(env.envelope.Data, &out); err != nil {
		return RemoteWorkflowVersionPage{}, fmt.Errorf("xflow: decode workflow versions: %w", err)
	}
	return RemoteWorkflowVersionPage{Versions: out.List, Total: out.Total}, nil
}

// GetWorkflowVersion reads one published version of a workflow.
func (r *Remote) GetWorkflowVersion(ctx context.Context, id types.WorkflowID, version string) (json.RawMessage, error) {
	if id == "" {
		return nil, errors.New("xflow: GetWorkflowVersion requires a workflow id")
	}
	if version == "" {
		return nil, errors.New("xflow: GetWorkflowVersion requires a version")
	}
	env, err := r.send(ctx, remoteRequest{
		method:         http.MethodGet,
		path:           "/v1/workflows/" + url.PathEscape(string(id)) + "/versions/" + url.PathEscape(version),
		retryTransport: true,
	})
	if err != nil {
		return nil, err
	}
	return append(json.RawMessage(nil), env.envelope.Data...), nil
}

// RemoteWorkflowRollback is the result of POST /v1/workflows/{id}/rollback.
type RemoteWorkflowRollback struct {
	WorkflowID types.WorkflowID `json:"workflow_id"`
	Version    string           `json:"version"`
	Unchanged  bool             `json:"unchanged"`
}

// RollbackWorkflow installs a retired version as the workflow's current record.
func (r *Remote) RollbackWorkflow(ctx context.Context, id types.WorkflowID, version string) (RemoteWorkflowRollback, error) {
	if id == "" {
		return RemoteWorkflowRollback{}, errors.New("xflow: RollbackWorkflow requires a workflow id")
	}
	env, err := r.send(ctx, remoteRequest{
		method: http.MethodPost,
		path:   "/v1/workflows/" + url.PathEscape(string(id)) + "/rollback",
		body: struct {
			Version string `json:"version,omitempty"`
		}{Version: version},
	})
	if err != nil {
		return RemoteWorkflowRollback{}, err
	}
	var out RemoteWorkflowRollback
	if err := json.Unmarshal(env.envelope.Data, &out); err != nil {
		return RemoteWorkflowRollback{}, fmt.Errorf("xflow: decode rollback response: %w", err)
	}
	return out, nil
}

// RemoteWorkflowDraft is one row of the workflow draft approval flow
// (POST/GET /v1/workflows/{id}/drafts). Definition, EditorMetadata and
// ValidationReport are raw JSON because the server stores and returns the
// definition as submitted; Status is one of pending_review, approved, rejected
// or published.
type RemoteWorkflowDraft struct {
	DraftID          string           `json:"draft_id"`
	WorkflowID       types.WorkflowID `json:"workflow_id"`
	Namespace        string           `json:"namespace"`
	Status           string           `json:"status"`
	Definition       json.RawMessage  `json:"definition"`
	EditorMetadata   json.RawMessage  `json:"editor_metadata,omitempty"`
	ValidationReport json.RawMessage  `json:"validation_report,omitempty"`
	Author           string           `json:"author"`
	Comment          string           `json:"comment,omitempty"`
	Reviewer         string           `json:"reviewer,omitempty"`
	ReviewComment    string           `json:"review_comment,omitempty"`
	ReviewedAt       *time.Time       `json:"reviewed_at,omitempty"`
	PublishedVersion string           `json:"published_version,omitempty"`
	PublishedAt      *time.Time       `json:"published_at,omitempty"`
	CreatedAt        time.Time        `json:"created_at"`
	UpdatedAt        time.Time        `json:"updated_at"`
}

// RemoteWorkflowDraftPage is one page of a workflow's drafts.
type RemoteWorkflowDraftPage struct {
	Drafts   []RemoteWorkflowDraft
	Total    int64
	Page     int
	PageSize int
}

// RemoteWorkflowDraftPublish is the result of publishing an approved draft:
// the settled draft and the registration result.
type RemoteWorkflowDraftPublish struct {
	Draft    RemoteWorkflowDraft `json:"draft"`
	Workflow json.RawMessage     `json:"workflow"`
}

// CreateWorkflowDraft proposes a definition for workflowID. The server
// validates it strictly, records the validation report, and parks it in
// pending_review; nothing becomes live. editorMetadata may be nil. A validation
// failure is returned as a *RemoteError with code workflow_validation_failed
// and the diagnostics in Details.
func (r *Remote) CreateWorkflowDraft(ctx context.Context, workflowID types.WorkflowID, def *types.WorkflowDef, editorMetadata any, comment string) (RemoteWorkflowDraft, error) {
	if workflowID == "" {
		return RemoteWorkflowDraft{}, errors.New("xflow: CreateWorkflowDraft requires a workflow id")
	}
	if def == nil {
		return RemoteWorkflowDraft{}, errors.New("xflow: CreateWorkflowDraft requires a definition")
	}
	body := map[string]any{"definition": def}
	if editorMetadata != nil {
		body["editor_metadata"] = editorMetadata
	}
	if comment != "" {
		body["comment"] = comment
	}
	env, err := r.send(ctx, remoteRequest{
		method: http.MethodPost,
		path:   "/v1/workflows/" + url.PathEscape(string(workflowID)) + "/drafts",
		body:   body,
	})
	if err != nil {
		return RemoteWorkflowDraft{}, err
	}
	var out RemoteWorkflowDraft
	if err := json.Unmarshal(env.envelope.Data, &out); err != nil {
		return RemoteWorkflowDraft{}, fmt.Errorf("xflow: decode workflow draft: %w", err)
	}
	return out, nil
}

// ListWorkflowDrafts returns one page of a workflow's drafts, newest first.
// status is optional and must be empty or one of the four statuses.
func (r *Remote) ListWorkflowDrafts(ctx context.Context, workflowID types.WorkflowID, status string, page, pageSize int) (RemoteWorkflowDraftPage, error) {
	if workflowID == "" {
		return RemoteWorkflowDraftPage{}, errors.New("xflow: ListWorkflowDrafts requires a workflow id")
	}
	q := url.Values{}
	if status != "" {
		q.Set("status", status)
	}
	if page > 0 {
		q.Set("page", strconv.Itoa(page))
	}
	if pageSize > 0 {
		q.Set("page_size", strconv.Itoa(pageSize))
	}
	path := "/v1/workflows/" + url.PathEscape(string(workflowID)) + "/drafts"
	if encoded := q.Encode(); encoded != "" {
		path += "?" + encoded
	}
	env, err := r.send(ctx, remoteRequest{method: http.MethodGet, path: path, retryTransport: true})
	if err != nil {
		return RemoteWorkflowDraftPage{}, err
	}
	var out struct {
		Drafts   []RemoteWorkflowDraft `json:"drafts"`
		Total    int64                 `json:"total"`
		Page     int                   `json:"page"`
		PageSize int                   `json:"page_size"`
	}
	if err := json.Unmarshal(env.envelope.Data, &out); err != nil {
		return RemoteWorkflowDraftPage{}, fmt.Errorf("xflow: decode workflow drafts: %w", err)
	}
	return RemoteWorkflowDraftPage{Drafts: out.Drafts, Total: out.Total, Page: out.Page, PageSize: out.PageSize}, nil
}

// GetWorkflowDraft reads one draft. A wrong workflow id or namespace is the
// same 404 as an absent draft.
func (r *Remote) GetWorkflowDraft(ctx context.Context, workflowID types.WorkflowID, draftID string) (RemoteWorkflowDraft, error) {
	if workflowID == "" || draftID == "" {
		return RemoteWorkflowDraft{}, errors.New("xflow: GetWorkflowDraft requires a workflow id and a draft id")
	}
	env, err := r.send(ctx, remoteRequest{
		method:         http.MethodGet,
		path:           workflowDraftPath(workflowID, draftID, ""),
		retryTransport: true,
	})
	if err != nil {
		return RemoteWorkflowDraft{}, err
	}
	var out RemoteWorkflowDraft
	if err := json.Unmarshal(env.envelope.Data, &out); err != nil {
		return RemoteWorkflowDraft{}, fmt.Errorf("xflow: decode workflow draft: %w", err)
	}
	return out, nil
}

// ApproveWorkflowDraft records an approval for a pending draft. The server
// answers 409 workflow_draft_conflict when the draft is no longer pending.
func (r *Remote) ApproveWorkflowDraft(ctx context.Context, workflowID types.WorkflowID, draftID, comment string) (RemoteWorkflowDraft, error) {
	return r.reviewWorkflowDraft(ctx, workflowID, draftID, "approve", comment)
}

// RejectWorkflowDraft records a rejection for a pending draft.
func (r *Remote) RejectWorkflowDraft(ctx context.Context, workflowID types.WorkflowID, draftID, comment string) (RemoteWorkflowDraft, error) {
	return r.reviewWorkflowDraft(ctx, workflowID, draftID, "reject", comment)
}

func (r *Remote) reviewWorkflowDraft(ctx context.Context, workflowID types.WorkflowID, draftID, action, comment string) (RemoteWorkflowDraft, error) {
	if workflowID == "" || draftID == "" {
		return RemoteWorkflowDraft{}, errors.New("xflow: a workflow id and a draft id are required")
	}
	env, err := r.send(ctx, remoteRequest{
		method: http.MethodPost,
		path:   workflowDraftPath(workflowID, draftID, action),
		body: struct {
			Comment string `json:"comment,omitempty"`
		}{Comment: comment},
	})
	if err != nil {
		return RemoteWorkflowDraft{}, err
	}
	var out RemoteWorkflowDraft
	if err := json.Unmarshal(env.envelope.Data, &out); err != nil {
		return RemoteWorkflowDraft{}, fmt.Errorf("xflow: decode workflow draft: %w", err)
	}
	return out, nil
}

// PublishWorkflowDraft installs an approved draft as the workflow's live
// definition. Publishing a draft that is not approved is 409
// workflow_draft_conflict.
func (r *Remote) PublishWorkflowDraft(ctx context.Context, workflowID types.WorkflowID, draftID string) (RemoteWorkflowDraftPublish, error) {
	if workflowID == "" || draftID == "" {
		return RemoteWorkflowDraftPublish{}, errors.New("xflow: PublishWorkflowDraft requires a workflow id and a draft id")
	}
	env, err := r.send(ctx, remoteRequest{
		method: http.MethodPost,
		path:   workflowDraftPath(workflowID, draftID, "publish"),
	})
	if err != nil {
		return RemoteWorkflowDraftPublish{}, err
	}
	var out RemoteWorkflowDraftPublish
	if err := json.Unmarshal(env.envelope.Data, &out); err != nil {
		return RemoteWorkflowDraftPublish{}, fmt.Errorf("xflow: decode workflow draft publish: %w", err)
	}
	return out, nil
}

func workflowDraftPath(workflowID types.WorkflowID, draftID, action string) string {
	path := "/v1/workflows/" + url.PathEscape(string(workflowID)) + "/drafts/" + url.PathEscape(draftID)
	if action != "" {
		path += "/" + action
	}
	return path
}

// RemoteCurrentUser is GET /v1/current-user's verified identity.
type RemoteCurrentUser struct {
	Subject          string   `json:"subject"`
	Namespace        string   `json:"namespace"`
	Scopes           []string `json:"scopes"`
	AllowedWorkflows []string `json:"allowed_workflows,omitempty"`
}

// GetCurrentUser reports who the presented token is, as the server resolved it.
func (r *Remote) GetCurrentUser(ctx context.Context) (RemoteCurrentUser, error) {
	env, err := r.send(ctx, remoteRequest{method: http.MethodGet, path: "/v1/current-user", retryTransport: true})
	if err != nil {
		return RemoteCurrentUser{}, err
	}
	var out RemoteCurrentUser
	if err := json.Unmarshal(env.envelope.Data, &out); err != nil {
		return RemoteCurrentUser{}, fmt.Errorf("xflow: decode current user: %w", err)
	}
	return out, nil
}

// RemoteExecutionStatsQuery is the required window plus optional filters of
// GET /v1/executions/stats. CreatedAfter and CreatedBefore are required by the
// server.
type RemoteExecutionStatsQuery struct {
	CreatedAfter  time.Time
	CreatedBefore time.Time
	WorkflowID    types.WorkflowID
	Bucket        string
}

// RemoteExecutionStats is GET /v1/executions/stats' payload.
type RemoteExecutionStats struct {
	WindowStart    time.Time                       `json:"window_start"`
	WindowEnd      time.Time                       `json:"window_end"`
	Total          int64                           `json:"total"`
	CountsByStatus map[types.ExecutionStatus]int64 `json:"counts_by_status"`
}

// GetExecutionStats returns the bounded status aggregate for the token's
// namespace.
func (r *Remote) GetExecutionStats(ctx context.Context, query RemoteExecutionStatsQuery) (RemoteExecutionStats, error) {
	q := url.Values{}
	q.Set("created_after", query.CreatedAfter.Format(time.RFC3339Nano))
	q.Set("created_before", query.CreatedBefore.Format(time.RFC3339Nano))
	if query.WorkflowID != "" {
		q.Set("workflow_id", string(query.WorkflowID))
	}
	if query.Bucket != "" {
		q.Set("bucket", query.Bucket)
	}
	env, err := r.send(ctx, remoteRequest{method: http.MethodGet, path: "/v1/executions/stats?" + q.Encode(), retryTransport: true})
	if err != nil {
		return RemoteExecutionStats{}, err
	}
	var out RemoteExecutionStats
	if err := json.Unmarshal(env.envelope.Data, &out); err != nil {
		return RemoteExecutionStats{}, fmt.Errorf("xflow: decode execution stats: %w", err)
	}
	return out, nil
}

// GetOverview returns the tenant dashboard payload. The optional window is 24h
// (default) or 7d. The payload is raw because it is a presentation aggregate
// with no SDK consumer beyond decoding it.
func (r *Remote) GetOverview(ctx context.Context, windows ...string) (json.RawMessage, error) {
	path := "/v1/overview"
	if len(windows) > 0 && windows[0] != "" {
		q := url.Values{}
		q.Set("window", windows[0])
		path += "?" + q.Encode()
	}
	env, err := r.send(ctx, remoteRequest{method: http.MethodGet, path: path, retryTransport: true})
	if err != nil {
		return nil, err
	}
	return append(json.RawMessage(nil), env.envelope.Data...), nil
}

// ListNodeTypes returns the node-type form schemas. The optional namespace also
// merges the runner-reported types visible to it.
func (r *Remote) ListNodeTypes(ctx context.Context, namespaces ...string) (json.RawMessage, error) {
	return r.listNodeTypes(ctx, "", namespaces...)
}

// ListNodeTypesJSONSchema is ListNodeTypes with ?format=jsonschema: the clean
// LLM Structured Outputs projection of every node type's parameters.
func (r *Remote) ListNodeTypesJSONSchema(ctx context.Context, namespaces ...string) (json.RawMessage, error) {
	return r.listNodeTypes(ctx, "jsonschema", namespaces...)
}

func (r *Remote) listNodeTypes(ctx context.Context, format string, namespaces ...string) (json.RawMessage, error) {
	q := url.Values{}
	if len(namespaces) > 0 && namespaces[0] != "" {
		q.Set("namespace", namespaces[0])
	}
	if format != "" {
		q.Set("format", format)
	}
	path := "/v1/node-types"
	if len(q) > 0 {
		path += "?" + q.Encode()
	}
	env, err := r.send(ctx, remoteRequest{method: http.MethodGet, path: path, retryTransport: true})
	if err != nil {
		return nil, err
	}
	return append(json.RawMessage(nil), env.envelope.Data...), nil
}

// GetNodeType returns one node type's form schema. version 0 selects the latest.
func (r *Remote) GetNodeType(ctx context.Context, nodeType string, version int) (json.RawMessage, error) {
	return r.getNodeType(ctx, nodeType, version, "")
}

// GetNodeTypeJSONSchema is GetNodeType with ?format=jsonschema.
func (r *Remote) GetNodeTypeJSONSchema(ctx context.Context, nodeType string, version int) (json.RawMessage, error) {
	return r.getNodeType(ctx, nodeType, version, "jsonschema")
}

func (r *Remote) getNodeType(ctx context.Context, nodeType string, version int, format string) (json.RawMessage, error) {
	if nodeType == "" {
		return nil, errors.New("xflow: GetNodeType requires a node type")
	}
	q := url.Values{}
	if version > 0 {
		q.Set("version", strconv.Itoa(version))
	}
	if format != "" {
		q.Set("format", format)
	}
	path := "/v1/node-types/" + url.PathEscape(nodeType)
	if len(q) > 0 {
		path += "?" + q.Encode()
	}
	env, err := r.send(ctx, remoteRequest{method: http.MethodGet, path: path, retryTransport: true})
	if err != nil {
		return nil, err
	}
	return append(json.RawMessage(nil), env.envelope.Data...), nil
}

// GetWorkflowSchema returns the WorkflowDef JSON Schema discovery document.
func (r *Remote) GetWorkflowSchema(ctx context.Context) (json.RawMessage, error) {
	return r.getDiscovery(ctx, "/v1/schemas/workflow.json")
}

// GetExpressionReference returns the expression-language reference.
func (r *Remote) GetExpressionReference(ctx context.Context) (json.RawMessage, error) {
	return r.getDiscovery(ctx, "/v1/expressions/reference")
}

func (r *Remote) getDiscovery(ctx context.Context, path string) (json.RawMessage, error) {
	env, err := r.send(ctx, remoteRequest{method: http.MethodGet, path: path, retryTransport: true})
	if err != nil {
		return nil, err
	}
	return append(json.RawMessage(nil), env.envelope.Data...), nil
}

// ValidateWorkflow runs POST /v1/workflows/validate with strict=true. It
// returns the raw response payload so a caller can read `valid`, the compile
// diagnostics and the ParamSpec findings without this package mirroring the
// server's DTO again.
func (r *Remote) ValidateWorkflow(ctx context.Context, def *types.WorkflowDef) (json.RawMessage, error) {
	return r.ValidateWorkflowStrict(ctx, def, true)
}

// ValidateWorkflowStrict is ValidateWorkflow with an explicit strictness. It
// performs no registry write and creates no execution.
func (r *Remote) ValidateWorkflowStrict(ctx context.Context, def *types.WorkflowDef, strict bool) (json.RawMessage, error) {
	if def == nil {
		return nil, errors.New("xflow: ValidateWorkflow requires a definition")
	}
	env, err := r.send(ctx, remoteRequest{
		method: http.MethodPost,
		path:   "/v1/workflows/validate",
		body: map[string]any{
			"workflow": def,
			"strict":   strict,
		},
	})
	if err != nil {
		return nil, err
	}
	return append(json.RawMessage(nil), env.envelope.Data...), nil
}
