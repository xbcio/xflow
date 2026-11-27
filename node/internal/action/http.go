package action

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/xbcio/xflow/types"

	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/spf13/cast"
	"github.com/xbcio/xflow/internal/netguard"
	nodeinternal "github.com/xbcio/xflow/node/internal"
	"github.com/xbcio/xflow/node/registry"
)

// HTTPNode implements xflow.http — executes an HTTP request.
type HTTPNode struct {
	nodeinternal.BaseNode
	Method         string
	URL            string
	Headers        map[string]any
	Body           any
	BodyB64        string
	Mode           string
	Query          map[string]any
	Authentication string
	Options        map[string]any
}

// DefaultHTTPClient is used by HTTPNode.Execute. Tests and embedded runtimes
// may replace it to inject custom transports. It ships with a transport that
// caps per-host and idle connections so a misbehaving endpoint cannot exhaust
// the process's file descriptors under the default client.
var defaultHTTPTransport = &http.Transport{
	MaxConnsPerHost:     100,
	MaxIdleConnsPerHost: 10,
	MaxIdleConns:        100,
	IdleConnTimeout:     90 * time.Second,
}

var DefaultHTTPClient = &http.Client{Transport: defaultHTTPTransport}

// defaultMaxResponseBytes caps how much of a response body HTTPNode.Execute
// will buffer into memory. Without a cap a malicious or misbehaving endpoint
// could stream an unbounded body and exhaust the process's memory. It can be
// overridden per node via options["max_response_bytes"].
const defaultMaxResponseBytes int64 = 10 << 20 // 10 MiB

// HostPolicy decides whether a request may be dispatched to a given host. A nil
// return permits the request; a non-nil error aborts it before any bytes are
// sent. The supplied host is the URL hostname with any port stripped.
type HostPolicy func(host string) error

// HTTPHostPolicy, when non-nil, is consulted with the destination host before
// the initial request is dispatched and again for every redirect hop, so a
// redirect cannot smuggle a request to a host the policy would reject. It is
// nil by default: with no policy configured the node performs no host filtering
// and behavior is fully backward compatible.
//
// Set it through node.SetHTTPHostPolicy, not here. This package is internal to
// node/, so assigning this variable is a compile error for sdk/xflow and for
// every embedder; the forwarder in node/node.go is the only reachable way in.
var HTTPHostPolicy HostPolicy

// NewHostPolicy builds a HostPolicy from optional allow and deny lists. When
// allow is non-empty, only hosts present in it are permitted; deny always
// rejects matching hosts and takes precedence over allow. Host matching is
// case-insensitive and compares hostnames only (ports are ignored). It returns
// nil when both lists are empty, preserving the no-filtering default. Entries
// may be exact hosts, suffixes prefixed by '.', or wildcards prefixed by '*.';
// malformed entries make the returned policy deny every host.
func NewHostPolicy(allow, deny []string) HostPolicy {
	allowPatterns, allowErr := compileHostPatterns(allow)
	denyPatterns, denyErr := compileHostPatterns(deny)
	if allowErr != nil || denyErr != nil {
		return func(string) error {
			return errors.New("host policy is invalid")
		}
	}
	if len(allowPatterns) == 0 && len(denyPatterns) == 0 {
		return nil
	}
	return func(host string) error {
		normalizedHost, err := normalizeHostOnly(host)
		if err != nil {
			return errors.New("host is invalid")
		}
		if hostPatternsMatch(denyPatterns, normalizedHost) {
			return fmt.Errorf("host %q is denied", host)
		}
		if len(allowPatterns) > 0 && !hostPatternsMatch(allowPatterns, normalizedHost) {
			return fmt.Errorf("host %q is not in the allowlist", host)
		}
		return nil
	}
}

// HTTP creates an HTTP request node.
//
//	node.HTTP("POST", "https://api.example.com/users").Body(data).Auth("cred")
func HTTP(method, rawURL string) *HTTPNode {
	return &HTTPNode{Method: method, URL: rawURL}
}

func (n *HTTPNode) SetHeaders(h map[string]any) *HTTPNode { n.Headers = h; return n }
func (n *HTTPNode) SetBody(body any) *HTTPNode            { n.Body = body; return n }
func (n *HTTPNode) SetQuery(q map[string]any) *HTTPNode   { n.Query = q; return n }
func (n *HTTPNode) Auth(credential string) *HTTPNode      { n.Authentication = credential; return n }
func (n *HTTPNode) Timeout(d string) *HTTPNode {
	if n.Options == nil {
		n.Options = map[string]any{}
	}
	n.Options["timeout"] = d
	return n
}

// SetMode selects the request/response encoding: "json" (the default) or
// "raw". See httpMode for what the two do differently.
//
//	node.HTTP("POST", url).SetMode("raw").SetBodyB64(encoded)
func (n *HTTPNode) SetMode(mode string) *HTTPNode { n.Mode = mode; return n }

// SetBodyB64 sets the request body as pre-encoded bytes, base64. It is only
// read when Mode is "raw"; SetBody is only read otherwise.
//
//	node.HTTP("POST", url).SetMode("raw").SetBodyB64(base64.StdEncoding.EncodeToString(b))
func (n *HTTPNode) SetBodyB64(bodyB64 string) *HTTPNode { n.BodyB64 = bodyB64; return n }

// DisableRedirect makes the node return the first 3xx response instead of
// following it, so the caller can observe the status and the Location header.
//
//	node.HTTP("GET", url).DisableRedirect()
func (n *HTTPNode) DisableRedirect() *HTTPNode { return n.setOption("disable_redirect", true) }

// InsecureSkipVerify disables TLS certificate verification for this request.
// Opt-in and per-request only: see relaxedTLSRoundTripper for why it exists and
// why a credential-bearing request must never set it.
func (n *HTTPNode) InsecureSkipVerify() *HTTPNode { return n.setOption("insecure_skip_verify", true) }

func (n *HTTPNode) setOption(key string, value any) *HTTPNode {
	if n.Options == nil {
		n.Options = map[string]any{}
	}
	n.Options[key] = value
	return n
}

func (n *HTTPNode) Descriptor() types.Descriptor {
	return types.Descriptor{
		Type:        "xflow.http",
		DisplayName: "HTTP Request",
		Description: "发起 HTTP 请求，支持 JSON 或原始报文、认证、查询参数与重试。",
		Category:    "action",
		Examples: []types.DescriptorExample{{
			Name: "基础调用",
			Params: map[string]any{
				"method": "POST",
				"url":    "https://api.example.com/orders",
				"body":   map[string]any{"order_id": "A-1"},
			},
		}},
		CardSummary: []string{"method+url", "authentication"},
		Credentials: []string{"http_auth"},
		Params: []types.ParamSpec{
			// Not Required: Execute falls back to GET, and the SDK writes the
			// Default when the param is absent.
			{Name: "method", DisplayName: "Method", Type: types.ParamString, Required: false, Default: "GET", Description: "HTTP method: GET/POST/PUT/DELETE/PATCH",
				Group: "request",
				Enum:  nodeinternal.Options(string(nodeinternal.HTTPGet), string(nodeinternal.HTTPPost), string(nodeinternal.HTTPPut), string(nodeinternal.HTTPDelete), string(nodeinternal.HTTPPatch))},
			{Name: "url", DisplayName: "URL", Type: types.ParamString, Required: true, Description: "Target URL",
				Group: "request", Constraints: nodeinternal.Format(nodeinternal.FormatURL)},
			{Name: "authentication", DisplayName: "Authentication", Type: types.ParamString, Required: false, Description: "Credential reference name",
				Group: "request", Widget: nodeinternal.WidgetCredentialSelect},
			// parseHTTPMode treats an unset mode as json, hence the nil.
			// ParamAny because the body is encoded from whatever JSON value the
			// author supplies: an object, an array or even a primitive.
			{Name: "body", DisplayName: "Body", Type: types.ParamAny, Required: false, Description: "Request body, marshalled to JSON. Ignored when mode=raw",
				Group: "request", VisibleWhen: nodeinternal.CondIn(httpModeParam, string(modeJSON), nil)},
			{Name: "headers", DisplayName: "Headers", Type: types.ParamObject, Required: false, Description: "Request headers",
				Group: "headers", Widget: nodeinternal.WidgetKeyValue},
			{Name: "query", DisplayName: "Query Params", Type: types.ParamObject, Required: false, Description: "URL query parameters",
				Group: "headers", Widget: nodeinternal.WidgetKeyValue},
			{Name: "mode", DisplayName: "Encoding Mode", Type: types.ParamString, Required: false, Description: "Payload encoding: \"json\" (default, body is marshalled and the response parsed) or \"raw\" (body in/out as opaque base64 bytes, every status is a result)",
				Group: "advanced",
				Enum: []types.EnumOption{
					{Value: string(modeJSON), DisplayName: "JSON", Description: "Body marshalled to JSON; response parsed; 4xx is a node error"},
					{Value: string(modeRaw), DisplayName: "Raw", Description: "Body in and out as base64 bytes; every status is a result"},
				}},
			{Name: "body_b64", DisplayName: "Raw Body (base64)", Type: types.ParamString, Required: false, Description: "Request body as base64-encoded bytes, sent verbatim with no Content-Type added. Only read when mode=raw",
				Group: "advanced", Widget: nodeinternal.WidgetBase64, VisibleWhen: nodeinternal.CondEq(httpModeParam, string(modeRaw))},
			{Name: "options", DisplayName: "Options", Type: types.ParamObject, Required: false, Description: "Additional options (timeout, max_response_bytes, disable_redirect, insecure_skip_verify)",
				Group: "advanced", Fields: []types.ParamSpec{
					{Name: "timeout", DisplayName: "Timeout", Type: types.ParamString, Description: "Per-request timeout as a Go duration string", Widget: nodeinternal.WidgetDuration},
					{Name: "max_response_bytes", DisplayName: "Max Response Bytes", Type: types.ParamNumber, Description: "Cap on the buffered response body, in bytes"},
					{Name: "disable_redirect", DisplayName: "Disable Redirect", Type: types.ParamBool, Description: "Return the first 3xx response instead of following it"},
					{Name: "insecure_skip_verify", DisplayName: "Insecure Skip Verify", Type: types.ParamBool, Description: "Disable TLS certificate verification (never with authentication or under AgentSafe)"},
				}},
		},
		Groups: []types.GroupSpec{
			{Key: "request", DisplayName: "Request"},
			{Key: "headers", DisplayName: "Headers & Query", Collapsed: true},
			{Key: "advanced", DisplayName: "Advanced", Collapsed: true},
		},
		Inputs:  []types.PortSpec{{Name: "main", DisplayName: "Main"}},
		Outputs: []types.PortSpec{{Name: "main", DisplayName: "Main"}, {Name: "error", DisplayName: "Error"}},
		Docs: "Performs an HTTP request and returns the response on `main`: " +
			"`status` (integer), `status_text` (string), `headers` (object), and `body` " +
			"(parsed JSON when the response is JSON, otherwise a string). With `mode: raw` " +
			"the body is opaque bytes: `body_b64`, `body_truncated`, `started_at`, " +
			"`finished_at`, `duration_ms`, and `error` (a transport failure with `status` 0). " +
			"In JSON mode a 4xx response is a node error carrying the same keys as details.",
		OutputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"status":         map[string]any{"type": "integer", "description": "HTTP status code; 0 in raw mode when no response arrived."},
				"status_text":    map[string]any{"type": "string"},
				"headers":        map[string]any{"type": "object", "additionalProperties": true},
				"body":           map[string]any{"description": "Parsed JSON body, or the body as a string when it is not JSON (JSON mode)."},
				"body_b64":       map[string]any{"type": "string", "description": "Base64 response body (raw mode)."},
				"body_truncated": map[string]any{"type": "boolean", "description": "Raw mode: the body exceeded max_response_bytes."},
				"started_at":     map[string]any{"type": "integer", "description": "Raw mode: Unix milliseconds."},
				"finished_at":    map[string]any{"type": "integer", "description": "Raw mode: Unix milliseconds."},
				"duration_ms":    map[string]any{"type": "integer"},
				"error":          map[string]any{"type": "string", "description": "Raw mode transport failure message."},
			},
		},
	}
}

func (n *HTTPNode) NodeType() string { return "xflow.http" }
func (n *HTTPNode) OnError(s types.OnError) types.Builder {
	n.SetOnError(s)
	return n
}

func (n *HTTPNode) RawParams() any {
	params := map[string]any{"method": n.Method, "url": n.URL}
	if n.Mode != "" {
		params[httpModeParam] = n.Mode
	}
	if n.Headers != nil {
		params["headers"] = n.Headers
	}
	if n.Body != nil {
		params["body"] = n.Body
	}
	if n.BodyB64 != "" {
		params[httpRawBodyParam] = n.BodyB64
	}
	if n.Query != nil {
		params["query"] = n.Query
	}
	if n.Authentication != "" {
		params["authentication"] = n.Authentication
	}
	if n.Options != nil {
		params["options"] = n.Options
	}
	return params
}

// safeURLString renders a URL for an error message with the two places a
// credential hides removed: userinfo and query values.
//
// The transport errors from client.Do are *url.Error, whose Error() is
// fmt.Sprintf("%s %q: %s", Op, URL, Err) — the whole URL, query string
// included. That string becomes ClassifiedError.Message, which is what
// Error() renders, which is what engine.ApplyOnError copies verbatim into the
// committed error text and, for a durable execution, into
// xflow_executions.error. A workflow that passes an API key as a query
// parameter (or takes one from an upstream node's output) therefore persists
// that key on every connection failure.
//
// Query KEYS are kept. Which parameters were sent is most of the diagnostic
// value, and a key name is not a secret; the value is. Path and host are kept
// whole — a request you cannot identify is not worth logging.
func safeURLString(u *url.URL) string {
	if u == nil {
		return ""
	}
	c := *u
	c.User = nil
	if q := c.Query(); len(q) > 0 {
		redacted := make(url.Values, len(q))
		for k := range q {
			redacted[k] = []string{"REDACTED"}
		}
		c.RawQuery = redacted.Encode()
	}
	return c.String()
}

// transportErrorMessage builds the message for a failed client.Do without
// letting the URL through unredacted. It takes the *url.Error's wrapped cause
// (the DNS/dial/TLS error, which carries the host but never the query) and
// pairs it with a redacted URL.
func transportErrorMessage(u *url.URL, err error) string {
	cause := err
	var ue *url.Error
	if errors.As(err, &ue) {
		cause = ue.Err
	}
	return fmt.Sprintf("%s %s: %v", safeMethodOp(ue), safeURLString(u), cause)
}

func safeMethodOp(ue *url.Error) string {
	if ue == nil || ue.Op == "" {
		return "request"
	}
	return ue.Op
}

func (n *HTTPNode) Execute(ctx context.Context, input *types.Input) (*types.Output, error) {
	mode, err := parseHTTPMode(input.Params)
	if err != nil {
		return nil, err
	}

	method := cast.ToString(input.Params["method"])
	if method == "" {
		method = "GET"
	}
	method = strings.ToUpper(method)

	rawURL := cast.ToString(input.Params["url"])
	if rawURL == "" {
		return nil, types.NewPermanentError("http.url_required", "url parameter is required")
	}

	parsedURL, err := url.Parse(rawURL)
	if err != nil {
		// url.Parse fails with a *url.Error whose Error() quotes the whole input
		// string. Nothing can be redacted out of a URL that would not parse, so
		// report only the wrapped reason and leave the caller to look at their
		// own parameter. Same disclosure path as http.connection below.
		reason := err
		var ue *url.Error
		if errors.As(err, &ue) {
			reason = ue.Err
		}
		return nil, types.NewPermanentError("http.invalid_url",
			fmt.Sprintf("url parameter is not a valid URL: %v", reason))
	}

	if query, ok := input.Params["query"].(map[string]any); ok {
		q := parsedURL.Query()
		for k, v := range query {
			q.Set(k, cast.ToString(v))
		}
		parsedURL.RawQuery = q.Encode()
	}

	opts := parseHTTPOptions(input)

	// The two modes differ in exactly two places: how the body is produced, and
	// how the response is interpreted. Everything between them is shared, so a
	// transport-level fix (host policy, timeout, redirect handling) cannot land
	// in one mode and be missed in the other.
	var bodyReader io.Reader
	contentType := ""
	if mode == modeRaw {
		bodyBytes, err := rawRequestBody(input.Params)
		if err != nil {
			return nil, err
		}
		if bodyBytes != nil {
			bodyReader = bytes.NewReader(bodyBytes)
		}
	} else if body := input.Params["body"]; body != nil {
		bodyBytes, err := json.Marshal(body)
		if err != nil {
			return nil, types.NewPermanentError("http.marshal_body", err.Error())
		}
		bodyReader = bytes.NewReader(bodyBytes)
		contentType = "application/json"
	}

	req, err := http.NewRequestWithContext(ctx, method, parsedURL.String(), bodyReader)
	if err != nil {
		return nil, types.NewPermanentError("http.create_request", err.Error())
	}

	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}

	if headers, ok := input.Params["headers"].(map[string]any); ok {
		for k, v := range headers {
			req.Header.Set(k, cast.ToString(v))
		}
	}

	var authHeaders []string
	var credentialPolicy *types.CredentialPolicy
	authName := cast.ToString(input.Params["authentication"])
	if authName != "" {
		credentialPolicy = input.CredentialPolicy(authName)
		if credentialPolicy != nil && !credentialPolicy.AllowsNodeType(n.NodeType()) {
			return nil, types.NewPermanentError("http.credential_not_allowed",
				fmt.Sprintf("credential policy does not allow node type %q", n.NodeType()))
		}
		if credentialPolicy != nil {
			if err := credentialPolicy.CheckURL(parsedURL); err != nil {
				return nil, types.NewPermanentError("http.credential_host_not_allowed", err.Error())
			}
		}
		cred := input.Credential(authName)
		authHeaders = applyHTTPAuth(req, cred)
	}

	// An active egress guard forces Proxy nil and the validated dialer, and
	// permits only http/https. The guard is opt-in (explicit DialPolicy) or
	// enabled by AgentSafe, so default behavior is unchanged.
	guardPolicy, guardActive := currentGuard()
	agentSafe := netguard.AgentSafeEnabled()
	if guardActive {
		if err := checkGuardScheme(guardPolicy, parsedURL); err != nil {
			return nil, err
		}
		if err := netguard.CheckHost(guardPolicy, parsedURL.Hostname()); err != nil {
			return nil, types.NewPermanentError("http.host_not_allowed", err.Error())
		}
	}

	// Credentials must never be replayed to a destination reached with
	// certificate verification disabled: an on-path attacker could then read
	// the credential. This is unconditional (not only under AgentSafe).
	if authName != "" && opts.insecureSkipVerify {
		return nil, types.NewPermanentError("http.invalid_config",
			"authentication cannot be combined with options.insecure_skip_verify: a credential must never be sent to an unverified peer")
	}
	if guardActive && opts.insecureSkipVerify && !guardPolicy.AllowInsecureTLS {
		return nil, types.NewPermanentError("http.invalid_config",
			"options.insecure_skip_verify is disabled by the active egress policy")
	}
	// AgentSafe removes both escape hatches unconditionally, independent of
	// any per-request option.
	if agentSafe {
		if opts.insecureSkipVerify {
			return nil, types.NewPermanentError("http.invalid_config",
				"options.insecure_skip_verify is disabled by the AgentSafe policy")
		}
		if mode == modeRaw {
			return nil, types.NewPermanentError("http.invalid_config",
				"mode \"raw\" is disabled by the AgentSafe policy")
		}
	}
	authHeaderNames := authHeaders
	if authName != "" {
		authHeaderNames = append(authHeaderNames, defaultAuthHeaderNames...)
	}

	client := *DefaultHTTPClient
	client.Timeout = opts.timeout
	if guardActive {
		if err := applyEgressGuard(&client, guardPolicy); err != nil {
			return nil, err
		}
	}
	if opts.insecureSkipVerify {
		transport, err := relaxedTLSRoundTripper(client.Transport)
		if err != nil {
			return nil, err
		}
		if guardActive {
			// relaxedTLSRoundTripper clones the transport, so re-assert the
			// two guard invariants on the clone as well.
			transport.Proxy = nil
			transport.DialContext = netguard.SafeDialContext(guardPolicy)
		}
		client.Transport = transport
	}

	// Enforce the host policy (SSRF allow/deny) after the final URL is resolved
	// but before any request is dispatched. When no policy is configured the
	// node performs no filtering, preserving backward compatibility.
	if policy := HTTPHostPolicy; policy != nil {
		if err := policy(parsedURL.Hostname()); err != nil {
			return nil, types.NewPermanentError("http.host_not_allowed", err.Error())
		}
	}
	configureRedirects(&client, opts, HTTPHostPolicy, guardPolicy, guardActive, authHeaderNames, credentialPolicy)

	startedAt := time.Now()
	resp, err := client.Do(req)
	finishedAt := time.Now()
	if err != nil {
		// A redirect rejected by the host policy surfaces here wrapped in a
		// *url.Error; preserve its permanent classification instead of masking
		// it as a transient connection failure.
		var ce *types.ClassifiedError
		if errors.As(err, &ce) && ce.Permanent {
			return nil, ce
		}
		message := transportErrorMessage(parsedURL, err)
		if mode == modeRaw {
			// A refused connection, a DNS failure and a TLS handshake failure are
			// results a scanner reports on, not node failures. Returning them here
			// keeps one request's transport outcome from replacing the output of
			// the batch it belongs to.
			return &types.Output{Data: rawFailureData(message, startedAt, finishedAt), Port: "main"}, nil
		}
		return nil, types.NewTransientError("http.connection", message)
	}
	defer func() { _ = resp.Body.Close() }()

	// Cap the buffered response body so an oversized response cannot exhaust
	// memory. Read one extra byte to detect an overflow past the limit.
	limited := io.LimitReader(resp.Body, opts.maxResponseBytes+1)
	respBody, err := io.ReadAll(limited)
	if err != nil {
		return nil, types.NewTransientError("http.read_response", fmt.Sprintf("read response: %v", err))
	}
	truncated := int64(len(respBody)) > opts.maxResponseBytes
	if truncated {
		// raw mode reports the overflow on main with a truncated body rather than
		// failing the node: a scanner needs "the response was larger than the cap"
		// as an observation, and discarding the request's whole result over it
		// would lose the status and headers that came back. json mode keeps the
		// hard error it has always had -- its contract is a fully parsed body.
		if mode != modeRaw {
			return nil, types.NewPermanentError("http.response_too_large", fmt.Sprintf("response body exceeds %d bytes", opts.maxResponseBytes))
		}
		respBody = respBody[:opts.maxResponseBytes]
	}

	if mode == modeRaw {
		return &types.Output{Data: rawResponseData(resp, respBody, truncated, startedAt, finishedAt), Port: "main"}, nil
	}

	data := map[string]any{
		"status":      resp.StatusCode,
		"status_text": resp.Status,
		"headers":     flattenHeaders(resp.Header),
	}
	var jsonBody any
	if err := json.Unmarshal(respBody, &jsonBody); err == nil {
		data["body"] = jsonBody
	} else {
		data["body"] = string(respBody)
	}

	switch {
	case resp.StatusCode == http.StatusRequestTimeout, resp.StatusCode == http.StatusTooManyRequests:
		// 408 and 429 have explicit retry semantics per RFC; they are NOT
		// permanent 4xx config errors. Classify by a stable table, not by the
		// leading digit, so a backoff can succeed.
		return nil, &types.ClassifiedError{
			Kind:      types.ErrorKindTransient,
			Code:      fmt.Sprintf("http.%d", resp.StatusCode),
			Message:   fmt.Sprintf("HTTP %d: %s", resp.StatusCode, resp.Status),
			Retryable: true,
			Details:   data,
		}
	case resp.StatusCode >= 500:
		return nil, &types.ClassifiedError{
			Kind:      types.ErrorKindTransient,
			Code:      "http.5xx",
			Message:   fmt.Sprintf("HTTP %d: %s", resp.StatusCode, resp.Status),
			Retryable: true,
			Details:   data,
		}
	case resp.StatusCode >= 400:
		return nil, &types.ClassifiedError{
			Kind:      types.ErrorKindPermanent,
			Code:      "http.4xx",
			Message:   fmt.Sprintf("HTTP %d: %s", resp.StatusCode, resp.Status),
			Permanent: true,
			Details:   data,
		}
	}
	return &types.Output{Data: data, Port: "main"}, nil
}

// defaultAuthHeaderNames are stripped on a cross-origin redirect even when the
// credential shape did not name a header (for example a missing credential
// resolves to no header at all). They cover the standard credential carriers
// as well as the API-key default.
var defaultAuthHeaderNames = []string{"Authorization", "Proxy-Authorization", "Cookie"}

// applyHTTPAuth sets the request's credential header and returns the header
// names it touched. The caller strips exactly those names (plus the standard
// carriers) on a cross-origin redirect, so a custom X-API-Key cannot leak to a
// host the credential was never issued for.
func applyHTTPAuth(req *http.Request, cred map[string]any) []string {
	if cred == nil {
		return nil
	}
	switch cred["type"] {
	case "bearer":
		if token := cast.ToString(cred["token"]); token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
			return []string{"Authorization"}
		}
	case "basic":
		user := cast.ToString(cred["username"])
		pass := cast.ToString(cred["password"])
		req.SetBasicAuth(user, pass)
		return []string{"Authorization"}
	case "api_key":
		header := cast.ToString(cred["header"])
		value := cast.ToString(cred["value"])
		if header == "" {
			header = "X-API-Key"
		}
		req.Header.Set(header, value)
		return []string{header}
	}
	return nil
}

func flattenHeaders(h http.Header) map[string]any {
	result := make(map[string]any, len(h))
	for k, v := range h {
		if len(v) == 1 {
			result[k] = v[0]
		} else {
			result[k] = v
		}
	}
	return result
}

func init() { registry.Register(&HTTPNode{}) }
