package agent

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/xbcio/xflow/internal/netguard"
	"github.com/xbcio/xflow/types"
)

// MaxHTTPResponseBytes is the hard ceiling on the response body an agent-native
// node buffers into memory. A provider or MCP server that streams more is
// refused rather than truncated silently, because a partial JSON document is
// not a result.
const MaxHTTPResponseBytes int64 = 1 << 20 // 1 MiB

// DefaultMCPMaxResponseBytes is the default xflow.mcp.tool response cap.
const DefaultMCPMaxResponseBytes int64 = 64 << 10 // 64 KiB

// MaxMCPResponseBytes is the hard ceiling an xflow.mcp.tool caller may request.
const MaxMCPResponseBytes int64 = 1 << 20 // 1 MiB

// baseNode supplies the small amount of builder behaviour every agent-native
// node shares. It is deliberately local to this module: ext/agent must not
// depend on node/internal, and a version-1 node needs nothing else.
type baseNode struct {
	onError types.OnError
}

func (b *baseNode) NodeVersion() int               { return 1 }
func (b *baseNode) OnErrorStrategy() types.OnError { return b.onError }
func (b *baseNode) setOnError(s types.OnError)     { b.onError = s }

// permanent builds a non-retryable classified error.
func permanent(code, message string) *types.ClassifiedError {
	return types.NewPermanentError(code, message)
}

// permanentDetails builds a non-retryable classified error carrying structured
// diagnostic context. Details never carry a credential value.
func permanentDetails(code, message string, details map[string]any) *types.ClassifiedError {
	err := types.NewPermanentError(code, message)
	err.Details = details
	return err
}

// transient builds a retryable classified error.
func transient(code, message string) *types.ClassifiedError {
	return types.NewTransientError(code, message)
}

// resolveEgressPolicy picks the dial policy an agent node uses. A process-wide
// guard (AgentSafe or an explicit node.SetDialPolicy) always wins. Otherwise a
// node-level policy may relax the secure default, and per-execution overrides
// in input.Runtime.Vars may do the same. With no override the zero policy still
// means "private, loopback and link-local addresses are blocked", because the
// netguard dialer is always installed.
func resolveEgressPolicy(input *types.Input, nodePolicy *netguard.DialPolicy) netguard.DialPolicy {
	if processPolicy, active := netguard.CurrentDialPolicy(); active {
		return cloneDialPolicy(processPolicy)
	}
	var policy netguard.DialPolicy
	if nodePolicy != nil {
		policy = cloneDialPolicy(*nodePolicy)
	}
	if runtimePolicy, ok := runtimeEgressPolicy(input); ok {
		policy = mergeDialPolicy(policy, runtimePolicy)
	}
	return policy
}

func cloneDialPolicy(p netguard.DialPolicy) netguard.DialPolicy {
	out := p
	out.AllowHosts = append([]string(nil), p.AllowHosts...)
	out.DenyHosts = append([]string(nil), p.DenyHosts...)
	out.AllowedHosts = append([]string(nil), p.AllowedHosts...)
	out.DeniedHosts = append([]string(nil), p.DeniedHosts...)
	return out
}

func mergeDialPolicy(a, b netguard.DialPolicy) netguard.DialPolicy {
	out := cloneDialPolicy(a)
	out.AllowHosts = append(out.AllowHosts, b.AllowHosts...)
	out.DenyHosts = append(out.DenyHosts, b.DenyHosts...)
	out.AllowedHosts = append(out.AllowedHosts, b.AllowedHosts...)
	out.DeniedHosts = append(out.DeniedHosts, b.DeniedHosts...)
	out.AllowPrivateIPs = out.AllowPrivateIPs || b.AllowPrivateIPs
	out.AllowRawHTTP = out.AllowRawHTTP || b.AllowRawHTTP
	out.AllowInsecureTLS = out.AllowInsecureTLS || b.AllowInsecureTLS
	return out
}

// runtimeEgressPolicy reads an optional per-execution egress override from
// input.Runtime.Vars. The supported shape is either a nested "egress" (or
// "netguard") object or top-level keys:
//
//	allow_private_ips: bool
//	allow_raw_http: bool
//	allow_insecure_tls: bool
//	allowed_hosts / allow_hosts: []string
//	denied_hosts / deny_hosts: []string
//
// It can only relax toward an explicit allowlist; it cannot disable a process
// guard, because resolveEgressPolicy returns the process policy first.
func runtimeEgressPolicy(input *types.Input) (netguard.DialPolicy, bool) {
	if input == nil || input.Runtime == nil || len(input.Runtime.Vars) == 0 {
		return netguard.DialPolicy{}, false
	}
	vars := input.Runtime.Vars
	var out netguard.DialPolicy
	found := false
	for _, key := range []string{"egress", "netguard"} {
		raw, ok := vars[key]
		if !ok {
			continue
		}
		if m, ok := raw.(map[string]any); ok {
			if applyEgressMap(&out, m) {
				found = true
			}
		}
	}
	if applyEgressMap(&out, vars) {
		found = true
	}
	return out, found
}

func applyEgressMap(out *netguard.DialPolicy, m map[string]any) bool {
	changed := false
	for _, key := range []string{"allow_private_ips", "allow_raw_http", "allow_insecure_tls"} {
		raw, ok := m[key]
		if !ok {
			continue
		}
		value, ok := boolValue(raw)
		if !ok {
			continue
		}
		changed = true
		switch key {
		case "allow_private_ips":
			out.AllowPrivateIPs = value
		case "allow_raw_http":
			out.AllowRawHTTP = value
		case "allow_insecure_tls":
			out.AllowInsecureTLS = value
		}
	}
	for _, key := range []string{"allowed_hosts", "allow_hosts"} {
		if raw, ok := m[key]; ok {
			if hosts, ok := stringSliceValue(raw); ok {
				out.AllowHosts = append(out.AllowHosts, hosts...)
				changed = true
			}
		}
	}
	for _, key := range []string{"denied_hosts", "deny_hosts"} {
		if raw, ok := m[key]; ok {
			if hosts, ok := stringSliceValue(raw); ok {
				out.DenyHosts = append(out.DenyHosts, hosts...)
				changed = true
			}
		}
	}
	return changed
}

// prepareURL parses an absolute endpoint URL, rejects embedded userinfo (a
// credential belongs in the credential parameter, never in a URL), and appends
// suffix when the URL does not already end with it.
func prepareURL(raw, suffix, prefix string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return nil, permanent(prefix+"_invalid_url", "URL is not a valid absolute URL")
	}
	if u.User != nil {
		return nil, permanent(prefix+"_invalid_url", "URL must not embed credentials; use the credential parameter")
	}
	if suffix != "" {
		path := strings.TrimSuffix(u.Path, "/")
		if !strings.HasSuffix(path, suffix) {
			u.Path = path + suffix
		}
	}
	return u, nil
}

// checkEgressURL enforces the scheme and host halves of the dial policy before
// any bytes leave the process. The address half is enforced at dial time by
// netguard, which also covers DNS answers and redirects (redirects are refused
// outright by newGuardedClient).
func checkEgressURL(policy netguard.DialPolicy, u *url.URL, prefix string) error {
	if u == nil {
		return permanent(prefix+"_invalid_url", "URL is not valid")
	}
	host := u.Hostname()
	if host == "" {
		return permanent(prefix+"_invalid_url", "URL has no host")
	}
	// Address policy is checked before scheme policy so a blocked literal such
	// as 127.0.0.1 or 169.254.169.254 is reported as an egress refusal, not as
	// a plaintext-scheme problem. Both are refusals; the precise code matters
	// to an operator reading the classified error.
	if err := netguard.CheckHost(policy, host); err != nil {
		return permanent(prefix+"_host_not_allowed", err.Error())
	}
	// A literal address can be refused before dialing, which gives the caller a
	// precise diagnostic instead of a wrapped connection error.
	if addr, err := netguard.ParseAddr(host); err == nil {
		if err := netguard.CheckIP(policy, host, addr); err != nil {
			return permanent(prefix+"_egress_blocked", "destination is blocked by the egress policy")
		}
	}
	switch u.Scheme {
	case "https":
	case "http":
		if !policy.AllowRawHTTP {
			return permanent(prefix+"_insecure_scheme", "plaintext http:// is not allowed by the egress policy; use https://")
		}
	default:
		return permanent(prefix+"_invalid_scheme", fmt.Sprintf("scheme %q is not allowed; use http or https", u.Scheme))
	}
	return nil
}

// newGuardedClient returns an HTTP client whose transport always uses the
// netguard dialer (Proxy nil, every resolved address validated, the validated
// literal dialed) and which refuses every redirect. Refusing redirects is the
// strongest option: even a redirect to an allowlisted host would be a second
// request the caller did not authorize.
func newGuardedClient(policy netguard.DialPolicy, prefix string) *http.Client {
	transport := netguard.NewSafeTransport(policy)
	transport.MaxIdleConns = 20
	transport.MaxIdleConnsPerHost = 10
	transport.IdleConnTimeout = 90 * time.Second
	return &http.Client{
		Transport: transport,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return permanent(prefix+"_redirect_not_allowed", "redirects are not allowed for this node")
		},
	}
}

// classifyTransportError maps a client.Do failure to a stable classified error
// without exposing the Authorization header or query values.
func classifyTransportError(err error, u *url.URL, secret, prefix string) error {
	var classified *types.ClassifiedError
	if errors.As(err, &classified) {
		return classified
	}
	if errors.Is(err, netguard.ErrBlockedAddress) {
		return permanent(prefix+"_egress_blocked", "destination is blocked by the egress policy")
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return transient(prefix+"_timeout", "request did not complete before the deadline")
	}

	cause := err
	var ue *url.Error
	if errors.As(err, &ue) {
		cause = ue.Err
	}
	op := "request"
	if ue != nil && ue.Op != "" {
		op = ue.Op
	}
	message := fmt.Sprintf("%s %s: %v", op, safeURLString(u), cause)
	return transient(prefix+"_connection", redactSecret(message, secret))
}

// safeURLString renders a URL with userinfo and query values removed. Query
// key names are kept because they are the diagnostic value; values are not.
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

// readCappedBody reads at most cap+1 bytes so an overflow is observable. It
// returns truncated=true when the body exceeded cap; the returned bytes are
// then the first cap bytes.
func readCappedBody(r io.Reader, cap int64) (body []byte, truncated bool, err error) {
	if cap < 0 {
		cap = 0
	}
	body, err = io.ReadAll(io.LimitReader(r, cap+1))
	if err != nil {
		return nil, false, err
	}
	if int64(len(body)) > cap {
		return body[:cap], true, nil
	}
	return body, false, nil
}

// credentialToken resolves a credential name through input's namespace-scoped
// resolver and extracts a bearer-style token. A missing credential is a
// permanent configuration error. Values are never included in an error.
func credentialToken(input *types.Input, name, prefix string) (string, error) {
	if name == "" {
		return "", nil
	}
	if strings.Contains(name, "$") || strings.Contains(name, "{{") || strings.ContainsAny(name, " \t\r\n") {
		return "", permanent(prefix+"_credential_invalid",
			"credential must be a credential name, not an expression or an inline secret")
	}
	var cred map[string]any
	if input != nil {
		cred = input.Credential(name)
	}
	if cred == nil {
		return "", permanent(prefix+"_credential_missing", "credential is not configured")
	}
	for _, key := range []string{
		"api_key", "apikey", "token", "access_token", "bearer_token", "value", "secret", "raw",
	} {
		if raw, ok := cred[key]; ok {
			if value := scalarString(raw); value != "" {
				return trimBearer(value), nil
			}
		}
	}
	if raw, ok := cred["authorization"]; ok {
		if value := trimBearer(scalarString(raw)); value != "" {
			return value, nil
		}
	}
	if len(cred) == 1 {
		for _, raw := range cred {
			if value := trimBearer(scalarString(raw)); value != "" {
				return value, nil
			}
		}
	}
	return "", permanent(prefix+"_credential_invalid",
		"credential does not contain an api_key or token")
}

func trimBearer(value string) string {
	value = strings.TrimSpace(value)
	if len(value) >= 7 && strings.EqualFold(value[:7], "Bearer ") {
		return strings.TrimSpace(value[7:])
	}
	return value
}

// redactSecret replaces a credential value anywhere it would otherwise reach an
// error message or node output.
func redactSecret(text, secret string) string {
	if secret == "" {
		return text
	}
	return strings.ReplaceAll(text, secret, "[REDACTED]")
}

// redactValue deep-copies a JSON-shaped value while replacing the credential
// value in every string. It is used on provider output so an echoed API key
// cannot reach a committed node output.
func redactValue(value any, secret string) any {
	if secret == "" {
		return value
	}
	switch v := value.(type) {
	case string:
		return redactSecret(v, secret)
	case map[string]any:
		out := make(map[string]any, len(v))
		for k, item := range v {
			out[k] = redactValue(item, secret)
		}
		return out
	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = redactValue(item, secret)
		}
		return out
	default:
		return value
	}
}

// truncateForMessage returns at most max bytes of text for a diagnostic.
func truncateForMessage(text string, max int) string {
	if max <= 0 || len(text) <= max {
		return text
	}
	return text[:max] + "..."
}

func scalarString(value any) string {
	switch v := value.(type) {
	case string:
		return v
	case []byte:
		return string(v)
	default:
		return ""
	}
}

func boolValue(value any) (bool, bool) {
	switch v := value.(type) {
	case bool:
		return v, true
	case string:
		switch strings.ToLower(strings.TrimSpace(v)) {
		case "true", "1", "yes":
			return true, true
		case "false", "0", "no":
			return false, true
		}
	}
	return false, false
}

func stringSliceValue(value any) ([]string, bool) {
	switch v := value.(type) {
	case []string:
		return append([]string(nil), v...), true
	case []any:
		out := make([]string, 0, len(v))
		for _, item := range v {
			s := scalarString(item)
			if s == "" {
				continue
			}
			out = append(out, s)
		}
		return out, true
	case string:
		if v == "" {
			return nil, false
		}
		parts := strings.Split(v, ",")
		out := make([]string, 0, len(parts))
		for _, part := range parts {
			part = strings.TrimSpace(part)
			if part != "" {
				out = append(out, part)
			}
		}
		return out, true
	default:
		return nil, false
	}
}

func numberValue(value any) (float64, bool) {
	switch v := value.(type) {
	case float64:
		return v, true
	case float32:
		return float64(v), true
	case int:
		return float64(v), true
	case int8:
		return float64(v), true
	case int16:
		return float64(v), true
	case int32:
		return float64(v), true
	case int64:
		return float64(v), true
	case uint:
		return float64(v), true
	case uint8:
		return float64(v), true
	case uint16:
		return float64(v), true
	case uint32:
		return float64(v), true
	case uint64:
		return float64(v), true
	case jsonNumber:
		f, err := v.Float64()
		return f, err == nil
	default:
		return 0, false
	}
}

func intValue(value any) (int, bool) {
	f, ok := numberValue(value)
	if !ok || f != float64(int64(f)) {
		return 0, false
	}
	return int(f), true
}

// jsonNumber is a local alias so common.go does not grow an encoding/json
// import solely for one type switch arm. The decoder below uses the standard
// package; a caller holding json.Number still matches this interface.
type jsonNumber interface {
	Float64() (float64, error)
	String() string
}

func inputParams(input *types.Input) map[string]any {
	if input == nil || input.Params == nil {
		return map[string]any{}
	}
	return input.Params
}

// applyInputTimeout bounds ctx by input.Timeout when the engine did not already
// do so. The returned cancel function is always safe to defer.
func applyInputTimeout(ctx context.Context, input *types.Input) (context.Context, context.CancelFunc) {
	if input != nil && input.Timeout > 0 {
		return context.WithTimeout(ctx, input.Timeout)
	}
	return ctx, func() {}
}
