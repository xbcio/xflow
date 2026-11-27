package action

import (
	"fmt"
	"net/http"
	"net/url"

	"github.com/xbcio/xflow/internal/netguard"
	"github.com/xbcio/xflow/types"
)

// SetDialPolicy installs the process-wide dial-time egress policy. A nil value
// disables the explicit guard (AgentSafe, if enabled, still applies).
//
// This is reachable from outside node/ only through node.SetDialPolicy; the
// action package itself is internal.
func SetDialPolicy(p *netguard.DialPolicy) { netguard.SetDialPolicy(p) }

// currentGuard returns the effective policy and whether a guard is active.
func currentGuard() (netguard.DialPolicy, bool) { return netguard.CurrentDialPolicy() }

// checkGuardScheme enforces the scheme allowlist for an active guard. Only
// http/https are ever allowed; plaintext http additionally requires
// AllowRawHTTP.
func checkGuardScheme(policy netguard.DialPolicy, u *url.URL) error {
	if u == nil {
		return types.NewPermanentError("http.invalid_url", "url parameter is not a valid URL")
	}
	switch u.Scheme {
	case "https":
		return nil
	case "http":
		if policy.AllowRawHTTP {
			return nil
		}
		return types.NewPermanentError("http.insecure_scheme",
			"plaintext http:// is not allowed by the active egress policy; use https://")
	default:
		return types.NewPermanentError("http.invalid_scheme",
			fmt.Sprintf("scheme %q is not allowed by the active egress policy; use http or https", u.Scheme))
	}
}

// applyEgressGuard clones client's *http.Transport and installs the netguard
// dialer with Proxy explicitly disabled. A non-*http.Transport is refused
// rather than silently left unguarded: a guard that can be bypassed by
// injecting a custom RoundTripper is not a guard.
func applyEgressGuard(client *http.Client, policy netguard.DialPolicy) error {
	base := client.Transport
	if base == nil {
		base = http.DefaultTransport
	}
	transport, ok := base.(*http.Transport)
	if !ok {
		return types.NewPermanentError("http.guard_transport_unavailable",
			fmt.Sprintf("the active egress policy requires an *http.Transport, got %T", base))
	}
	cloned := transport.Clone()
	cloned.Proxy = nil
	cloned.DialContext = netguard.SafeDialContext(policy)
	client.Transport = cloned
	return nil
}

// guardBlockedMessage was removed: netguard's BlockedAddressError is already
// classified by the dial-time path.
