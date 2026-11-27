package netguard

import (
	"net/http"
	"strings"
	"sync/atomic"
)

func newSafeTransport(policy DialPolicy) *http.Transport {
	base, ok := http.DefaultTransport.(*http.Transport)
	var transport *http.Transport
	if ok {
		transport = base.Clone()
	} else {
		transport = &http.Transport{}
	}
	// Proxy must be nil, not just disabled: with a proxy the dialer sees the
	// proxy's address, so the destination guard would validate the wrong hop.
	transport.Proxy = nil
	transport.DialContext = SafeDialContext(policy)
	return transport
}

// AgentSafeConfig is the process-wide AgentSafe security preset. It is the
// single source of truth for the preset's network and node-type policy; node/
// re-exports it and engine/graph reads it so a definition compiled through any
// path (SDK, API server, embedded runner) is gated consistently.
//
// The zero value is the disabled preset. Enabling it changes behavior
// deliberately: private/special addresses are blocked, plaintext HTTP and gRPC
// are refused unless explicitly allowed, insecure TLS is refused, and
// high-risk network egress node types are rejected at compile time.
type AgentSafeConfig struct {
	Enabled bool

	// AllowedNodeTypes is the operator's explicit allowlist for the high-risk
	// node types AgentSafe rejects by default (xflow.trigger.redis,
	// xflow.trigger.kafka, xflow.browser.cdp, xflow.supply.http). Entries are
	// exact node type names; a trailing "*" is a prefix wildcard.
	AllowedNodeTypes []string

	// AllowedHosts/DeniedHosts are the destination hostname policy applied by
	// every guarded egress path.
	AllowedHosts []string
	DeniedHosts  []string

	// AllowPrivateIPs / AllowRawHTTP / AllowInsecureTLS relax the secure
	// defaults. They are independent: naming a host in AllowedHosts never
	// permits a private address by itself.
	AllowPrivateIPs  bool
	AllowRawHTTP     bool
	AllowInsecureTLS bool

	// AllowPlaintextGRPC permits insecure.NewCredentials() gRPC dials. When
	// false, only AllowedPlaintextGRPCHosts may be dialed in plaintext.
	AllowPlaintextGRPC        bool
	AllowedPlaintextGRPCHosts []string
}

// DialPolicy converts the preset to the dial-time policy.
func (c AgentSafeConfig) DialPolicy() DialPolicy {
	return DialPolicy{
		AllowHosts:       append([]string(nil), c.AllowedHosts...),
		DenyHosts:        append([]string(nil), c.DeniedHosts...),
		AllowPrivateIPs:  c.AllowPrivateIPs,
		AllowRawHTTP:     c.AllowRawHTTP,
		AllowInsecureTLS: c.AllowInsecureTLS,
	}
}

var (
	agentSafeConfig atomic.Pointer[AgentSafeConfig]
	explicitPolicy  atomic.Pointer[DialPolicy]
	policyEpoch     atomic.Uint64
)

// DefaultAgentSafeDeniedNodeTypes are the high-risk egress node types AgentSafe
// rejects unless the operator allowlists them explicitly.
var DefaultAgentSafeDeniedNodeTypes = []string{
	"xflow.trigger.redis",
	"xflow.trigger.kafka",
	"xflow.browser.cdp",
	"xflow.supply.http",
}

// SetAgentSafeConfig installs (or disables) the process-wide preset. It bumps
// the policy epoch so pooled connections keyed by the old policy are not
// reused.
func SetAgentSafeConfig(cfg AgentSafeConfig) {
	if !cfg.Enabled {
		agentSafeConfig.Store(nil)
		policyEpoch.Add(1)
		return
	}
	copyCfg := cfg
	copyCfg.AllowedNodeTypes = append([]string(nil), cfg.AllowedNodeTypes...)
	copyCfg.AllowedHosts = append([]string(nil), cfg.AllowedHosts...)
	copyCfg.DeniedHosts = append([]string(nil), cfg.DeniedHosts...)
	copyCfg.AllowedPlaintextGRPCHosts = append([]string(nil), cfg.AllowedPlaintextGRPCHosts...)
	agentSafeConfig.Store(&copyCfg)
	policyEpoch.Add(1)
}

// CurrentAgentSafeConfig returns the active preset. The boolean is false when
// the preset is disabled.
func CurrentAgentSafeConfig() (AgentSafeConfig, bool) {
	cfg := agentSafeConfig.Load()
	if cfg == nil || !cfg.Enabled {
		return AgentSafeConfig{}, false
	}
	return *cfg, true
}

// AgentSafeEnabled reports whether the preset is active.
func AgentSafeEnabled() bool {
	cfg := agentSafeConfig.Load()
	return cfg != nil && cfg.Enabled
}

// SetDialPolicy installs an explicit process-wide dial policy, or clears it
// when p is nil. An explicit policy is what makes private-IP blocking opt-in
// for hosts that do not use AgentSafe.
func SetDialPolicy(p *DialPolicy) {
	if p == nil {
		explicitPolicy.Store(nil)
		policyEpoch.Add(1)
		return
	}
	copyPolicy := *p
	copyPolicy.AllowHosts = append([]string(nil), p.AllowHosts...)
	copyPolicy.DenyHosts = append([]string(nil), p.DenyHosts...)
	explicitPolicy.Store(&copyPolicy)
	policyEpoch.Add(1)
}

// CurrentDialPolicy returns the effective dial policy and whether a guard is
// active. AgentSafe, when enabled, wins over an explicit policy: a preset a
// host turned on for agent traffic must not be weakened by a second policy.
// With AgentSafe disabled, an explicit policy is the opt-in guard.
func CurrentDialPolicy() (DialPolicy, bool) {
	if cfg, ok := CurrentAgentSafeConfig(); ok {
		return cfg.DialPolicy(), true
	}
	if p := explicitPolicy.Load(); p != nil {
		return *p, true
	}
	return DialPolicy{}, false
}

// PolicyEpoch changes whenever the process egress policy changes. Connection
// pools include it in their keys so a connection dialed under a permissive
// policy is never reused under a restrictive one.
func PolicyEpoch() uint64 { return policyEpoch.Load() }

// NodeTypeAllowed reports whether a node type may be compiled under the given
// preset. AgentSafe rejects the default high-risk set unless allowlisted.
func NodeTypeAllowed(cfg AgentSafeConfig, nodeType string) bool {
	if !cfg.Enabled {
		return true
	}
	if !isDefaultDeniedNodeType(nodeType) {
		return true
	}
	for _, allowed := range cfg.AllowedNodeTypes {
		if matchNodeType(allowed, nodeType) {
			return true
		}
	}
	return false
}

// AgentSafeAllowsNodeType applies the process preset to nodeType.
func AgentSafeAllowsNodeType(nodeType string) bool {
	cfg, ok := CurrentAgentSafeConfig()
	if !ok {
		return true
	}
	return NodeTypeAllowed(cfg, nodeType)
}

// PlaintextGRPCAllowed reports whether an AgentSafe process may dial host with
// insecure.NewCredentials(). Disabled preset => true for backward compatibility.
func PlaintextGRPCAllowed(host string) bool {
	cfg, ok := CurrentAgentSafeConfig()
	if !ok || !cfg.Enabled {
		return true
	}
	if cfg.AllowPlaintextGRPC {
		return true
	}
	hostOnly := host
	if h, _, err := splitHostPortLoose(host); err == nil {
		hostOnly = h
	}
	for _, pattern := range cfg.AllowedPlaintextGRPCHosts {
		if matchHostPattern(pattern, hostOnly) {
			return true
		}
	}
	return false
}

func isDefaultDeniedNodeType(nodeType string) bool {
	for _, denied := range DefaultAgentSafeDeniedNodeTypes {
		if nodeType == denied {
			return true
		}
	}
	return false
}

func matchNodeType(pattern, nodeType string) bool {
	if strings.HasSuffix(pattern, "*") {
		return strings.HasPrefix(nodeType, strings.TrimSuffix(pattern, "*"))
	}
	return pattern == nodeType
}

func matchHostPattern(pattern, host string) bool {
	p, err := parseHostPattern(pattern)
	if err != nil {
		return false
	}
	normalized, err := NormalizeHost(host)
	if err != nil {
		return false
	}
	return p.matches(normalized)
}
