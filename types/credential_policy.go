package types

import (
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/xbcio/xflow/namespace"
)

// CredentialPolicy is the per-credential authorization envelope a runner
// enforces before a credential is handed to a node handler.
//
// The zero value places no restriction on the credential's use. A field that is
// set narrows that use and is enforced fail-closed: an unknown node type, host,
// URL prefix, database operation or table is refused rather than allowed.
//
// Policies are deliberately separate from the credential values themselves.
// Node handlers receive both through Input (Credential and CredentialPolicy), so
// a credential can be structurally bound to the node type and destination that
// were vetted for it instead of relying on the handler to remember the policy.
type CredentialPolicy struct {
	// AllowedNodeTypes restricts which node types may resolve the credential.
	// Entries are exact node type names; a trailing "*" is a prefix wildcard.
	// Empty means every node type may resolve it.
	AllowedNodeTypes []string `json:"allowed_node_types,omitempty"`
	// AllowedHosts restricts the destinations an HTTP-ish consumer may send
	// the credential to. Entries use the same forms as the node host policy:
	// an exact host, a suffix prefixed with '.', or a wildcard prefixed with
	// "*.". Matching is case-insensitive and ignores ports. Empty means every
	// host the consumer's own policy allows.
	AllowedHosts []string `json:"allowed_hosts,omitempty"`
	// AllowedURLPrefixes restricts full URLs by literal prefix (for example
	// "https://api.github.com/"). Empty means no prefix restriction.
	AllowedURLPrefixes []string `json:"allowed_url_prefixes,omitempty"`
	// AllowedOperations restricts xflow.database operations. Empty means all
	// operations declared by the node are permitted. Under AgentSafe a database
	// credential with no explicit operations is read-only (["select"]).
	AllowedOperations []string `json:"allowed_operations,omitempty"`
	// AllowedTables restricts xflow.database target tables. Empty means every
	// table the node names.
	AllowedTables []string `json:"allowed_tables,omitempty"`
	// MaxQueryTimeout bounds one xflow.database operation. Zero means the
	// node/context deadline is the only bound.
	MaxQueryTimeout time.Duration `json:"max_query_timeout,omitempty"`
	// MaxInsertRows bounds one xflow.database insert_many operation. Zero
	// means no policy-level row bound.
	MaxInsertRows int `json:"max_insert_rows,omitempty"`
}

// NormalizeCredentialNamespace resolves the empty namespace to namespace.Default,
// matching every other namespace-scoped lookup in the process.
func NormalizeCredentialNamespace(ns namespace.Namespace) namespace.Namespace {
	if ns == "" {
		return namespace.Default
	}
	return ns
}

// ResolveNamespacedCredential looks a credential up under the runner's
// configuration.
//
// When namespaced is non-nil the lookup is namespaced-only: an absent namespace
// or an absent credential returns nil and NEVER falls back to legacy. That is
// the structural multi-tenant rule — a runner asked to serve tenant A must not
// hand tenant B's nodes tenant A's credential just because the name matches.
//
// When namespaced is nil, legacy is used. strict isolates legacy credentials to
// namespace.Default; without strict, legacy keeps its documented single-tenant
// behavior for every namespace.
func ResolveNamespacedCredential(
	legacy map[string]map[string]any,
	namespaced map[namespace.Namespace]map[string]map[string]any,
	strict bool,
	ns namespace.Namespace,
	name string,
) map[string]any {
	ns = NormalizeCredentialNamespace(ns)
	if namespaced != nil {
		byName := namespaced[ns]
		if byName == nil {
			return nil
		}
		return byName[name]
	}
	if strict && ns != namespace.Default {
		return nil
	}
	if legacy == nil {
		return nil
	}
	return legacy[name]
}

// ResolveCredentialPolicy looks a policy up by the namespaced key
// ("<namespace>/<name>") first and then by bare name. The two forms let an
// operator write one policy for a credential name shared by every namespace, or
// override it for one tenant.
func ResolveCredentialPolicy(policies map[string]CredentialPolicy, ns namespace.Namespace, name string) *CredentialPolicy {
	if len(policies) == 0 {
		return nil
	}
	ns = NormalizeCredentialNamespace(ns)
	if p, ok := policies[string(ns)+"/"+name]; ok {
		return &p
	}
	if p, ok := policies[name]; ok {
		return &p
	}
	return nil
}

// AllowsNodeType reports whether nodeType may resolve a credential governed by
// this policy. A nil policy allows everything.
func (p *CredentialPolicy) AllowsNodeType(nodeType string) bool {
	if p == nil || len(p.AllowedNodeTypes) == 0 {
		return true
	}
	for _, pattern := range p.AllowedNodeTypes {
		if wildcardMatch(pattern, nodeType) {
			return true
		}
	}
	return false
}

// AllowsHost reports whether host matches the policy's host allowlist. The host
// is the URL hostname (no port).
func (p *CredentialPolicy) AllowsHost(host string) bool {
	if p == nil || len(p.AllowedHosts) == 0 {
		return true
	}
	host = strings.ToLower(strings.TrimSpace(host))
	for _, pattern := range p.AllowedHosts {
		if hostPatternMatch(pattern, host) {
			return true
		}
	}
	return false
}

// CheckURL enforces AllowedHosts and AllowedURLPrefixes against a destination
// URL. It is called before sending a credential-bearing request and again for
// every redirect hop.
func (p *CredentialPolicy) CheckURL(u *url.URL) error {
	if p == nil || u == nil {
		return nil
	}
	if !p.AllowsHost(u.Hostname()) {
		return fmt.Errorf("credential policy does not allow host %q", u.Hostname())
	}
	if len(p.AllowedURLPrefixes) > 0 {
		raw := u.String()
		for _, prefix := range p.AllowedURLPrefixes {
			if prefix != "" && strings.HasPrefix(raw, prefix) {
				return nil
			}
		}
		return fmt.Errorf("credential policy does not allow URL %q", raw)
	}
	return nil
}

// AllowsOperation reports whether a database operation is permitted. A nil
// policy allows every operation.
func (p *CredentialPolicy) AllowsOperation(operation string) bool {
	if p == nil || len(p.AllowedOperations) == 0 {
		return true
	}
	for _, allowed := range p.AllowedOperations {
		if strings.EqualFold(strings.TrimSpace(allowed), strings.TrimSpace(operation)) {
			return true
		}
	}
	return false
}

// AllowsTable reports whether a database table is permitted. A nil policy
// allows every table.
func (p *CredentialPolicy) AllowsTable(table string) bool {
	if p == nil || len(p.AllowedTables) == 0 {
		return true
	}
	for _, allowed := range p.AllowedTables {
		if wildcardMatch(allowed, table) {
			return true
		}
	}
	return false
}

// QueryTimeout returns the policy's query timeout, or zero when unset.
func (p *CredentialPolicy) QueryTimeout() time.Duration {
	if p == nil {
		return 0
	}
	return p.MaxQueryTimeout
}

// InsertRowLimit returns the policy's insert_many row limit, or zero when unset.
func (p *CredentialPolicy) InsertRowLimit() int {
	if p == nil {
		return 0
	}
	return p.MaxInsertRows
}

func wildcardMatch(pattern, value string) bool {
	if pattern == value {
		return true
	}
	if strings.HasSuffix(pattern, "*") {
		return strings.HasPrefix(value, strings.TrimSuffix(pattern, "*"))
	}
	return false
}

func hostPatternMatch(pattern, host string) bool {
	pattern = strings.ToLower(strings.TrimSpace(pattern))
	if pattern == "" {
		return false
	}
	switch {
	case strings.HasPrefix(pattern, "*."):
		suffix := pattern[1:] // ".example.com"
		base := pattern[2:]   // "example.com"
		return host == base || strings.HasSuffix(host, suffix)
	case strings.HasPrefix(pattern, "."):
		return host == pattern[1:] || strings.HasSuffix(host, pattern)
	default:
		return host == pattern
	}
}
