// Package netguard is the shared SSRF/egress guard for every address a node
// (xflow.http, xflow.grpc, xflow.browser.cdp, xflow.supply.http) may contact.
//
// It is deliberately stdlib-only: net/netip, net, context, strings, errors,
// fmt and time. No process-layer, provider-layer or observability package is
// imported, so the node subtree can depend on it without violating the
// layering rules enforced by node/layering_test.go and
// test/architecture/production_dependencies_test.go.
//
// Two invariants drive the design:
//
//   - Every address is canonicalized with netip.Addr.Unmap() before any range
//     check. An IPv4-mapped IPv6 address (::ffff:127.0.0.1) is therefore the
//     IPv4 address it actually dials, and cannot slip past a v4-only range.
//   - Name resolution happens at dial time and the validated address is what
//     is dialed. A second resolution can never answer with a different address
//     than the one that was checked, which is what makes DNS rebinding
//     harmless.
package netguard

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"sort"
	"strings"
	"time"
)

// ErrBlockedAddress is the sentinel wrapped by every address-level refusal.
// Callers use errors.Is to distinguish "the destination is forbidden" from
// "the destination was unreachable", which matters when re-wording the
// diagnostic for an operator.
var ErrBlockedAddress = errors.New("netguard: blocked address")

// BlockedAddressError reports one address refused by the guard.
type BlockedAddressError struct {
	Host   string
	Addr   netip.Addr
	Reason string
}

func (e *BlockedAddressError) Error() string {
	reason := e.Reason
	if reason == "" {
		reason = "reserved, loopback, private, link-local, or unspecified address"
	}
	if e.Host != "" {
		return fmt.Sprintf("address %s of host %q is blocked by the default dial policy (%s)", e.Addr, e.Host, reason)
	}
	return fmt.Sprintf("address %s is blocked by the default dial policy (%s)", e.Addr, reason)
}

// Unwrap makes errors.Is(err, ErrBlockedAddress) work.
func (e *BlockedAddressError) Unwrap() error { return ErrBlockedAddress }

// DialPolicy is the destination policy applied at dial time.
//
// AllowHosts and DenyHosts are hostname policies. Deny wins; when AllowHosts
// is non-empty only a matching host is permitted. Matching is case-insensitive
// and ignores ports and IPv6 brackets. Entries may be an exact host, a suffix
// prefixed with '.', or a wildcard prefixed with '*.'.
//
// AllowPrivateIPs is intentionally independent of the host lists. Configuring
// a hostname allowlist does NOT permit private, loopback or special-purpose
// addresses: an allowlisted name that resolves to 10.0.0.7 is still refused
// unless this flag is explicitly set. That separation is the fix for the old
// supply-pull behaviour where any allowlist entry skipped the address check.
//
// AllowRawHTTP permits plaintext http:// destinations. When false (the secure
// default for an active guard) only https:// is accepted. AllowInsecureTLS
// permits options.insecure_skip_verify; it is false under AgentSafe.
type DialPolicy struct {
	AllowHosts []string
	DenyHosts  []string
	// AllowedHosts and DeniedHosts are accepted aliases for AllowHosts and
	// DenyHosts. They exist because external callers naturally spell the host
	// lists the same way as AgentSafeConfig's AllowedHosts/DeniedHosts.
	AllowedHosts     []string
	DeniedHosts      []string
	AllowPrivateIPs  bool
	AllowRawHTTP     bool
	AllowInsecureTLS bool
}

// allowHosts merges the two spellings of the allow list.
func (p DialPolicy) allowHosts() []string {
	return append(append([]string(nil), p.AllowHosts...), p.AllowedHosts...)
}

// denyHosts merges the two spellings of the deny list.
func (p DialPolicy) denyHosts() []string {
	return append(append([]string(nil), p.DenyHosts...), p.DeniedHosts...)
}

// HostPolicy is a compiled hostname allow/deny list. A nil *HostPolicy permits
// every host.
type HostPolicy struct {
	allow []hostPattern
	deny  []hostPattern
}

type hostPatternKind uint8

const (
	hostExact hostPatternKind = iota
	hostSuffix
	hostWildcard
)

type hostPattern struct {
	kind hostPatternKind
	host string
}

// ParseHostPattern validates one allow/deny entry.
func ParseHostPattern(raw string) (string, error) {
	p, err := parseHostPattern(raw)
	if err != nil {
		return "", err
	}
	return p.String(), nil
}

// ValidateHostPatterns reports whether every entry is a usable host pattern.
func ValidateHostPatterns(raw []string) error {
	_, err := compileHostPatterns(raw)
	return err
}

// NewHostPolicy compiles the optional lists. A nil policy (both lists empty)
// is returned as (nil, nil) so callers keep the no-filtering default.
func NewHostPolicy(allow, deny []string) (*HostPolicy, error) {
	allowPatterns, err := compileHostPatterns(allow)
	if err != nil {
		return nil, err
	}
	denyPatterns, err := compileHostPatterns(deny)
	if err != nil {
		return nil, err
	}
	if len(allowPatterns) == 0 && len(denyPatterns) == 0 {
		return nil, nil
	}
	return &HostPolicy{allow: allowPatterns, deny: denyPatterns}, nil
}

// Check applies the deny list first, then the allow list. A nil policy permits
// the host. The host may be a hostname, an IPv4 literal or a bracketed IPv6
// literal; a port is not accepted here (strip it first) and an invalid host is
// refused rather than matched loosely.
func (p *HostPolicy) Check(host string) error {
	if p == nil {
		return nil
	}
	normalized, err := NormalizeHost(host)
	if err != nil {
		return errors.New("host is invalid")
	}
	if hostPatternsMatch(p.deny, normalized) {
		return fmt.Errorf("host %q is denied", host)
	}
	if len(p.allow) > 0 && !hostPatternsMatch(p.allow, normalized) {
		return fmt.Errorf("host %q is not in the allowlist", host)
	}
	return nil
}

// Permits reports whether Check would succeed.
func (p *HostPolicy) Permits(host string) bool { return p.Check(host) == nil }

func parseHostPattern(raw string) (hostPattern, error) {
	p := hostPattern{kind: hostExact, host: raw}
	switch {
	case strings.HasPrefix(raw, "*."):
		p.kind = hostWildcard
		p.host = raw[2:]
	case strings.HasPrefix(raw, "."):
		p.kind = hostSuffix
		p.host = raw[1:]
	}
	host, err := NormalizeHost(p.host)
	if err != nil {
		return hostPattern{}, err
	}
	if p.kind != hostExact {
		if _, err := netip.ParseAddr(host); err == nil {
			return hostPattern{}, errors.New("host patterns cannot use IP literals")
		}
	}
	p.host = host
	return p, nil
}

func (p hostPattern) String() string {
	switch p.kind {
	case hostSuffix:
		return "." + p.host
	case hostWildcard:
		return "*." + p.host
	default:
		return p.host
	}
}

func (p hostPattern) matches(normalizedHost string) bool {
	switch p.kind {
	case hostSuffix:
		// A suffix includes its apex: ".corp.example" matches corp.example.
		return normalizedHost == p.host || strings.HasSuffix(normalizedHost, "."+p.host)
	case hostWildcard:
		// A wildcard requires at least one additional label.
		return normalizedHost != p.host && strings.HasSuffix(normalizedHost, "."+p.host)
	default:
		return normalizedHost == p.host
	}
}

func compileHostPatterns(raw []string) ([]hostPattern, error) {
	byValue := make(map[string]hostPattern, len(raw))
	for _, value := range raw {
		pattern, err := parseHostPattern(value)
		if err != nil {
			return nil, err
		}
		byValue[pattern.String()] = pattern
	}
	patterns := make([]hostPattern, 0, len(byValue))
	for _, p := range byValue {
		patterns = append(patterns, p)
	}
	sort.Slice(patterns, func(i, j int) bool { return patterns[i].String() < patterns[j].String() })
	return patterns, nil
}

func hostPatternsMatch(patterns []hostPattern, host string) bool {
	for _, p := range patterns {
		if p.matches(host) {
			return true
		}
	}
	return false
}

// NormalizeHost canonicalizes a hostname or IP literal for matching. Ports
// must already be stripped; a scheme, path, credential or whitespace is
// rejected rather than matched loosely. IP literals are canonicalized through
// netip (and IPv4-mapped addresses unmapped), so "127.0.0.1" and
// "::ffff:127.0.0.1" compare equal.
func NormalizeHost(raw string) (string, error) {
	if raw == "" || raw != strings.TrimSpace(raw) || strings.ContainsAny(raw, "/\\?#@") || strings.ContainsAny(raw, " \t\r\n") {
		return "", errors.New("invalid host")
	}
	host := strings.TrimSuffix(strings.TrimPrefix(raw, "["), "]")
	if strings.ContainsAny(host, "[]") {
		return "", errors.New("invalid host")
	}
	if addr, err := netip.ParseAddr(host); err == nil {
		return addr.Unmap().String(), nil
	}
	if strings.Contains(host, ":") || len(host) > 253 {
		return "", errors.New("invalid host")
	}
	for _, label := range strings.Split(host, ".") {
		if label == "" || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return "", errors.New("invalid host")
		}
		for _, r := range label {
			if !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_') {
				return "", errors.New("invalid host")
			}
		}
	}
	return strings.ToLower(host), nil
}

// CheckHost applies only the hostname half of a policy. It never makes an
// address decision; that is CheckIP's job and it is deliberately not coupled.
func CheckHost(policy DialPolicy, host string) error {
	hp, err := NewHostPolicy(policy.allowHosts(), policy.denyHosts())
	if err != nil {
		return errors.New("host policy is invalid")
	}
	return hp.Check(host)
}

// ParseAddr parses an IP literal, unmapping IPv4-mapped IPv6 addresses.
func ParseAddr(raw string) (netip.Addr, error) {
	addr, err := netip.ParseAddr(strings.TrimSuffix(strings.TrimPrefix(raw, "["), "]"))
	if err != nil {
		return netip.Addr{}, err
	}
	return addr.Unmap(), nil
}

// AddrFromIP converts a net.IP (as returned by net.ParseIP) into a canonical
// netip.Addr. A malformed or IPv4-mapped value is unmapped so every later
// range check sees the address that will actually be dialed.
func AddrFromIP(ip net.IP) (netip.Addr, bool) {
	addr, ok := netip.AddrFromSlice(ip)
	if !ok {
		return netip.Addr{}, false
	}
	return addr.Unmap(), true
}

// IsBlocked reports whether addr is a special-purpose destination that must
// not be reachable by default. The input is canonicalized with Unmap first, so
// ::ffff:127.0.0.1 is checked as 127.0.0.1.
func IsBlocked(addr netip.Addr) bool {
	if !addr.IsValid() {
		return true
	}
	addr = addr.Unmap()
	if addr.Is4() {
		for _, r := range blockedIPv4 {
			if r.Contains(addr) {
				return true
			}
		}
		return false
	}
	for _, r := range blockedIPv6 {
		if r.Contains(addr) {
			return true
		}
	}
	return false
}

// ValidateIP is the address-only form of the guard: it rejects every blocked
// special-purpose range after Unmap canonicalization. It carries no host
// context; use CheckIP when a diagnostic should name the hostname.
func ValidateIP(addr netip.Addr) error {
	if !addr.IsValid() {
		return &BlockedAddressError{Addr: addr, Reason: "invalid address"}
	}
	addr = addr.Unmap()
	if IsBlocked(addr) {
		return &BlockedAddressError{Addr: addr}
	}
	return nil
}

// CheckIP applies the address half of a policy. It is independent of the host
// allowlist: an allowlisted hostname resolving to a blocked address is still
// refused unless AllowPrivateIPs is true.
func CheckIP(policy DialPolicy, host string, addr netip.Addr) error {
	if !addr.IsValid() {
		return &BlockedAddressError{Host: host, Addr: addr, Reason: "invalid address"}
	}
	addr = addr.Unmap()
	if policy.AllowPrivateIPs || !IsBlocked(addr) {
		return nil
	}
	return &BlockedAddressError{Host: host, Addr: addr}
}

// lookupNetIP is the resolver seam used by the dialer. It is a variable so a
// test can pin the exact answer set and assert that the validated address — not
// a second resolution — is what gets dialed (the DNS-rebinding invariant).
var lookupNetIP = net.DefaultResolver.LookupNetIP

// SafeDialContext returns a DialContext function that:
//
//   - applies the hostname policy before resolving anything;
//   - resolves the name at dial time;
//   - validates EVERY resolved address (an attacker cannot hide one private
//     record beside a public one);
//   - dials the validated literal address, never the hostname again.
//
// A nil or zero policy still installs this behavior with the secure defaults
// (private addresses blocked, host lists empty), so callers that opt into the
// guard always get address validation. Callers that want no guard must not
// install this function at all.
func SafeDialContext(policy DialPolicy) func(ctx context.Context, network, addr string) (net.Conn, error) {
	hostPolicy, hostPolicyErr := NewHostPolicy(policy.allowHosts(), policy.denyHosts())
	dialer := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}

	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		if hostPolicyErr != nil {
			return nil, errors.New("netguard: host policy is invalid")
		}
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, fmt.Errorf("netguard: invalid address %q: %w", addr, err)
		}
		if err := hostPolicy.Check(host); err != nil {
			return nil, err
		}

		// A literal address (gRPC in particular hands the dialer a resolved
		// ip:port) needs no resolution and must not be resolved: resolve it
		// would be a chance for a different answer.
		if literal, err := ParseAddr(host); err == nil {
			if err := CheckIP(policy, host, literal); err != nil {
				return nil, err
			}
			return dialer.DialContext(ctx, network, net.JoinHostPort(literal.String(), port))
		}

		ips, err := lookupNetIP(ctx, "ip", host)
		if err != nil {
			return nil, fmt.Errorf("netguard: resolve %s: %w", host, err)
		}
		if len(ips) == 0 {
			return nil, fmt.Errorf("netguard: %s resolved to no usable address", host)
		}
		// Validate every answer before dialing any: a record set that mixes a
		// public and a private address is refused as a whole rather than
		// raced, which also stops a split-horizon resolver from succeeding.
		for _, ip := range ips {
			if err := CheckIP(policy, host, ip); err != nil {
				return nil, err
			}
		}
		var firstErr error
		for _, ip := range ips {
			ip = ip.Unmap()
			conn, err := dialer.DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
			if err == nil {
				return conn, nil
			}
			if firstErr == nil {
				firstErr = err
			}
		}
		return nil, firstErr
	}
}

// SafeGRPCDialer adapts SafeDialContext to grpc.WithContextDialer's signature.
func SafeGRPCDialer(policy DialPolicy) func(ctx context.Context, addr string) (net.Conn, error) {
	dial := SafeDialContext(policy)
	return func(ctx context.Context, addr string) (net.Conn, error) {
		return dial(ctx, "tcp", addr)
	}
}

// NewSafeTransport returns an *http.Transport with Proxy explicitly disabled
// and the netguard dialer installed. Proxy must be nil: an environment
// HTTP_PROXY would otherwise make the address guard inspect the proxy's
// address instead of the destination's.
func NewSafeTransport(policy DialPolicy) *http.Transport {
	return newSafeTransport(policy)
}

var blockedIPv4 = mustPrefixes(
	"0.0.0.0/8",      // "this network"; contains 0.0.0.0 and link-local aliases
	"10.0.0.0/8",     // private
	"100.64.0.0/10",  // RFC 6598 shared address space (incl. cloud metadata)
	"127.0.0.0/8",    // loopback
	"169.254.0.0/16", // link-local (incl. 169.254.169.254 metadata)
	"172.16.0.0/12",  // private
	"192.0.0.0/24",   // IETF protocol assignments
	"192.168.0.0/16", // private
	"198.18.0.0/15",  // benchmarking
	"224.0.0.0/4",    // multicast
	"240.0.0.0/4",    // reserved + broadcast
)

var blockedIPv6 = mustPrefixes(
	"::/128",         // unspecified
	"::1/128",        // loopback
	"::/96",          // IPv4-compatible (deprecated, bypasses v4 checks)
	"64:ff9b::/96",   // NAT64 well-known prefix
	"64:ff9b:1::/48", // NAT64 local-use prefix
	"100::/64",       // discard-only
	"2001::/32",      // Teredo
	"2001:db8::/32",  // documentation
	"2002::/16",      // 6to4
	"fc00::/7",       // unique local
	"fe80::/10",      // link-local
	"ff00::/8",       // multicast
)

// splitHostPortLoose tolerates a bare host (no port), which is common when a
// node's host parameter has not been normalized yet.
func splitHostPortLoose(host string) (string, string, error) {
	if h, p, err := net.SplitHostPort(host); err == nil {
		return h, p, nil
	}
	return strings.TrimSuffix(strings.TrimPrefix(host, "["), "]"), "", nil
}

func mustPrefixes(raw ...string) []netip.Prefix {
	prefixes := make([]netip.Prefix, 0, len(raw))
	for _, value := range raw {
		prefixes = append(prefixes, netip.MustParsePrefix(value))
	}
	return prefixes
}

// BlockedPrefixes returns the default blocked ranges, for tests and
// diagnostics. The slices are copies; mutating them has no effect.
func BlockedPrefixes() (ipv4, ipv6 []netip.Prefix) {
	return append([]netip.Prefix(nil), blockedIPv4...), append([]netip.Prefix(nil), blockedIPv6...)
}
