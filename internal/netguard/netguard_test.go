package netguard

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
)

func TestIsBlockedSpecialRanges(t *testing.T) {
	blocked := []string{
		"0.0.0.0", "0.0.0.1", "0.255.255.255",
		"10.0.0.1", "100.64.0.1", "100.100.100.200",
		"127.0.0.1", "127.255.255.255",
		"169.254.169.254", "172.16.0.1", "172.31.255.255",
		"192.0.0.5", "192.168.0.1", "198.18.0.1", "198.19.255.255",
		"224.0.0.1", "240.0.0.1", "255.255.255.255",
		"::", "::1", "::2", "::ffff:127.0.0.1", "::ffff:10.0.0.1",
		"64:ff9b::1", "64:ff9b:1::1", "100::1",
		"2001::1", "2001:db8::1", "2002::1",
		"fc00::1", "fdff::1", "fe80::1", "febf::1", "ff00::1",
	}
	for _, raw := range blocked {
		addr, err := netip.ParseAddr(raw)
		if err != nil {
			t.Fatalf("bad test address %q: %v", raw, err)
		}
		if !IsBlocked(addr) {
			t.Errorf("IsBlocked(%s) = false, want true", raw)
		}
	}

	allowed := []string{
		"8.8.8.8", "93.184.216.34", "1.1.1.1",
		"2606:2800:220:1:248:1893:25c8:1946",
	}
	for _, raw := range allowed {
		addr, err := netip.ParseAddr(raw)
		if err != nil {
			t.Fatalf("bad test address %q: %v", raw, err)
		}
		if IsBlocked(addr) {
			t.Errorf("IsBlocked(%s) = true, want false", raw)
		}
	}
}

func TestIsBlockedUnmapsIPv4Mapped(t *testing.T) {
	v4, _ := netip.ParseAddr("127.0.0.1")
	mapped, _ := netip.ParseAddr("::ffff:127.0.0.1")
	if IsBlocked(v4) != IsBlocked(mapped) {
		t.Fatalf("mapped address checked differently: v4=%t mapped=%t", IsBlocked(v4), IsBlocked(mapped))
	}
	// A mapped public address must not be blocked either.
	pub4, _ := netip.ParseAddr("8.8.8.8")
	mappedPub, _ := netip.ParseAddr("::ffff:8.8.8.8")
	if IsBlocked(mappedPub) {
		t.Fatal("::ffff:8.8.8.8 was blocked; Unmap canonicalization is missing")
	}
	if IsBlocked(pub4) {
		t.Fatal("8.8.8.8 was blocked")
	}
}

// The hostname allowlist and the private-IP block are intentionally
// independent: naming a host is not consent for whatever address it resolves
// to. This is the regression test for the old supply-pull bypass.
func TestAllowlistDoesNotBypassPrivateIPCheck(t *testing.T) {
	policy := DialPolicy{AllowHosts: []string{"localhost"}}
	if err := CheckHost(policy, "localhost"); err != nil {
		t.Fatalf("allowlisted localhost rejected by host check: %v", err)
	}
	loopback, _ := netip.ParseAddr("127.0.0.1")
	if err := CheckIP(policy, "localhost", loopback); !errors.Is(err, ErrBlockedAddress) {
		t.Fatalf("allowlisted hostname bypassed private-IP check: %v", err)
	}
	// Explicit consent is the only way through.
	policy.AllowPrivateIPs = true
	if err := CheckIP(policy, "localhost", loopback); err != nil {
		t.Fatalf("AllowPrivateIPs did not permit loopback: %v", err)
	}
}

func TestDenyListWinsAndWildcardForms(t *testing.T) {
	policy := DialPolicy{
		AllowHosts: []string{".example.com", "*.wild.example"},
		DenyHosts:  []string{".blocked.example.com"},
	}
	for _, host := range []string{"example.com", "api.example.com", "a.wild.example"} {
		if err := CheckHost(policy, host); err != nil {
			t.Errorf("CheckHost(%q) = %v, want nil", host, err)
		}
	}
	for _, host := range []string{"wild.example", "other.test", "blocked.example.com", "x.blocked.example.com"} {
		if err := CheckHost(policy, host); err == nil {
			t.Errorf("CheckHost(%q) = nil, want refusal", host)
		}
	}
}

// SafeDialContext must reject a literal address that is blocked without
// attempting a connection, and a hostname that resolves only to blocked
// addresses must fail before dialing. localhost resolves deterministically to a
// loopback address through the hosts file.
func TestSafeDialContextRejectsBlockedDestinations(t *testing.T) {
	dial := SafeDialContext(DialPolicy{})

	_, err := dial(context.Background(), "tcp", "127.0.0.1:1")
	if !errors.Is(err, ErrBlockedAddress) {
		t.Fatalf("literal loopback dial error = %v, want ErrBlockedAddress", err)
	}

	_, err = dial(context.Background(), "tcp", "localhost:1")
	if !errors.Is(err, ErrBlockedAddress) {
		t.Fatalf("hostname loopback dial error = %v, want ErrBlockedAddress", err)
	}
}

func TestSafeDialContextDialsValidatedAddress(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	}))
	defer srv.Close()

	// The test server is loopback; explicit consent is required now that the
	// allowlist no longer implies it.
	policy := DialPolicy{AllowPrivateIPs: true}
	client := &http.Client{Transport: NewSafeTransport(policy)}
	defer client.CloseIdleConnections()

	resp, err := client.Get(srv.URL)
	if err != nil {
		t.Fatalf("guarded request: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
}

func TestSafeTransportDisablesProxy(t *testing.T) {
	policy := DialPolicy{AllowPrivateIPs: true, AllowRawHTTP: true}
	transport := NewSafeTransport(policy)
	if transport.Proxy != nil {
		t.Fatal("NewSafeTransport left Proxy set; HTTP_PROXY could bypass the address guard")
	}
	// The original default transport must not be mutated.
	if dt, ok := http.DefaultTransport.(*http.Transport); ok && dt.DialContext == nil {
		// Nothing to assert: the clone is what installs the dialer.
	}
}

// The resolver answer set is validated once and the validated literal is
// dialed. A resolver that would answer differently on a second lookup (the
// DNS-rebinding shape) cannot redirect the connection because there is no
// second lookup.
func TestSafeDialContextResolvesOnceAndDialsTheValidatedAddress(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Skipf("cannot listen: %v", err)
	}
	defer listener.Close()
	port := listener.Addr().(*net.TCPAddr).Port

	var lookups atomic.Int32
	origLookup := lookupNetIP
	lookupNetIP = func(_ context.Context, _, _ string) ([]netip.Addr, error) {
		n := lookups.Add(1)
		if n == 1 {
			return []netip.Addr{netip.MustParseAddr("127.0.0.1")}, nil
		}
		// If the implementation resolved again, this would be a different
		// (blocked) address.
		return []netip.Addr{netip.MustParseAddr("10.0.0.7")}, nil
	}
	t.Cleanup(func() { lookupNetIP = origLookup })

	go func() {
		conn, err := listener.Accept()
		if err == nil {
			_ = conn.Close()
		}
	}()

	dial := SafeDialContext(DialPolicy{AllowPrivateIPs: true})
	conn, err := dial(context.Background(), "tcp", net.JoinHostPort("rebind.test", strconv.Itoa(port)))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	_ = conn.Close()
	if got := lookups.Load(); got != 1 {
		t.Fatalf("resolver called %d times, want 1: a second lookup reintroduces the rebinding window", got)
	}
}

func TestNormalizeHostCanonicalizesIPv6AndMappedAddresses(t *testing.T) {
	for _, tt := range []struct{ raw, want string }{
		{"[::1]", "::1"},
		{"[::ffff:127.0.0.1]", "127.0.0.1"},
		{"EXAMPLE.COM", "example.com"},
		{"127.0.0.1", "127.0.0.1"},
	} {
		got, err := NormalizeHost(tt.raw)
		if err != nil {
			t.Fatalf("NormalizeHost(%q): %v", tt.raw, err)
		}
		if got != tt.want {
			t.Errorf("NormalizeHost(%q) = %q, want %q", tt.raw, got, tt.want)
		}
	}
}

func TestSafeDialContextHandlesGRPCLiteralTarget(t *testing.T) {
	// gRPC hands the dialer an already-resolved ip:port. It must be checked as
	// a literal rather than routed back through DNS.
	dial := SafeGRPCDialer(DialPolicy{})
	_, err := dial(context.Background(), "127.0.0.1:50051")
	if !errors.Is(err, ErrBlockedAddress) {
		t.Fatalf("gRPC literal loopback error = %v, want ErrBlockedAddress", err)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Skipf("cannot listen: %v", err)
	}
	defer listener.Close()
	allow := SafeGRPCDialer(DialPolicy{AllowPrivateIPs: true})
	conn, err := allow(context.Background(), listener.Addr().String())
	if err != nil {
		t.Fatalf("allowed literal gRPC dial: %v", err)
	}
	_ = conn.Close()
}

func TestAgentSafeNodeTypeGate(t *testing.T) {
	cfg := AgentSafeConfig{Enabled: true}
	for _, nodeType := range DefaultAgentSafeDeniedNodeTypes {
		if NodeTypeAllowed(cfg, nodeType) {
			t.Errorf("AgentSafe allowed high-risk node type %q", nodeType)
		}
	}
	if !NodeTypeAllowed(cfg, "xflow.http") {
		t.Error("AgentSafe rejected xflow.http")
	}
	cfg.AllowedNodeTypes = []string{"xflow.trigger.*"}
	if !NodeTypeAllowed(cfg, "xflow.trigger.redis") {
		t.Error("wildcard allowlist did not permit xflow.trigger.redis")
	}
}

func TestPlaintextGRPCAllowed(t *testing.T) {
	SetAgentSafeConfig(AgentSafeConfig{})
	t.Cleanup(func() { SetAgentSafeConfig(AgentSafeConfig{}) })
	if !PlaintextGRPCAllowed("127.0.0.1:50051") {
		t.Fatal("plaintext must be allowed when AgentSafe is disabled")
	}

	SetAgentSafeConfig(AgentSafeConfig{Enabled: true})
	if PlaintextGRPCAllowed("127.0.0.1:50051") {
		t.Fatal("AgentSafe allowed plaintext gRPC by default")
	}
	SetAgentSafeConfig(AgentSafeConfig{Enabled: true, AllowedPlaintextGRPCHosts: []string{"127.0.0.1"}})
	if !PlaintextGRPCAllowed("127.0.0.1:50051") {
		t.Fatal("explicit allowlist did not permit plaintext gRPC")
	}
}

func TestPolicyEpochChangesWithPolicy(t *testing.T) {
	SetDialPolicy(nil)
	before := PolicyEpoch()
	SetDialPolicy(&DialPolicy{AllowPrivateIPs: true})
	t.Cleanup(func() { SetDialPolicy(nil) })
	if PolicyEpoch() == before {
		t.Fatal("PolicyEpoch did not change when the dial policy changed")
	}
}

func TestBlockedErrorMentionsHost(t *testing.T) {
	addr, _ := netip.ParseAddr("10.0.0.7")
	err := CheckIP(DialPolicy{}, "internal.example", addr)
	if err == nil || !strings.Contains(err.Error(), "internal.example") {
		t.Fatalf("blocked error = %v, want the host name", err)
	}
}
