package runner

import (
	"net"
	"testing"
)

// The old supply-pull policy skipped the address check entirely whenever any
// allowlist entry existed. That let an operator pattern like "*.corp.example"
// silently authorize whatever private address DNS returned. Exact IP literals
// are still explicit consent (the documented local/test case); hostname
// patterns are not.
func TestPullAllowlistPrivateConsentOnlyForExactAddresses(t *testing.T) {
	for _, tt := range []struct {
		hosts []string
		want  bool
	}{
		{nil, false},
		{[]string{"127.0.0.1"}, true},
		{[]string{"[::1]"}, true},
		{[]string{"127.0.0.1", "::1"}, true},
		{[]string{"config.example.com"}, false},
		{[]string{".corp.example"}, false},
		{[]string{"*.corp.example"}, false},
		{[]string{"127.0.0.1", "config.example.com"}, false},
	} {
		if got := allowlistNamesExactAddressesOnly(tt.hosts); got != tt.want {
			t.Errorf("allowlistNamesExactAddressesOnly(%v) = %t, want %t", tt.hosts, got, tt.want)
		}
	}
}

func TestPullFetcherUsesExplicitPrivateConsentForIPAllowlist(t *testing.T) {
	pf, err := NewPullSupplyFetcher([]string{"127.0.0.1"}, nil, nil)
	if err != nil {
		t.Fatalf("NewPullSupplyFetcher: %v", err)
	}
	if !pf.dialPolicy.AllowPrivateIPs {
		t.Fatal("an exact-IP allowlist did not grant the documented private consent")
	}

	hostname, err := NewPullSupplyFetcher([]string{"*.corp.example"}, nil, nil)
	if err != nil {
		t.Fatalf("NewPullSupplyFetcher: %v", err)
	}
	if hostname.dialPolicy.AllowPrivateIPs {
		t.Fatal("a hostname pattern silently granted private-IP consent")
	}
}

// The shared netguard tables cover the transition ranges the old local table
// missed.
func TestPullIPBlockedCoversTransitionRanges(t *testing.T) {
	for _, raw := range []string{
		"0.0.0.1",          // 0.0.0.0/8
		"::ffff:127.0.0.1", // IPv4-mapped loopback
		"64:ff9b::1",       // NAT64
		"64:ff9b:1::1",     // NAT64 local-use
		"2002::1",          // 6to4
		"2001::1",          // Teredo
		"::2",              // IPv4-compatible
	} {
		ip := net.ParseIP(raw)
		if ip == nil {
			t.Fatalf("bad test address %q", raw)
		}
		if !pullIPBlocked(ip) {
			t.Errorf("pullIPBlocked(%s) = false, want true", raw)
		}
	}
}
