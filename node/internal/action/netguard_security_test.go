package action_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"

	"github.com/xbcio/xflow/internal/netguard"
	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/node"
	actionimpl "github.com/xbcio/xflow/node/internal/action"
	"github.com/xbcio/xflow/node/registry"
	"github.com/xbcio/xflow/types"
)

func resetEgressState(t *testing.T) {
	t.Helper()
	netguard.SetDialPolicy(nil)
	netguard.SetAgentSafeConfig(netguard.AgentSafeConfig{})
	t.Cleanup(func() {
		netguard.SetDialPolicy(nil)
		netguard.SetAgentSafeConfig(netguard.AgentSafeConfig{})
	})
}

func credentialInput(params map[string]any, cred map[string]any) *types.Input {
	input := &types.Input{Params: params}
	input.SetCredentialResolver(func(_ namespace.Namespace, _ string) map[string]any { return cred })
	return input
}

func permanentCode(t *testing.T, err error) string {
	t.Helper()
	if err == nil {
		t.Fatal("expected an error, got nil")
	}
	if !types.IsPermanent(err) {
		t.Fatalf("error must be permanent, got %v", err)
	}
	var ce *types.ClassifiedError
	if !errors.As(err, &ce) {
		t.Fatalf("error is not *types.ClassifiedError: %T %v", err, err)
	}
	return ce.Code
}

func TestHTTP_AuthenticationWithInsecureSkipVerifyIsRejected(t *testing.T) {
	resetEgressState(t)
	h, _ := registry.Lookup("xflow.http")
	b := node.HTTP("GET", "https://example.test").Auth("cred").InsecureSkipVerify()
	input := credentialInput(b.RawParams().(map[string]any), map[string]any{
		"type": "bearer", "token": "secret",
	})

	_, err := h.Execute(context.Background(), input)
	if got := permanentCode(t, err); got != "http.invalid_config" {
		t.Fatalf("code = %q, want http.invalid_config", got)
	}
}

func TestHTTP_AgentSafeForbidsRawMode(t *testing.T) {
	resetEgressState(t)
	node.SetAgentSafe(node.AgentSafeConfig{Enabled: true})
	h, _ := registry.Lookup("xflow.http")
	b := node.HTTP("GET", "https://example.test").SetMode("raw")
	_, err := h.Execute(context.Background(), &types.Input{Params: b.RawParams().(map[string]any)})
	if got := permanentCode(t, err); got != "http.invalid_config" {
		t.Fatalf("code = %q, want http.invalid_config", got)
	}
}

func TestHTTP_AgentSafeForbidsInsecureSkipVerify(t *testing.T) {
	resetEgressState(t)
	node.SetAgentSafe(node.AgentSafeConfig{Enabled: true})
	h, _ := registry.Lookup("xflow.http")
	b := node.HTTP("GET", "https://example.test").InsecureSkipVerify()
	_, err := h.Execute(context.Background(), &types.Input{Params: b.RawParams().(map[string]any)})
	if got := permanentCode(t, err); got != "http.invalid_config" {
		t.Fatalf("code = %q, want http.invalid_config", got)
	}
}

// An active guard must ignore an environment/transport proxy: with a proxy the
// dialer would validate the proxy's address, not the destination's.
func TestHTTP_GuardIsImmuneToProxyConfiguration(t *testing.T) {
	resetEgressState(t)
	var proxyCalled atomic.Bool
	proxyURL, _ := url.Parse("http://127.0.0.1:1")

	orig := actionimpl.DefaultHTTPClient
	actionimpl.DefaultHTTPClient = &http.Client{Transport: &http.Transport{
		Proxy: func(*http.Request) (*url.URL, error) {
			proxyCalled.Store(true)
			return proxyURL, nil
		},
	}}
	t.Cleanup(func() { actionimpl.DefaultHTTPClient = orig })
	t.Setenv("HTTP_PROXY", proxyURL.String())
	t.Setenv("HTTPS_PROXY", proxyURL.String())

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	netguard.SetDialPolicy(&netguard.DialPolicy{
		AllowHosts:      []string{"127.0.0.1"},
		AllowPrivateIPs: true,
		AllowRawHTTP:    true,
	})

	h, _ := registry.Lookup("xflow.http")
	b := node.HTTP("GET", srv.URL)
	out, err := h.Execute(context.Background(), &types.Input{Params: b.RawParams().(map[string]any)})
	if err != nil {
		t.Fatalf("guarded request failed: %v", err)
	}
	if out.Data["status"] != http.StatusOK {
		t.Fatalf("status = %v, want 200", out.Data["status"])
	}
	if proxyCalled.Load() {
		t.Fatal("transport proxy was consulted despite an active egress guard")
	}
}

func TestHTTP_GuardRejectsPlainHTTPWithoutAllowRawHTTP(t *testing.T) {
	resetEgressState(t)
	netguard.SetDialPolicy(&netguard.DialPolicy{
		AllowHosts:      []string{"127.0.0.1"},
		AllowPrivateIPs: true,
		// AllowRawHTTP deliberately false.
	})
	h, _ := registry.Lookup("xflow.http")
	b := node.HTTP("GET", "http://127.0.0.1:1/")
	_, err := h.Execute(context.Background(), &types.Input{Params: b.RawParams().(map[string]any)})
	if got := permanentCode(t, err); got != "http.insecure_scheme" {
		t.Fatalf("code = %q, want http.insecure_scheme", got)
	}
}

// A credentialed cross-origin redirect must lose every credential header,
// including a custom API-key header (not just Authorization).
func TestHTTP_RedirectStripsCustomAuthHeaderCrossOrigin(t *testing.T) {
	resetEgressState(t)

	var leaked string
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		leaked = r.Header.Get("X-Custom-Key")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer target.Close()

	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+"/next", http.StatusFound)
	}))
	defer origin.Close()

	netguard.SetDialPolicy(&netguard.DialPolicy{
		AllowHosts:      []string{"127.0.0.1"},
		AllowPrivateIPs: true,
		AllowRawHTTP:    true,
	})

	h, _ := registry.Lookup("xflow.http")
	b := node.HTTP("GET", origin.URL+"/start").Auth("cred")
	input := credentialInput(b.RawParams().(map[string]any), map[string]any{
		"type": "api_key", "header": "X-Custom-Key", "value": "secret",
	})
	if _, err := h.Execute(context.Background(), input); err != nil {
		t.Fatalf("redirected request failed: %v", err)
	}
	if leaked != "" {
		t.Fatalf("cross-origin redirect leaked X-Custom-Key = %q", leaked)
	}
}

// A credentialed https -> http redirect is refused outright, before the target
// is contacted.
func TestHTTP_RedirectRefusesHTTPSDowngradeWithCredentials(t *testing.T) {
	resetEgressState(t)

	var downgradeHit atomic.Bool
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		downgradeHit.Store(true)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer target.Close()

	origin := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+"/next", http.StatusFound)
	}))
	defer origin.Close()

	orig := actionimpl.DefaultHTTPClient
	actionimpl.DefaultHTTPClient = origin.Client()
	t.Cleanup(func() { actionimpl.DefaultHTTPClient = orig })

	netguard.SetDialPolicy(&netguard.DialPolicy{
		AllowHosts:      []string{"127.0.0.1"},
		AllowPrivateIPs: true,
		AllowRawHTTP:    true,
	})

	h, _ := registry.Lookup("xflow.http")
	b := node.HTTP("GET", origin.URL+"/start").Auth("cred")
	input := credentialInput(b.RawParams().(map[string]any), map[string]any{
		"type": "bearer", "token": "secret",
	})
	_, err := h.Execute(context.Background(), input)
	if got := permanentCode(t, err); got != "http.insecure_redirect" {
		t.Fatalf("code = %q, want http.insecure_redirect", got)
	}
	if downgradeHit.Load() {
		t.Fatal("the http downgrade target was contacted")
	}
}

func TestGRPC_AgentSafeForbidsPlaintextByDefault(t *testing.T) {
	resetEgressState(t)
	node.SetAgentSafe(node.AgentSafeConfig{Enabled: true})

	h, _ := registry.Lookup("xflow.grpc")
	b := node.GRPC("svc.Service", "Call", "127.0.0.1:1")
	_, err := h.Execute(context.Background(), &types.Input{Params: b.RawParams().(map[string]any)})
	if got := permanentCode(t, err); got != "grpc.plaintext_forbidden" {
		t.Fatalf("code = %q, want grpc.plaintext_forbidden", got)
	}
}

func TestGRPC_AgentSafePlaintextAllowlistReachesPool(t *testing.T) {
	resetEgressState(t)
	node.SetAgentSafe(node.AgentSafeConfig{
		Enabled:                   true,
		AllowPrivateIPs:           true,
		AllowedPlaintextGRPCHosts: []string{"127.0.0.1"},
	})

	h, _ := registry.Lookup("xflow.grpc")
	b := node.GRPC("svc.Service", "Call", "127.0.0.1:1")
	_, err := h.Execute(context.Background(), &types.Input{Params: b.RawParams().(map[string]any)})
	// No pool is attached, which proves the plaintext gate allowed the dial to
	// proceed to the next stage.
	if got := permanentCode(t, err); got != "grpc.no_pool" {
		t.Fatalf("code = %q, want grpc.no_pool", got)
	}
}
