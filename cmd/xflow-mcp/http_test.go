package main

import (
	"bytes"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// newTestRuntime builds the server-side configuration directly, bypassing flag
// parsing: these tests are about the transport, not about flags.
func newTestRuntime(apiURL string) *runtimeConfig {
	return &runtimeConfig{
		config: config{
			api:            apiURL,
			maxToolBytes:   defaultMaxToolBytes,
			requestTimeout: 10 * time.Second,
		},
	}
}

func newTestHTTPTransport(t *testing.T, apiURL string, origins []string, passthrough bool, staticToken, apiToken string) *httpTransport {
	t.Helper()
	rt := newTestRuntime(apiURL)
	rt.apiToken = apiToken
	allowed := map[string]bool{}
	for _, origin := range origins {
		allowed[normalizeOrigin(origin)] = true
	}
	logger := log.New(io.Discard, "", 0)
	return newHTTPTransport(newServer(rt, logger), logger, allowed, passthrough, staticToken)
}

func postRPC(t *testing.T, endpoint string, msg map[string]any, token, origin string) (*http.Response, []byte) {
	t.Helper()
	raw, err := json.Marshal(msg)
	if err != nil {
		t.Fatalf("encode request: %v", err)
	}
	req, err := http.NewRequest(http.MethodPost, endpoint+"/mcp", bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if origin != "" {
		req.Header.Set("Origin", origin)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /mcp: %v", err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	return resp, body
}

func TestHTTPOriginAllowlist(t *testing.T) {
	clearMCPEnv(t)
	api := newMockAPI(t)
	transport := newTestHTTPTransport(t, api.srv.URL, []string{"http://localhost:3000"}, true, "", "")
	ts := httptest.NewServer(transport)
	t.Cleanup(ts.Close)

	resp, _ := postRPC(t, ts.URL, rpc(1, "initialize", nil), "caller-token", "http://evil.example")
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("cross-origin status = %d, want 403", resp.StatusCode)
	}
	if len(api.calls()) != 0 {
		t.Fatalf("cross-origin request reached the API: %+v", api.calls())
	}

	resp, body := postRPC(t, ts.URL, rpc(2, "initialize", nil), "caller-token", "http://localhost:3000")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("allowed origin status = %d, want 200: %s", resp.StatusCode, body)
	}
	resp, _ = postRPC(t, ts.URL, rpc(3, "ping", nil), "caller-token", "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("no-origin status = %d, want 200", resp.StatusCode)
	}
}

func TestHTTPDefaultRejectsBrowserOrigins(t *testing.T) {
	clearMCPEnv(t)
	api := newMockAPI(t)
	transport := newTestHTTPTransport(t, api.srv.URL, nil, true, "", "")
	ts := httptest.NewServer(transport)
	t.Cleanup(ts.Close)

	resp, _ := postRPC(t, ts.URL, rpc(1, "initialize", nil), "caller-token", "http://localhost:3000")
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("default origin status = %d, want 403", resp.StatusCode)
	}
}

func TestHTTPRequiresAuthentication(t *testing.T) {
	clearMCPEnv(t)
	api := newMockAPI(t)
	transport := newTestHTTPTransport(t, api.srv.URL, nil, true, "", "")
	ts := httptest.NewServer(transport)
	t.Cleanup(ts.Close)

	for name, header := range map[string]string{"absent": "", "basic": "Basic dXNlcjpwYXNz"} {
		raw, _ := json.Marshal(rpc(1, "initialize", nil))
		req, err := http.NewRequest(http.MethodPost, ts.URL+"/mcp", bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		if header != "" {
			req.Header.Set("Authorization", header)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("%s auth status = %d, want 401", name, resp.StatusCode)
		}
		if got := resp.Header.Get("WWW-Authenticate"); !strings.Contains(got, "Bearer") {
			t.Fatalf("%s WWW-Authenticate = %q", name, got)
		}
	}
	if len(api.calls()) != 0 {
		t.Fatalf("unauthenticated request reached the API: %+v", api.calls())
	}
}

func TestHTTPBearerPassthroughReachesAPI(t *testing.T) {
	clearMCPEnv(t)
	api := newMockAPI(t)
	transport := newTestHTTPTransport(t, api.srv.URL, nil, true, "", "")
	ts := httptest.NewServer(transport)
	t.Cleanup(ts.Close)

	resp, body := postRPC(t, ts.URL, rpc(1, "initialize", nil), "caller-token", "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("initialize status = %d: %s", resp.StatusCode, body)
	}

	resp, body = postRPC(t, ts.URL,
		toolCall(2, "xflow_list_workflows", map[string]any{}),
		"caller-token", "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("tools/call status = %d: %s", resp.StatusCode, body)
	}
	call := api.firstCall("/v1/workflows")
	if got := call.header.Get("Authorization"); got != "Bearer caller-token" {
		t.Fatalf("API Authorization = %q, want the caller's passthrough token", got)
	}
}

func TestHTTPStaticTokenUsesConfiguredAPIToken(t *testing.T) {
	clearMCPEnv(t)
	api := newMockAPI(t)
	transport := newTestHTTPTransport(t, api.srv.URL, nil, false, "mcp-token", "api-token")
	ts := httptest.NewServer(transport)
	t.Cleanup(ts.Close)

	resp, _ := postRPC(t, ts.URL, rpc(1, "initialize", nil), "wrong-token", "")
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("wrong static token status = %d, want 401", resp.StatusCode)
	}

	resp, body := postRPC(t, ts.URL,
		toolCall(2, "xflow_list_workflows", map[string]any{}),
		"mcp-token", "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("static token status = %d: %s", resp.StatusCode, body)
	}
	call := api.firstCall("/v1/workflows")
	if got := call.header.Get("Authorization"); got != "Bearer api-token" {
		t.Fatalf("API Authorization = %q, want the configured API token", got)
	}
}

func TestHTTPNotificationIsAcceptedWithoutBody(t *testing.T) {
	clearMCPEnv(t)
	api := newMockAPI(t)
	transport := newTestHTTPTransport(t, api.srv.URL, nil, true, "", "")
	ts := httptest.NewServer(transport)
	t.Cleanup(ts.Close)

	resp, body := postRPC(t, ts.URL, notification("notifications/initialized", nil), "caller-token", "")
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("notification status = %d, want 202", resp.StatusCode)
	}
	if len(bytes.TrimSpace(body)) != 0 {
		t.Fatalf("notification body = %q, want empty", body)
	}
}

func TestHTTPRejectsUnsupportedMethodAndPath(t *testing.T) {
	clearMCPEnv(t)
	api := newMockAPI(t)
	transport := newTestHTTPTransport(t, api.srv.URL, nil, true, "", "")
	ts := httptest.NewServer(transport)
	t.Cleanup(ts.Close)

	resp, err := http.Get(ts.URL + "/mcp")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("GET /mcp status = %d, want 405", resp.StatusCode)
	}

	resp2, err := http.Post(ts.URL+"/other", "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	defer resp2.Body.Close()
	if resp2.StatusCode != http.StatusNotFound {
		t.Fatalf("POST /other status = %d, want 404", resp2.StatusCode)
	}
}
