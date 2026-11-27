package main

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func envLookup(values map[string]string) func(string) string {
	return func(key string) string { return values[key] }
}

func TestParseConfigFlagsAndEnvironment(t *testing.T) {
	clearMCPEnv(t)

	cfg, err := parseConfig([]string{"--max-tool-bytes", "2048", "--page-size"}, envLookup(nil), io.Discard)
	if err == nil {
		t.Fatalf("undefined flag was accepted: %#v", cfg)
	}

	cfg, err = parseConfig([]string{"--max-tool-bytes", "2048"}, envLookup(map[string]string{
		"XFLOW_API": "http://env-api/",
	}), io.Discard)
	if err != nil {
		t.Fatalf("parseConfig: %v", err)
	}
	if cfg.api != "http://env-api" {
		t.Fatalf("api = %q, want the trailing slash trimmed", cfg.api)
	}
	if cfg.maxToolBytes != 2048 {
		t.Fatalf("maxToolBytes = %d", cfg.maxToolBytes)
	}

	cfg, err = parseConfig(nil, envLookup(map[string]string{"XFLOW_API_ADDR": "http://fallback"}), io.Discard)
	if err != nil || cfg.api != "http://fallback" {
		t.Fatalf("XFLOW_API_ADDR fallback: cfg=%#v err=%v", cfg, err)
	}

	cfg, err = parseConfig([]string{"--api", "http://flag", "--allowed-origins", "http://a, http://b/"},
		envLookup(map[string]string{"XFLOW_API": "http://env"}), io.Discard)
	if err != nil {
		t.Fatalf("parseConfig: %v", err)
	}
	if cfg.api != "http://flag" {
		t.Fatalf("explicit --api lost to the environment: %q", cfg.api)
	}
	if len(cfg.allowedOrigins) != 2 || cfg.allowedOrigins[1] != "http://b/" {
		t.Fatalf("allowedOrigins = %#v", cfg.allowedOrigins)
	}

	if _, err := parseConfig(nil, envLookup(nil), io.Discard); err == nil {
		t.Fatal("missing API endpoint was accepted")
	}
	if _, err := parseConfig([]string{"--api", "http://x", "--max-tool-bytes", "0"}, envLookup(nil), io.Discard); err == nil {
		t.Fatal("zero --max-tool-bytes was accepted")
	}
	if _, err := parseConfig([]string{"--token", "plaintext"}, envLookup(nil), io.Discard); err == nil {
		t.Fatal("plaintext --token flag must not exist")
	}
}

func TestShowVersionNeedsNoAPI(t *testing.T) {
	clearMCPEnv(t)
	cfg, err := parseConfig([]string{"--version"}, envLookup(nil), io.Discard)
	if err != nil {
		t.Fatalf("parseConfig(--version): %v", err)
	}
	if !cfg.showVersion {
		t.Fatal("--version not recorded")
	}
}

func TestNonLoopbackBindMatrix(t *testing.T) {
	cases := map[string]bool{
		"127.0.0.1:8080":   true,
		"localhost:8080":   true,
		"[::1]:8080":       true,
		"0.0.0.0:8080":     false,
		":8080":            false,
		"example.com:8080": false,
	}
	for addr, want := range cases {
		got, err := isLoopbackBind(addr)
		if err != nil {
			t.Errorf("isLoopbackBind(%q): %v", addr, err)
			continue
		}
		if got != want {
			t.Errorf("isLoopbackBind(%q) = %v, want %v", addr, got, want)
		}
	}
	if _, err := isLoopbackBind("not-an-address"); err == nil {
		t.Fatal("malformed address was accepted")
	}
}

func TestPrepareRuntimeHTTPSecurity(t *testing.T) {
	clearMCPEnv(t)

	base := func() *config {
		return &config{api: "http://api", maxToolBytes: defaultMaxToolBytes, requestTimeout: defaultRequestLimit}
	}

	nonLoopback := base()
	nonLoopback.httpAddr = "0.0.0.0:8765"
	nonLoopback.passthroughAuth = true
	if _, err := prepareRuntime(nonLoopback, envLookup(nil)); err == nil || !strings.Contains(err.Error(), "loopback") {
		t.Fatalf("non-loopback bind error = %v, want a loopback refusal", err)
	}
	nonLoopback.allowNonLoopback = true
	if _, err := prepareRuntime(nonLoopback, envLookup(nil)); err != nil {
		t.Fatalf("--allow-non-loopback was not honoured: %v", err)
	}

	unauthenticated := base()
	unauthenticated.httpAddr = "127.0.0.1:8765"
	if _, err := prepareRuntime(unauthenticated, envLookup(nil)); err == nil {
		t.Fatal("HTTP startup without any authentication was accepted")
	}

	both := base()
	both.httpAddr = "127.0.0.1:8765"
	both.passthroughAuth = true
	both.httpAuthTokenFile = "/tmp/token"
	if _, err := prepareRuntime(both, envLookup(map[string]string{"XFLOW_MCP_HTTP_TOKEN": "x"})); err == nil {
		t.Fatal("passthrough plus static HTTP token was accepted")
	}

	staticEnv := base()
	staticEnv.httpAddr = "127.0.0.1:8765"
	rt, err := prepareRuntime(staticEnv, envLookup(map[string]string{"XFLOW_MCP_HTTP_TOKEN": "mcp-secret"}))
	if err != nil {
		t.Fatalf("static HTTP token from environment: %v", err)
	}
	if rt.httpToken != "mcp-secret" {
		t.Fatalf("httpToken = %q", rt.httpToken)
	}
}

func TestTokenFilePermissionsAndPrecedence(t *testing.T) {
	clearMCPEnv(t)
	dir := t.TempDir()
	path := filepath.Join(dir, "token")
	if err := os.WriteFile(path, []byte("file-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg := &config{api: "http://api", tokenFile: path}
	rt, err := prepareRuntime(cfg, envLookup(map[string]string{"XFLOW_TOKEN": "env-token"}))
	if err != nil {
		t.Fatalf("prepareRuntime: %v", err)
	}
	if rt.apiToken != "file-token" {
		t.Fatalf("apiToken = %q, want the token file to win", rt.apiToken)
	}

	if err := os.Chmod(path, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := prepareRuntime(cfg, envLookup(nil)); err == nil || !strings.Contains(err.Error(), "0600") {
		t.Fatalf("group-readable token file error = %v, want a 0600 refusal", err)
	}
}

func TestTokenEnvironmentFallback(t *testing.T) {
	clearMCPEnv(t)
	cfg := &config{api: "http://api"}
	rt, err := prepareRuntime(cfg, envLookup(map[string]string{"XFLOW_API_TOKEN": "legacy-token"}))
	if err != nil {
		t.Fatalf("prepareRuntime: %v", err)
	}
	if rt.apiToken != "legacy-token" {
		t.Fatalf("apiToken = %q, want XFLOW_API_TOKEN fallback", rt.apiToken)
	}
}
