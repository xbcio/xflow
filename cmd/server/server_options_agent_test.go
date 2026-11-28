package main

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	xflowsdk "github.com/xbcio/xflow/sdk/xflow"
	"github.com/xbcio/xflow/service/apiserver"
	"github.com/xbcio/xflow/service/control"
)

func TestParseServerConfigAgentFlags(t *testing.T) {
	cfg, err := parseServerConfig([]string{
		"-memory",
		"-diagnostic-snapshots",
		"-resume-callback-key-file", "/tmp/cb.key",
		"-public-base-url", "https://api.example.com",
	})
	if err != nil {
		t.Fatalf("parseServerConfig: %v", err)
	}
	if !cfg.diagnosticSnapshots {
		t.Error("diagnosticSnapshots = false, want true")
	}
	if cfg.resumeCallbackKeyFile != "/tmp/cb.key" {
		t.Errorf("resumeCallbackKeyFile = %q, want /tmp/cb.key", cfg.resumeCallbackKeyFile)
	}
	if cfg.publicBaseURL != "https://api.example.com" {
		t.Errorf("publicBaseURL = %q, want https://api.example.com", cfg.publicBaseURL)
	}
}

func TestLoadResumeCallbackKey(t *testing.T) {
	key, err := loadResumeCallbackKey("", "")
	if err != nil || key != nil {
		t.Fatalf("empty = (%v, %v), want (nil, nil)", key, err)
	}
	if _, err := loadResumeCallbackKey("too-short", ""); err == nil {
		t.Fatal("short env key = nil, want error")
	}

	dir := t.TempDir()
	loose := filepath.Join(dir, "loose.key")
	if err := os.WriteFile(loose, []byte("0123456789abcdef\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := loadResumeCallbackKey("", loose); err == nil {
		t.Fatal("0644 key file = nil, want mode error")
	}

	short := filepath.Join(dir, "short.key")
	if err := os.WriteFile(short, []byte("short\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadResumeCallbackKey("", short); err == nil {
		t.Fatal("short key file = nil, want length error")
	}

	valid := filepath.Join(dir, "valid.key")
	if err := os.WriteFile(valid, []byte("0123456789abcdef\n"), 0600); err != nil {
		t.Fatal(err)
	}
	got, err := loadResumeCallbackKey("", valid)
	if err != nil {
		t.Fatalf("valid file: %v", err)
	}
	if string(got) != "0123456789abcdef" {
		t.Fatalf("key = %q, want trimmed 0123456789abcdef", got)
	}

	got, err = loadResumeCallbackKey("  fedcba9876543210  ", valid)
	if err != nil {
		t.Fatalf("env override: %v", err)
	}
	if string(got) != "fedcba9876543210" {
		t.Fatalf("env key = %q, want fedcba9876543210", got)
	}
}

func TestLoadAuthTokenMappingsAllowedWorkflows(t *testing.T) {
	path := writeTokenFile(t, "tokens.json",
		`[{"token":"tok-agent","subject":"agent-1","namespace":"default","scopes":["execution.invoke"],"allowed_workflows":["wf-a","wf-b"]}]`,
		0600,
	)
	mappings, err := loadAuthTokenMappings(serverConfig{authTokensFile: path})
	if err != nil {
		t.Fatalf("loadAuthTokenMappings: %v", err)
	}
	if len(mappings) != 1 || len(mappings[0].AllowedWorkflows) != 2 || mappings[0].AllowedWorkflows[0] != "wf-a" {
		t.Fatalf("mappings = %+v, want AllowedWorkflows [wf-a wf-b]", mappings)
	}
}

func TestBuildServerOptionsReachesResumeCallbackKey(t *testing.T) {
	keyFile := filepath.Join(t.TempDir(), "callback.key")
	if err := os.WriteFile(keyFile, []byte("0123456789abcdef0123456789abcdef\n"), 0600); err != nil {
		t.Fatal(err)
	}
	tokenFile := writeTokenFile(t, "tokens.json",
		`[{"token":"tok-a","subject":"op","namespace":"default","scopes":["execution.invoke"]}]`,
		0600,
	)

	cfg, err := parseServerConfig([]string{
		"-mode", "dev", "-memory",
		"-auth-tokens-file", tokenFile,
		"-resume-callback-key-file", keyFile,
		"-public-base-url", "https://public.example",
		"-diagnostic-snapshots",
	})
	if err != nil {
		t.Fatalf("parseServerConfig: %v", err)
	}
	key, err := loadResumeCallbackKey("", cfg.resumeCallbackKeyFile)
	if err != nil {
		t.Fatalf("loadResumeCallbackKey: %v", err)
	}
	mappings, err := loadAuthTokenMappings(cfg)
	if err != nil {
		t.Fatalf("loadAuthTokenMappings: %v", err)
	}
	auth := apiserver.NewBearerPrincipalAuthMulti(mappings)
	deps := serverDeps{
		workflowAuth:          auth,
		principalAuth:         auth,
		audit:                 apiserver.NewInMemoryAuditSink(),
		registrationCodeStore: control.NewMemoryRegistrationCodeStore(),
		issuedIdentityStore:   control.NewMemoryIssuedIdentityStore(),
		resumeCallbackKey:     key,
	}
	srv, err := xflowsdk.NewServer(xflowsdk.ServerConfig{}, buildServerOptions(cfg, deps)...)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)

	resp, err := ts.Client().Post(ts.URL+"/v1/callbacks/resume/invalid.token", "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatalf("POST callback: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401 when resume callback key is configured", resp.StatusCode)
	}
}
