package main

import (
	"os"
	"path/filepath"
	"testing"
)

// authEnv isolates config and drops the credentials override so the
// per-profile default path logic is exercised.
func authEnv(t *testing.T) string {
	t.Helper()
	testEnv(t)
	t.Setenv("XFLOW_CREDENTIALS_FILE", "")
	return filepath.Dir(configPath())
}

func readToken(t *testing.T, path string) string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return string(raw)
}

func TestAuthLoginUsesPerProfileCredentials(t *testing.T) {
	dir := authEnv(t)
	if code, _, stderr := runCmd(t, "tok-a", "--profile", "a", "auth", "login", "--with-token"); code != exitOK {
		t.Fatalf("login a: code = %d, stderr = %s", code, stderr)
	}
	if code, _, stderr := runCmd(t, "tok-b", "--profile", "b", "auth", "login", "--with-token"); code != exitOK {
		t.Fatalf("login b: code = %d, stderr = %s", code, stderr)
	}
	pathA, pathB := filepath.Join(dir, "credentials-a"), filepath.Join(dir, "credentials-b")
	if got := readToken(t, pathA); got != "tok-a\n" {
		t.Fatalf("profile a token = %q", got)
	}
	if got := readToken(t, pathB); got != "tok-b\n" {
		t.Fatalf("profile b token = %q", got)
	}
	for _, p := range []string{pathA, pathB} {
		info, err := os.Stat(p)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != 0o600 {
			t.Fatalf("%s mode = %v, want 0600", p, info.Mode().Perm())
		}
	}
}

func TestAuthLoginDefaultProfileKeepsLegacyPath(t *testing.T) {
	dir := authEnv(t)
	if code, _, stderr := runCmd(t, "tok", "auth", "login", "--with-token"); code != exitOK {
		t.Fatalf("code = %d, stderr = %s", code, stderr)
	}
	if got := readToken(t, filepath.Join(dir, "credentials")); got != "tok\n" {
		t.Fatalf("token = %q", got)
	}
}

func TestAuthLoginRejectsTraversalProfile(t *testing.T) {
	dir := authEnv(t)
	code, _, stderr := runCmd(t, "tok", "--profile", "../evil", "auth", "login", "--with-token")
	if code != exitUsage {
		t.Fatalf("code = %d, stderr = %s", code, stderr)
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(dir), "credentials-..", "evil")); err == nil {
		t.Fatal("traversal path was written")
	}
	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		if e.Name() != "config.yaml" {
			t.Fatalf("unexpected file %s", e.Name())
		}
	}
}

func TestAuthLogoutWithoutTokenFileDeletesNothing(t *testing.T) {
	dir := authEnv(t)
	if code, _, stderr := runCmd(t, "tok-a", "--profile", "a", "auth", "login", "--with-token"); code != exitOK {
		t.Fatalf("login: code = %d, stderr = %s", code, stderr)
	}
	// Profile "default" has no token_file; the default-path file must survive.
	if err := os.WriteFile(filepath.Join(dir, "credentials"), []byte("keep\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	code, stdout, stderr := runCmd(t, "", "--profile", "other", "auth", "logout")
	if code != exitOK {
		t.Fatalf("code = %d, stderr = %s", code, stderr)
	}
	if mustJSON(t, stdout)["removed_file"] != false {
		t.Fatalf("stdout = %s", stdout)
	}
	readToken(t, filepath.Join(dir, "credentials"))
	readToken(t, filepath.Join(dir, "credentials-a"))
}

func TestAuthLogoutRemovesOwnFile(t *testing.T) {
	dir := authEnv(t)
	if code, _, stderr := runCmd(t, "tok-a", "--profile", "a", "auth", "login", "--with-token"); code != exitOK {
		t.Fatalf("login: code = %d, stderr = %s", code, stderr)
	}
	code, stdout, stderr := runCmd(t, "", "--profile", "a", "auth", "logout")
	if code != exitOK {
		t.Fatalf("code = %d, stderr = %s", code, stderr)
	}
	if mustJSON(t, stdout)["removed_file"] != true {
		t.Fatalf("stdout = %s", stdout)
	}
	if _, err := os.Stat(filepath.Join(dir, "credentials-a")); !os.IsNotExist(err) {
		t.Fatalf("file still present: %v", err)
	}
}

func TestAuthLogoutKeepsSharedTokenFile(t *testing.T) {
	dir := authEnv(t)
	shared := filepath.Join(dir, "shared-token")
	for _, name := range []string{"a", "b"} {
		code, _, stderr := runCmd(t, "tok", "--profile", name, "auth", "login", "--with-token", "--credentials-file", shared)
		if code != exitOK {
			t.Fatalf("login %s: code = %d, stderr = %s", name, code, stderr)
		}
	}
	code, stdout, stderr := runCmd(t, "", "--profile", "a", "auth", "logout")
	if code != exitOK {
		t.Fatalf("code = %d, stderr = %s", code, stderr)
	}
	if mustJSON(t, stdout)["removed_file"] != false {
		t.Fatalf("stdout = %s", stdout)
	}
	readToken(t, shared)
	// Profile a's token_file is cleared; b still references the file.
	_, out, _ := runCmd(t, "", "--profile", "b", "config", "get", "token_file")
	if mustJSON(t, out)["value"] != shared {
		t.Fatalf("profile b token_file = %s", out)
	}
	_, out, _ = runCmd(t, "", "--profile", "a", "config", "get", "token_file")
	if mustJSON(t, out)["value"] != "" {
		t.Fatalf("profile a token_file = %s", out)
	}
}
