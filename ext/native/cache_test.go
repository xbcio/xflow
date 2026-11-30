package native

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestMaterialize(t *testing.T) {
	dir := t.TempDir()
	bin := staticAMD64()
	h, _ := parseDigest(digestOf(bin))

	p1, err := materialize(dir, h, bin)
	if err != nil {
		t.Fatal(err)
	}
	if p1 != filepath.Join(dir, "native", h) {
		t.Fatalf("path = %s", p1)
	}
	info, err := os.Stat(p1)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o500 {
		t.Fatalf("mode = %v, want 0500", info.Mode().Perm())
	}

	// Idempotent: the second call reuses the file rather than replacing it.
	p2, err := materialize(dir, h, bin)
	if err != nil || p2 != p1 {
		t.Fatalf("second call: %v %s", err, p2)
	}
	info2, _ := os.Stat(p2)
	if !os.SameFile(info, info2) {
		t.Fatal("existing matching file was replaced")
	}

	// No temp files left behind.
	entries, _ := os.ReadDir(filepath.Join(dir, "native"))
	if len(entries) != 1 {
		t.Fatalf("cache dir has %d entries, want 1", len(entries))
	}
}

func TestMaterializeDigestMismatch(t *testing.T) {
	dir := t.TempDir()
	h, _ := parseDigest(digestOf([]byte("expected")))
	if _, err := materialize(dir, h, []byte("different")); !errors.Is(err, errDigestMismatch) {
		t.Fatalf("err = %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "native", h)); !os.IsNotExist(err) {
		t.Fatalf("mismatched artifact was installed: %v", err)
	}
}

func TestMaterializeReplacesTamperedFile(t *testing.T) {
	dir := t.TempDir()
	bin := staticAMD64()
	h, _ := parseDigest(digestOf(bin))
	p, err := materialize(dir, h, bin)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(p, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte("tampered"), 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := materialize(dir, h, bin); err != nil {
		t.Fatal(err)
	}
	got, _ := os.ReadFile(p)
	if string(got) != string(bin) {
		t.Fatal("tampered cache entry was reused")
	}
	if info, _ := os.Stat(p); info.Mode().Perm() != 0o500 {
		t.Fatalf("mode = %v", info.Mode().Perm())
	}
}

func TestParseDigest(t *testing.T) {
	good := digestOf([]byte("x"))
	if _, ok := parseDigest(good); !ok {
		t.Fatal("valid digest rejected")
	}
	for _, bad := range []string{"", "sha256:", "sha256:abc", "md5:" + good[7:], "sha256:" + good[7:70] + "G", "sha256:../" + good[7:68]} {
		if _, ok := parseDigest(bad); ok {
			t.Fatalf("accepted %q", bad)
		}
	}
}
