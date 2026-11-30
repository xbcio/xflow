package native

import (
	"bytes"
	"context"
	"crypto/sha256"
	"debug/elf"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/xbcio/xflow/types"
)

// streamInput resolves the artifact only through ArtifactStream. The code
// resolver fails the test if used, proving the stream path does not touch it.
func (h *harness) streamInput(t *testing.T, content []byte, calls *int) *types.Input {
	t.Helper()
	in := h.input(nil)
	in.SetArtifactCodeResolver(func(context.Context, string) ([]byte, error) {
		t.Error("ArtifactCode used although a stream resolver is set")
		return nil, errors.New("unexpected")
	})
	in.SetArtifactStreamResolver(func(_ context.Context, _ string, w io.Writer) error {
		if calls != nil {
			*calls++
		}
		// Write in small pieces, like a real network stream.
		for r := bytes.NewReader(content); r.Len() > 0; {
			if _, err := io.CopyN(w, r, 4096); err != nil && err != io.EOF {
				return err
			}
		}
		return nil
	})
	return in
}

func TestExecuteStreamInstallsAndRuns(t *testing.T) {
	h := newHarness(t, staticAMD64(), Ceilings{}, okReply(t, map[string]any{"ok": true}))
	calls := 0
	if _, err := h.node.Execute(context.Background(), h.streamInput(t, h.bin, &calls)); err != nil {
		t.Fatal(err)
	}
	hexd, _ := parseDigest(digestOf(h.bin))
	p := filepath.Join(h.node.opts.CacheDir, "native", hexd)
	info, err := os.Stat(p)
	if err != nil || info.Mode().Perm() != 0o500 {
		t.Fatalf("installed file: %v %v", info, err)
	}
	entries, _ := os.ReadDir(filepath.Join(h.node.opts.CacheDir, "native"))
	if len(entries) != 1 {
		t.Fatalf("cache dir has %d entries", len(entries))
	}

	// Second execution: authorization probe only, no second install.
	before := calls
	if _, err := h.node.Execute(context.Background(), h.streamInput(t, h.bin, &calls)); err != nil {
		t.Fatal(err)
	}
	if calls-before != 1 {
		t.Fatalf("second run made %d stream calls, want 1 (probe only)", calls-before)
	}
	info2, _ := os.Stat(p)
	if !os.SameFile(info, info2) {
		t.Fatal("verified cache file was replaced")
	}
}

func TestExecuteStreamDigestMismatchInstallsNothing(t *testing.T) {
	h := newHarness(t, staticAMD64(), Ceilings{}, okReply(t, map[string]any{}))
	tampered := append([]byte(nil), h.bin...)
	tampered[len(tampered)-1] ^= 0xff
	_, err := h.node.Execute(context.Background(), h.streamInput(t, tampered, nil))
	classified(t, err, codeArtifactInvalid, true)

	entries, _ := os.ReadDir(filepath.Join(h.node.opts.CacheDir, "native"))
	if len(entries) != 0 {
		t.Fatalf("cache dir not empty after a digest mismatch: %v", entries)
	}
}

func TestExecuteStreamRejectsNonELFAndWrongArch(t *testing.T) {
	notELF := []byte("#!/bin/sh\necho hi\n")
	h := newHarness(t, notELF, Ceilings{}, okReply(t, map[string]any{}))
	_, err := h.node.Execute(context.Background(), h.streamInput(t, notELF, nil))
	classified(t, err, codeArtifactInvalid, true)

	arm := buildELF(elf.EM_AARCH64, elf.ET_EXEC, "")
	h2 := newHarness(t, arm, Ceilings{}, okReply(t, map[string]any{}))
	_, err = h2.node.Execute(context.Background(), h2.streamInput(t, arm, nil))
	classified(t, err, codeArtifactInvalid, true)

	for _, h := range []*harness{h, h2} {
		entries, _ := os.ReadDir(filepath.Join(h.node.opts.CacheDir, "native"))
		if len(entries) != 0 {
			t.Fatalf("invalid artifact left files: %v", entries)
		}
	}
}

func TestExecuteStreamFetchErrorIsTransient(t *testing.T) {
	h := newHarness(t, staticAMD64(), Ceilings{}, okReply(t, map[string]any{}))
	in := h.input(nil)
	in.SetArtifactStreamResolver(func(context.Context, string, io.Writer) error { return errors.New("boom") })
	_, err := h.node.Execute(context.Background(), in)
	classified(t, err, codeArtifactFetch, false)

	// A failure after the probe, mid-install.
	n := 0
	in = h.input(nil)
	in.SetArtifactStreamResolver(func(_ context.Context, _ string, w io.Writer) error {
		n++
		if n == 1 {
			_, err := w.Write([]byte{1})
			return err
		}
		_, _ = w.Write(h.bin[:10])
		return errors.New("connection reset")
	})
	_, err = h.node.Execute(context.Background(), in)
	classified(t, err, codeArtifactFetch, false)
	entries, _ := os.ReadDir(filepath.Join(h.node.opts.CacheDir, "native"))
	if len(entries) != 0 {
		t.Fatalf("partial download left files: %v", entries)
	}
}

// A cached file that was tampered with after install is not trusted: the stamp
// changes, the file is re-hashed and replaced from the stream.
func TestExecuteStreamReplacesTamperedCacheFile(t *testing.T) {
	h := newHarness(t, staticAMD64(), Ceilings{}, okReply(t, map[string]any{}))
	if _, err := h.node.Execute(context.Background(), h.streamInput(t, h.bin, nil)); err != nil {
		t.Fatal(err)
	}
	hexd, _ := parseDigest(digestOf(h.bin))
	p := filepath.Join(h.node.opts.CacheDir, "native", hexd)
	if err := os.Chmod(p, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte("evil, and a different length"), 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := h.node.Execute(context.Background(), h.streamInput(t, h.bin, nil)); err != nil {
		t.Fatal(err)
	}
	got, _ := os.ReadFile(p)
	if sum := sha256.Sum256(got); hex.EncodeToString(sum[:]) != hexd {
		t.Fatal("tampered cache file was not replaced")
	}
}

// The streaming install must not hold the binary in memory: a 48 MiB binary is
// installed with heap growth far below its size.
func TestMaterializeStreamHeapBounded(t *testing.T) {
	if testing.Short() {
		t.Skip("allocates a large buffer")
	}
	const size = 48 << 20
	bin := buildELF(elf.EM_X86_64, elf.ET_EXEC, "")
	bin = append(bin, make([]byte, size)...)
	hexd, _ := parseDigest(digestOf(bin))
	dir := t.TempDir()

	var base runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&base)
	peak := uint64(0)
	_, err := materializeStream(dir, hexd, func(w io.Writer) error {
		for off := 0; off < len(bin); off += 64 << 10 {
			end := min(off+64<<10, len(bin))
			if _, err := w.Write(bin[off:end]); err != nil {
				return err
			}
			if off%(8<<20) == 0 {
				var m runtime.MemStats
				runtime.ReadMemStats(&m)
				if m.HeapAlloc > peak {
					peak = m.HeapAlloc
				}
			}
		}
		return nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if growth := int64(peak) - int64(base.HeapAlloc); growth > 16<<20 {
		t.Fatalf("heap grew by %d bytes while installing a %d byte binary", growth, len(bin))
	}
}

func TestValidateELFHeader(t *testing.T) {
	good := buildELF(elf.EM_X86_64, elf.ET_DYN, "/lib64/ld-linux-x86-64.so.2", "libc.so.6")
	if err := ValidateELFHeader(good[:64]); err != nil {
		t.Fatalf("good header: %v", err)
	}
	cases := map[string][]byte{
		"empty":     nil,
		"script":    []byte("#!/bin/sh\necho hi\n and padding to be long enough"),
		"wrong cpu": buildELF(elf.EM_ARM, elf.ET_EXEC, ""),
		"object":    buildELF(elf.EM_X86_64, elf.ET_REL, ""),
		"truncated": good[:10],
	}
	for name, b := range cases {
		if err := ValidateELFHeader(b); !errors.Is(err, ErrInvalidELF) {
			t.Errorf("%s: err = %v, want ErrInvalidELF", name, err)
		}
	}
}
