package native

import (
	"debug/elf"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"testing"
)

func TestValidateELFSynthetic(t *testing.T) {
	cases := []struct {
		name   string
		image  []byte
		arch   string
		interp string
		needed []string
	}{
		{"amd64 static", buildELF(elf.EM_X86_64, elf.ET_EXEC, ""), "amd64", "", nil},
		{"arm64 static pie", buildELF(elf.EM_AARCH64, elf.ET_DYN, ""), "arm64", "", nil},
		{"amd64 dynamic", buildELF(elf.EM_X86_64, elf.ET_DYN, "/lib64/ld-linux-x86-64.so.2", "libc.so.6", "libm.so.6"),
			"amd64", "/lib64/ld-linux-x86-64.so.2", []string{"libc.so.6", "libm.so.6"}},
		{"arm64 dynamic", buildELF(elf.EM_AARCH64, elf.ET_DYN, "/lib/ld-linux-aarch64.so.1", "libc.so.6"),
			"arm64", "/lib/ld-linux-aarch64.so.1", []string{"libc.so.6"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			info, err := ValidateELF(tc.image)
			if err != nil {
				t.Fatal(err)
			}
			if info.Arch != tc.arch || info.Interp != tc.interp || !reflect.DeepEqual(info.Needed, tc.needed) {
				t.Fatalf("got %+v", info)
			}
		})
	}
}

func TestValidateELFRejects(t *testing.T) {
	cases := map[string][]byte{
		"empty":       nil,
		"short":       []byte("\x7fEL"),
		"not elf":     []byte("#!/bin/sh\necho hi\n"),
		"relocatable": buildELF(elf.EM_X86_64, elf.ET_REL, ""),
		"core":        buildELF(elf.EM_X86_64, elf.ET_CORE, ""),
		"i386":        buildELF(elf.EM_386, elf.ET_EXEC, ""),
		"riscv":       buildELF(elf.EM_RISCV, elf.ET_EXEC, ""),
	}
	for name, b := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := ValidateELF(b); !errors.Is(err, ErrInvalidELF) {
				t.Fatalf("err = %v, want ErrInvalidELF", err)
			}
		})
	}
	// Truncated header must not panic.
	good := staticAMD64()
	if _, err := ValidateELF(good[:40]); !errors.Is(err, ErrInvalidELF) {
		t.Fatalf("truncated: %v", err)
	}
}

// TestValidateELFGoBuilt validates real toolchain output for both
// architectures. Cross-built dynamic Go binaries need cgo, so only static ones
// are generated here; dynamic images are covered synthetically above.
func TestValidateELFGoBuilt(t *testing.T) {
	goBin, err := exec.LookPath("go")
	if err != nil {
		t.Skipf("go toolchain unavailable: %v", err)
	}
	dir := t.TempDir()
	src := filepath.Join(dir, "main.go")
	if err := os.WriteFile(src, []byte("package main\nfunc main() {}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module fixture\ngo 1.20\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, arch := range []string{"amd64", "arm64"} {
		t.Run(arch, func(t *testing.T) {
			out := filepath.Join(dir, "fixture-"+arch)
			cmd := exec.Command(goBin, "build", "-o", out, ".")
			cmd.Dir = dir
			cmd.Env = append(os.Environ(), "GOOS=linux", "GOARCH="+arch, "CGO_ENABLED=0", "GOFLAGS=-mod=mod")
			if msg, err := cmd.CombinedOutput(); err != nil {
				t.Skipf("cannot cross-build linux/%s: %v\n%s", arch, err, msg)
			}
			b, err := os.ReadFile(out)
			if err != nil {
				t.Fatal(err)
			}
			info, err := ValidateELF(b)
			if err != nil {
				t.Fatal(err)
			}
			if info.Arch != arch || info.Interp != "" || len(info.Needed) != 0 {
				t.Fatalf("got %+v", info)
			}
		})
	}
}
