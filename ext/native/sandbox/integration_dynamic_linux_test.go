//go:build linux && native_sandbox

package sandbox

import (
	"bytes"
	"context"
	"debug/elf"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

var (
	cguestOnce sync.Once
	cguestPath string
	cguestErr  error
)

// dynamicGuest returns a dynamically linked C guest (PT_INTERP set). It uses
// the prebuilt XFLOW_NATIVE_CGUEST if set, else compiles testdata/cguest with
// the first C compiler found, and skips only when none exists.
func dynamicGuest(t *testing.T) string {
	t.Helper()
	cguestOnce.Do(func() {
		if p := os.Getenv("XFLOW_NATIVE_CGUEST"); p != "" {
			cguestPath = p
		} else {
			var cc string
			for _, c := range []string{"gcc", "cc", "clang"} {
				if p, err := exec.LookPath(c); err == nil {
					cc = p
					break
				}
			}
			if cc == "" {
				return // cguestPath stays empty -> skip
			}
			dir, err := os.MkdirTemp("", "sandbox-cguest-")
			if err != nil {
				cguestErr = err
				return
			}
			cguestPath = filepath.Join(dir, "cguest")
			if out, err := exec.Command(cc, "-O1", "-o", cguestPath, "testdata/cguest/main.c").CombinedOutput(); err != nil {
				cguestErr = fmt.Errorf("compile cguest: %v\n%s", err, out)
				return
			}
			_ = os.Chmod(cguestPath, 0o500)
		}
		f, err := elf.Open(cguestPath)
		if err != nil {
			cguestErr = err
			return
		}
		defer f.Close()
		if interpOf(f) == "" {
			cguestErr = fmt.Errorf("%s is not dynamically linked", cguestPath)
		}
	})
	if cguestErr != nil {
		t.Fatal(cguestErr)
	}
	if cguestPath == "" {
		t.Skip("no C compiler (gcc/cc/clang) and XFLOW_NATIVE_CGUEST not set")
	}
	return cguestPath
}

func interpOf(f *elf.File) string {
	for _, p := range f.Progs {
		if p.Type == elf.PT_INTERP {
			b, _ := io.ReadAll(p.Open())
			return strings.TrimRight(string(b), "\x00")
		}
	}
	return ""
}

// buildLibDir populates a fresh dir with the guest's loader and shared
// libraries at their original absolute paths (found via PT_INTERP and ldd).
// With omitLibc, libc is left out; the loader is also left out when it is
// libc itself (musl).
func buildLibDir(t *testing.T, guest string, omitLibc bool) string {
	t.Helper()
	f, err := elf.Open(guest)
	if err != nil {
		t.Fatal(err)
	}
	interp := interpOf(f)
	f.Close()
	out, err := exec.Command("ldd", guest).CombinedOutput()
	if err != nil {
		t.Skipf("ldd unavailable or failed: %v\n%s", err, out)
	}
	libs := map[string]bool{} // absolute path -> is libc
	for _, line := range strings.Split(string(out), "\n") {
		fields := strings.Fields(line)
		var path string
		for i, fl := range fields {
			if fl == "=>" && i+1 < len(fields) && strings.HasPrefix(fields[i+1], "/") {
				path = fields[i+1]
			}
		}
		if path == "" && len(fields) > 0 && strings.HasPrefix(fields[0], "/") {
			path = fields[0]
		}
		if path != "" {
			base := filepath.Base(path)
			libs[path] = strings.HasPrefix(base, "libc.") || strings.Contains(base, "musl")
		}
	}
	if _, ok := libs[interp]; !ok {
		libs[interp] = false
	}
	interpIsLibc := libs[interp]
	// The bootstrap runs as an unprivileged mapped uid, so every directory on
	// the way to the rootfs must be traversable (t.TempDir's parent is 0700).
	dir, err := os.MkdirTemp("", "sandbox-rootfs-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	for p, isLibc := range libs {
		if omitLibc && (isLibc || (p == interp && interpIsLibc)) {
			continue
		}
		data, err := os.ReadFile(p) // follows symlinks
		if err != nil {
			t.Fatal(err)
		}
		dst := filepath.Join(dir, p)
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(dst, data, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func runDynamic(t *testing.T, cfg Config, guest string) (Result, string, string, error) {
	t.Helper()
	sb, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var out, errb bytes.Buffer
	res, err := sb.Run(ctx, Spec{
		BinaryPath: guest, Limits: defaultLimits,
		Stdin: strings.NewReader("payload"), Stdout: &out, Stderr: &errb,
	})
	if ctx.Err() != nil {
		t.Fatalf("dynamic guest hung until timeout: res=%+v err=%v", res, err)
	}
	return res, out.String(), errb.String(), err
}

func requireCleanFailure(t *testing.T, res Result, out, errs string, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("Run returned infrastructure error %v (want clean guest failure)", err)
	}
	if !res.ExecFailed && res.ExitCode == 0 {
		t.Fatalf("guest succeeded without its libs: res=%+v out=%q", res, out)
	}
	if strings.Contains(out, "dyn:") {
		t.Fatalf("guest produced output without its libs: %q", out)
	}
	t.Logf("clean failure: res=%+v stderr=%q", res, errs)
}

func TestDynamicGuestHostLibs(t *testing.T) {
	cfg := testConfig(t)
	guest := dynamicGuest(t)
	cfg.RootFS = RootFSHostLibs
	if err := SelfCheck(context.Background(), cfg); err != nil {
		t.Skipf("host-libs self-check: %v", err)
	}
	res, out, errs, err := runDynamic(t, cfg, guest)
	if err != nil || res.ExitCode != 0 || res.ExecFailed || out != "dyn:payload\n" {
		t.Fatalf("res=%+v err=%v out=%q stderr=%q", res, err, out, errs)
	}
}

func TestDynamicGuestRootFSDir(t *testing.T) {
	cfg := testConfig(t)
	guest := dynamicGuest(t)
	cfg.RootFS = RootFSDir
	cfg.RootFSPath = buildLibDir(t, guest, false)
	res, out, errs, err := runDynamic(t, cfg, guest)
	if err != nil || res.ExitCode != 0 || res.ExecFailed || out != "dyn:payload\n" {
		t.Fatalf("res=%+v err=%v out=%q stderr=%q", res, err, out, errs)
	}
}

func TestDynamicGuestRootFSDirMissingLibc(t *testing.T) {
	cfg := testConfig(t)
	guest := dynamicGuest(t)
	cfg.RootFS = RootFSDir
	cfg.RootFSPath = buildLibDir(t, guest, true)
	res, out, errs, err := runDynamic(t, cfg, guest)
	requireCleanFailure(t, res, out, errs, err)
}

func TestDynamicGuestRootFSNone(t *testing.T) {
	cfg := testConfig(t)
	guest := dynamicGuest(t)
	cfg.RootFS = RootFSNone
	res, out, errs, err := runDynamic(t, cfg, guest)
	requireCleanFailure(t, res, out, errs, err)
}
