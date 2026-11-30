//go:build linux && native_sandbox

package sandbox

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// guestBin is the host path of the compiled testdata/guest program (0500).
var guestBin string

func init() {
	setupIntegration = func() func() {
		// XFLOW_NATIVE_GUEST points at a prebuilt guest, for hosts (or
		// containers) without a Go toolchain.
		if p := os.Getenv("XFLOW_NATIVE_GUEST"); p != "" {
			guestBin = p
			return func() {}
		}
		dir, err := os.MkdirTemp("", "sandbox-guest-")
		if err != nil {
			panic(err)
		}
		guestBin = filepath.Join(dir, "guest")
		cmd := exec.Command("go", "build", "-o", guestBin, "./testdata/guest")
		cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
		if out, err := cmd.CombinedOutput(); err != nil {
			panic(fmt.Sprintf("build guest: %v\n%s", err, out))
		}
		_ = os.Chmod(guestBin, 0o500)
		return func() { os.RemoveAll(dir) }
	}
}

func testConfig(t *testing.T) Config {
	t.Helper()
	root := os.Getenv("XFLOW_NATIVE_CGROUP_ROOT")
	if root == "" {
		t.Skip("XFLOW_NATIVE_CGROUP_ROOT not set: needs a delegated cgroup v2 directory")
	}
	cfg := Config{CgroupRoot: root, RootFS: RootFSNone}
	if err := SelfCheck(context.Background(), cfg); err != nil {
		t.Skipf("sandbox self-check failed on this host: %v", err)
	}
	return cfg
}

var defaultLimits = Limits{CPU: 1, MemoryBytes: 256 << 20, Pids: 64, TmpBytes: 1 << 20, OpenFiles: 256}

func runGuest(t *testing.T, cfg Config, l Limits, timeout time.Duration, args ...string) (Result, string, string, error) {
	t.Helper()
	sb, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	var out, errb bytes.Buffer
	res, err := sb.Run(ctx, Spec{
		BinaryPath: guestBin, Args: args, Env: []string{"FOO=bar"},
		Limits: l, Stdout: &out, Stderr: &errb,
	})
	return res, out.String(), errb.String(), err
}

func mustRun(t *testing.T, cfg Config, args ...string) (Result, string) {
	t.Helper()
	res, out, _, err := runGuest(t, cfg, defaultLimits, 30*time.Second, args...)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	return res, out
}

func TestNormalExit(t *testing.T) {
	cfg := testConfig(t)
	sb, _ := New(cfg)
	var out, errb bytes.Buffer
	res, err := sb.Run(context.Background(), Spec{
		BinaryPath: guestBin, Args: []string{"echo", "a", "b"}, Env: []string{"FOO=bar"},
		Limits: defaultLimits, Stdout: &out, Stderr: &errb,
	})
	if err != nil || res.ExitCode != 0 || res.Signal != "" {
		t.Fatalf("res=%+v err=%v", res, err)
	}
	if out.String() != "hello a b\n" || errb.String() != "to-stderr\n" {
		t.Fatalf("stdout=%q stderr=%q", out.String(), errb.String())
	}
	if res.CPUUsage <= 0 || res.MemoryPeak <= 0 {
		t.Logf("usage not reported (kernel without memory.peak?): %+v", res)
	}
}

func TestStdinAndEnv(t *testing.T) {
	cfg := testConfig(t)
	sb, _ := New(cfg)
	var out bytes.Buffer
	_, err := sb.Run(context.Background(), Spec{
		BinaryPath: guestBin, Args: []string{"stdin"}, Limits: defaultLimits,
		Stdin: strings.NewReader("payload"), Stdout: &out,
	})
	if err != nil || out.String() != "got:payload\n" {
		t.Fatalf("out=%q err=%v", out.String(), err)
	}
	_, env := mustRun(t, cfg, "env")
	if strings.TrimSpace(env) != "FOO=bar" {
		t.Fatalf("environment leaked or missing: %q", env)
	}
}

func TestNonzeroExit(t *testing.T) {
	cfg := testConfig(t)
	res, _ := mustRun(t, cfg, "exit", "7")
	if res.ExitCode != 7 || res.ExecFailed || res.OOMKilled {
		t.Fatalf("res=%+v", res)
	}
}

func TestIsolationInfo(t *testing.T) {
	cfg := testConfig(t)
	l := defaultLimits
	l.OpenFiles = 100
	l.TmpBytes = 2 << 20
	res, out, _, err := runGuest(t, cfg, l, 30*time.Second, "info")
	if err != nil || res.ExitCode != 0 {
		t.Fatalf("res=%+v err=%v out=%s", res, err, out)
	}
	for _, want := range []string{
		"pid 1 ", "uid 0", "args0 /app/bin", "CapEff: 0000000000000000",
		"CapBnd: 0000000000000000", "NoNewPrivs: 1", "Seccomp: 2", "nofile 100",
		"tmpbytes 2097152", "hostname xflow-native",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("info missing %q:\n%s", want, out)
		}
	}
}

func TestTimeoutKillsWholeTree(t *testing.T) {
	cfg := testConfig(t)
	start := time.Now()
	res, _, _, err := runGuest(t, cfg, defaultLimits, 2*time.Second, "sleeptree")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err=%v res=%+v", err, res)
	}
	if res.Signal != "SIGKILL" {
		t.Errorf("signal=%q", res.Signal)
	}
	if d := time.Since(start); d > 10*time.Second {
		t.Errorf("kill took %v", d)
	}
	// The leaf cgroup must be gone, which only happens once every task died.
	ents, _ := os.ReadDir(cfg.CgroupRoot)
	for _, e := range ents {
		if strings.HasPrefix(e.Name(), "run-") {
			t.Errorf("leftover cgroup %s", e.Name())
		}
	}
}

func TestMemoryBombOOMKilled(t *testing.T) {
	cfg := testConfig(t)
	l := defaultLimits
	l.MemoryBytes = 64 << 20
	res, _, _, err := runGuest(t, cfg, l, 30*time.Second, "membomb")
	if err != nil {
		t.Fatal(err)
	}
	if !res.OOMKilled || res.Signal != "SIGKILL" {
		t.Fatalf("res=%+v", res)
	}
}

func TestForkBombBoundedByPids(t *testing.T) {
	cfg := testConfig(t)
	l := defaultLimits
	l.Pids = 16
	res, out, _, err := runGuest(t, cfg, l, 30*time.Second, "forkbomb")
	if err != nil || res.ExitCode != 0 {
		t.Fatalf("res=%+v err=%v out=%s", res, err, out)
	}
	var n int
	if _, err := fmt.Sscanf(out, "spawned %d", &n); err != nil || n < 1 || n >= 16 {
		t.Fatalf("spawned=%d (want 1..15) out=%q", n, out)
	}
}

func TestReadOnlyBinaryAndRoot(t *testing.T) {
	cfg := testConfig(t)
	_, out := mustRun(t, cfg, "writebin")
	if !strings.Contains(out, "write /app/bin: error") {
		t.Errorf("/app/bin writable:\n%s", out)
	}
	if !strings.Contains(out, "create /newfile: error") {
		t.Errorf("root writable:\n%s", out)
	}
	if !strings.Contains(out, "create /tmp/ok: ok") {
		t.Errorf("/tmp not writable:\n%s", out)
	}
}

func TestNoNetworkBeyondLoopback(t *testing.T) {
	cfg := testConfig(t)
	_, out := mustRun(t, cfg, "net")
	if !strings.Contains(out, "external dial: error") {
		t.Errorf("external network reachable:\n%s", out)
	}
	if !strings.Contains(out, "loopback dial: ok") {
		t.Errorf("loopback unusable:\n%s", out)
	}
	if !strings.Contains(out, "interfaces: lo\n") {
		t.Errorf("unexpected interfaces:\n%s", out)
	}
}

func TestHostFilesInvisibleWithRootFSNone(t *testing.T) {
	cfg := testConfig(t)
	_, out := mustRun(t, cfg, "passwd")
	if !strings.Contains(out, "passwd: error") || !strings.Contains(out, "home: error") {
		t.Fatalf("host files visible:\n%s", out)
	}
}

func TestPtraceDenied(t *testing.T) {
	cfg := testConfig(t)
	res, out := mustRun(t, cfg, "ptrace")
	if res.Signal != "SIGSYS" || strings.Contains(out, "ptrace returned") {
		t.Fatalf("res=%+v out=%q", res, out)
	}
}

func TestMissingBinaryExecFailed(t *testing.T) {
	cfg := testConfig(t)
	bad := filepath.Join(t.TempDir(), "notelf")
	if err := os.WriteFile(bad, []byte("not an executable"), 0o500); err != nil {
		t.Fatal(err)
	}
	sb, _ := New(cfg)
	res, err := sb.Run(context.Background(), Spec{BinaryPath: bad, Limits: defaultLimits})
	if err != nil {
		t.Fatalf("err=%v", err)
	}
	if !res.ExecFailed || res.ExitCode != exitExecFailed {
		t.Fatalf("res=%+v", res)
	}
}

func TestRootFSHostLibsMounts(t *testing.T) {
	cfg := testConfig(t)
	cfg.RootFS = RootFSHostLibs
	if err := SelfCheck(context.Background(), cfg); err != nil {
		t.Skipf("host-libs self-check: %v", err)
	}
	_, out := mustRun(t, cfg, "passwd")
	if !strings.Contains(out, "passwd: error") {
		t.Fatalf("/etc/passwd leaked through host-libs:\n%s", out)
	}
}

func TestUnavailableWhenCgroupRootMissing(t *testing.T) {
	cfg := Config{CgroupRoot: filepath.Join(t.TempDir(), "nope"), RootFS: RootFSNone}
	sb, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	_, err = sb.Run(context.Background(), Spec{BinaryPath: "/bin/sh"})
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("err=%v", err)
	}
}
