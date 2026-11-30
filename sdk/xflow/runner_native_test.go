package xflow

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"runtime"
	"strings"
	"testing"

	"github.com/xbcio/xflow/execution"
	"github.com/xbcio/xflow/ext/native"
	"github.com/xbcio/xflow/ext/native/sandbox"
	"github.com/xbcio/xflow/observability/metrics"
	"github.com/xbcio/xflow/service/protocol"
)

type fakeNativeSandbox struct{}

func (fakeNativeSandbox) Run(context.Context, sandbox.Spec) (sandbox.Result, error) {
	return sandbox.Result{}, nil
}

// stubNative replaces the sandbox seams for one test.
func stubNative(t *testing.T, selfCheck error) *sandbox.Config {
	t.Helper()
	var seen sandbox.Config
	prevCheck, prevNew, prevArch := nativeSelfCheck, nativeNewSandbox, nativeGOARCH
	nativeSelfCheck = func(_ context.Context, cfg sandbox.Config) error { seen = cfg; return selfCheck }
	nativeNewSandbox = func(sandbox.Config) (sandbox.Sandbox, error) { return fakeNativeSandbox{}, nil }
	t.Cleanup(func() { nativeSelfCheck, nativeNewSandbox, nativeGOARCH = prevCheck, prevNew, prevArch })
	return &seen
}

func nativeTestConfig(t *testing.T) NativeConfig {
	return NativeConfig{
		Enabled:    true,
		CgroupRoot: "/sys/fs/cgroup/xflow-native",
		CacheDir:   t.TempDir(),
	}
}

func nativeCap(caps []protocol.Capability) (protocol.Capability, int) {
	var found protocol.Capability
	n := 0
	for _, c := range caps {
		if c.NodeType == native.NodeType {
			found = c
			n++
		}
	}
	return found, n
}

func hasFeature(c protocol.Capability, f string) bool {
	for _, x := range c.Features {
		if x == f {
			return true
		}
	}
	return false
}

func descriptorTypes(t *testing.T, raw []byte) []string {
	t.Helper()
	if len(raw) == 0 {
		return nil
	}
	var out []string
	for _, d := range decodeRunnerDescriptorEnvelope(t, raw) {
		out = append(out, d.Type)
	}
	return out
}

func TestNativeEnabledSelfCheckPassAdvertisesCapabilityAndDescriptor(t *testing.T) {
	seen := stubNative(t, nil)
	nativeGOARCH = "arm64"
	reg := execution.NewRegistry()
	nc := nativeTestConfig(t)
	nc.RootFSMode = "dir"
	nc.RootFSPath = "/opt/rootfs"
	nc.CacheMaxBytes = 123
	nc.Ceilings.Pids = 7

	// A hand-declared xflow.native must be replaced, not duplicated.
	cfg, err := buildRunnerServiceConfig(RunnerConfig{
		ServerURL:    "http://server:8080",
		Capabilities: []string{"xflow.function", "xflow.native"},
		Native:       nc,
	}, WithRunnerNodeRegistry(reg))
	if err != nil {
		t.Fatal(err)
	}

	c, n := nativeCap(cfg.Capabilities)
	if n != 1 {
		t.Fatalf("xflow.native advertised %d times, want 1", n)
	}
	for _, f := range []string{"native.sandbox.v1", "arch.arm64", engineEntryFeature()} {
		if !hasFeature(c, f) {
			t.Errorf("features %v lack %q", c.Features, f)
		}
	}
	if !contains(descriptorTypes(t, cfg.DescriptorsJSON), native.NodeType) {
		t.Errorf("descriptors %v lack xflow.native", descriptorTypes(t, cfg.DescriptorsJSON))
	}
	if h, err := reg.Get("e", "n", native.NodeType, 1); err != nil || h == nil {
		t.Fatalf("handler not registered in the runner registry: %v", err)
	}
	if seen.CgroupRoot != nc.CgroupRoot || seen.RootFS != sandbox.RootFSDir || seen.RootFSPath != "/opt/rootfs" {
		t.Errorf("self-check config = %+v", *seen)
	}
}

func engineEntryFeature() string {
	c, _ := nativeCap(capabilitiesWithNative(nil, &nativeRuntime{}))
	if len(c.Features) == 0 {
		return ""
	}
	return c.Features[0]
}

func contains(s []string, v string) bool {
	for _, x := range s {
		if x == v {
			return true
		}
	}
	return false
}

func TestNativeArchFeatureFollowsGOARCH(t *testing.T) {
	stubNative(t, nil)
	nativeGOARCH = runtime.GOARCH
	cfg, err := buildRunnerServiceConfig(RunnerConfig{ServerURL: "http://s", Native: nativeTestConfig(t)},
		WithRunnerNodeRegistry(execution.NewRegistry()))
	if err != nil {
		t.Fatal(err)
	}
	c, _ := nativeCap(cfg.Capabilities)
	if !hasFeature(c, "arch."+runtime.GOARCH) {
		t.Fatalf("features %v lack arch.%s", c.Features, runtime.GOARCH)
	}
}

func TestNativeSelfCheckFailureAdvertisesNothingAndKeepsRunning(t *testing.T) {
	stubNative(t, errors.New("cgroup: not delegated"))
	reg := execution.NewRegistry()
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))

	cfg, err := buildRunnerServiceConfig(RunnerConfig{
		ServerURL:    "http://server:8080",
		Capabilities: []string{"xflow.function", "xflow.native"},
		Native:       nativeTestConfig(t),
	}, WithRunnerNodeRegistry(reg), WithRunnerLogger(logger))
	if err != nil {
		t.Fatalf("a failed self-check must not fail the runner: %v", err)
	}
	// The hand-declared entry stays as the caller wrote it; what matters is no
	// sandbox features and no handler/descriptor.
	if c, _ := nativeCap(cfg.Capabilities); hasFeature(c, "native.sandbox.v1") {
		t.Errorf("advertised sandbox feature after a failed self-check: %v", c.Features)
	}
	if contains(descriptorTypes(t, cfg.DescriptorsJSON), native.NodeType) {
		t.Error("descriptor advertised after a failed self-check")
	}
	if _, err := reg.Get("e", "n", native.NodeType, 1); err == nil {
		t.Error("handler registered after a failed self-check")
	}
	if !strings.Contains(logs.String(), "cgroup: not delegated") {
		t.Errorf("failure reason not logged: %s", logs.String())
	}
}

func TestNativeDisabledRegistersAndAdvertisesNothing(t *testing.T) {
	called := false
	prev := nativeSelfCheck
	nativeSelfCheck = func(context.Context, sandbox.Config) error { called = true; return nil }
	t.Cleanup(func() { nativeSelfCheck = prev })

	reg := execution.NewRegistry()
	cfg, err := buildRunnerServiceConfig(RunnerConfig{
		ServerURL: "http://server:8080",
		// Ignored when disabled, even if invalid.
		Native: NativeConfig{Sandbox: "gvisor"},
	}, WithRunnerNodeRegistry(reg))
	if err != nil {
		t.Fatal(err)
	}
	if called {
		t.Error("self-check ran although native is disabled")
	}
	if _, n := nativeCap(cfg.Capabilities); n != 0 {
		t.Error("xflow.native advertised although disabled")
	}
	if contains(descriptorTypes(t, cfg.DescriptorsJSON), native.NodeType) {
		t.Error("descriptor present although disabled")
	}
	if _, err := reg.Get("e", "n", native.NodeType, 1); err == nil {
		t.Error("handler registered although disabled")
	}
}

func TestNativeEnabledInvalidConfigFailsConstruction(t *testing.T) {
	stubNative(t, nil)
	bad := nativeTestConfig(t)
	bad.Sandbox = "gvisor"
	_, err := buildRunnerServiceConfig(RunnerConfig{ServerURL: "http://s", Native: bad})
	if err == nil || !strings.Contains(err.Error(), "native.sandbox") {
		t.Fatalf("err = %v, want a native.sandbox error", err)
	}
}

func TestNativeMetricsObserverIsWired(t *testing.T) {
	stubNative(t, nil)
	m := metrics.New()
	rt, err := setupNative(context.Background(), nativeTestConfig(t), m, nil)
	if err != nil || rt == nil {
		t.Fatalf("setupNative = %v, %v", rt, err)
	}
	if rt.opts.Observer == nil {
		t.Fatal("no observer although a metrics registry was configured")
	}
	if rt.opts.CacheMaxBytes != DefaultNativeCacheMaxBytes {
		t.Fatalf("CacheMaxBytes = %d, want default", rt.opts.CacheMaxBytes)
	}
	rt2, _ := setupNative(context.Background(), nativeTestConfig(t), nil, nil)
	if rt2.opts.Observer != nil {
		t.Fatal("observer set without metrics")
	}
}

func TestValidateNativeConfig(t *testing.T) {
	ok := NativeConfig{Enabled: true, CgroupRoot: "/c", CacheDir: "/d"}
	cases := []struct {
		name string
		mut  func(*NativeConfig)
		want string
	}{
		{"ok", func(*NativeConfig) {}, ""},
		{"disabled ignores rest", func(c *NativeConfig) { *c = NativeConfig{Sandbox: "x"} }, ""},
		{"sandbox", func(c *NativeConfig) { c.Sandbox = "gvisor" }, "native.sandbox"},
		{"no cgroup", func(c *NativeConfig) { c.CgroupRoot = "" }, "native.cgroup_root is required"},
		{"relative cgroup", func(c *NativeConfig) { c.CgroupRoot = "x/y" }, "absolute"},
		{"no cache", func(c *NativeConfig) { c.CacheDir = " " }, "native.cache_dir is required"},
		{"neg cache max", func(c *NativeConfig) { c.CacheMaxBytes = -1 }, "cache_max_bytes"},
		{"bad rootfs mode", func(c *NativeConfig) { c.RootFSMode = "chroot" }, "rootfs.mode"},
		{"dir without path", func(c *NativeConfig) { c.RootFSMode = "dir" }, "rootfs.path is required"},
		{"path without dir", func(c *NativeConfig) { c.RootFSPath = "/x" }, "only valid"},
		{"neg ceiling", func(c *NativeConfig) { c.Ceilings.Pids = -1 }, "ceilings"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := ok
			tc.mut(&c)
			err := ValidateNativeConfig(c)
			if tc.want == "" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
		})
	}
}
