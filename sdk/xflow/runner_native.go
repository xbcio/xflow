package xflow

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/xbcio/xflow/ext/native"
	"github.com/xbcio/xflow/ext/native/sandbox"
	"github.com/xbcio/xflow/node/registry"
	"github.com/xbcio/xflow/observability/metrics"
	"github.com/xbcio/xflow/service/protocol"
	"github.com/xbcio/xflow/types"
)

// Defaults for NativeConfig fields left at zero.
const (
	// DefaultNativeCacheMaxBytes caps CacheDir/native when CacheMaxBytes is 0.
	DefaultNativeCacheMaxBytes int64 = 4 << 30

	// NativeSandboxNS is the only sandbox backend in P1: namespaces, seccomp
	// and a cgroup v2 leaf.
	NativeSandboxNS = "ns"
)

// NativeConfig enables the xflow.native node on a runner. The zero value is
// disabled: nothing is registered or advertised.
//
// When Enabled, NewRunner runs the sandbox self-check. Only if it passes does
// the runner register the handler and advertise xflow.native with the features
// native.sandbox.v1 and arch.<GOARCH>. A failed check is logged and the runner
// starts without the capability.
//
// A host that sets Enabled must call sandbox.Init() first thing in main (the
// sandbox re-executes the host binary as its bootstrap child).
type NativeConfig struct {
	Enabled bool

	// Sandbox selects the isolation backend. Empty and "ns" mean the namespace
	// sandbox; anything else is rejected.
	Sandbox string

	// CgroupRoot is a delegated, writable cgroup v2 directory. Required.
	CgroupRoot string

	// CacheDir is the runner-local directory for binaries (CacheDir/native/<hex>).
	// Required, absolute.
	CacheDir string

	// CacheMaxBytes caps CacheDir/native; least recently used binaries not in
	// use are evicted. Zero uses DefaultNativeCacheMaxBytes. It is independent
	// of ArtifactCacheMaxBytes.
	CacheMaxBytes int64

	// RootFSMode is "host-libs" (default), "dir" or "none". RootFSPath is
	// required, absolute, and only valid for "dir".
	RootFSMode string
	RootFSPath string

	// Ceilings are the upper bounds a node may request. Zero fields use the
	// built-in defaults of ext/native.
	Ceilings NativeCeilings
}

// NativeCeilings bound one invocation. Requests above them are rejected, not
// clamped.
type NativeCeilings struct {
	CPU            float64
	MemoryBytes    int64
	Pids           int64
	TmpBytes       int64
	OpenFiles      uint64
	Timeout        time.Duration
	MaxOutputBytes int64
}

// ValidateNativeConfig checks cfg strictly. A disabled config is always valid:
// its other fields are ignored.
func ValidateNativeConfig(cfg NativeConfig) error {
	if !cfg.Enabled {
		return nil
	}
	switch cfg.Sandbox {
	case "", NativeSandboxNS:
	default:
		return fmt.Errorf("native.sandbox %q is not supported; only %q is available", cfg.Sandbox, NativeSandboxNS)
	}
	if err := requireAbsPath("native.cgroup_root", cfg.CgroupRoot); err != nil {
		return err
	}
	if err := requireAbsPath("native.cache_dir", cfg.CacheDir); err != nil {
		return err
	}
	if cfg.CacheMaxBytes < 0 {
		return fmt.Errorf("native.cache_max_bytes must not be negative: %d", cfg.CacheMaxBytes)
	}
	switch sandbox.RootFSMode(cfg.RootFSMode) {
	case "", sandbox.RootFSHostLibs, sandbox.RootFSNone:
		if cfg.RootFSPath != "" {
			return fmt.Errorf("native.rootfs.path is only valid with mode %q, got mode %q", sandbox.RootFSDir, orDefault(cfg.RootFSMode, string(sandbox.RootFSHostLibs)))
		}
	case sandbox.RootFSDir:
		if err := requireAbsPath("native.rootfs.path", cfg.RootFSPath); err != nil {
			return err
		}
	default:
		return fmt.Errorf("native.rootfs.mode %q is not valid; use host-libs, dir or none", cfg.RootFSMode)
	}
	c := cfg.Ceilings
	if c.CPU < 0 || c.MemoryBytes < 0 || c.Pids < 0 || c.TmpBytes < 0 || c.Timeout < 0 || c.MaxOutputBytes < 0 {
		return errors.New("native.ceilings values must not be negative")
	}
	return nil
}

func requireAbsPath(name, p string) error {
	if strings.TrimSpace(p) == "" {
		return fmt.Errorf("%s is required when native is enabled", name)
	}
	if !filepath.IsAbs(p) {
		return fmt.Errorf("%s must be an absolute path: %q", name, p)
	}
	return nil
}

func orDefault(v, d string) string {
	if v == "" {
		return d
	}
	return v
}

// Test seams. Production always points at the sandbox package.
var (
	nativeSelfCheck  = sandbox.SelfCheck
	nativeNewSandbox = func(cfg sandbox.Config) (sandbox.Sandbox, error) { return sandbox.New(cfg) }
	nativeGOARCH     = runtime.GOARCH
)

// nativeRuntime is a runner's native node, built only after the self-check
// passed.
type nativeRuntime struct {
	opts native.Options
}

// setupNative validates cfg and, when enabled, runs the self-check. It returns
// (nil, nil) when disabled or when the self-check fails: the failure is logged
// and the runner continues without the capability. A malformed config is an
// error.
func setupNative(ctx context.Context, cfg NativeConfig, m *metrics.Metrics, logger *slog.Logger) (*nativeRuntime, error) {
	if !cfg.Enabled {
		return nil, nil
	}
	if err := ValidateNativeConfig(cfg); err != nil {
		return nil, fmt.Errorf("xflow: RunnerConfig.Native: %w", err)
	}
	if logger == nil {
		logger = slog.Default()
	}
	sbCfg := sandbox.Config{
		CgroupRoot: cfg.CgroupRoot,
		RootFS:     sandbox.RootFSMode(cfg.RootFSMode),
		RootFSPath: cfg.RootFSPath,
	}
	if err := nativeSelfCheck(ctx, sbCfg); err != nil {
		logger.Warn("xflow.native disabled: sandbox self-check failed; the runner will not advertise the capability",
			"err", err, "cgroup_root", cfg.CgroupRoot)
		return nil, nil
	}
	sb, err := nativeNewSandbox(sbCfg)
	if err != nil {
		logger.Warn("xflow.native disabled: cannot create the sandbox; the runner will not advertise the capability",
			"err", err, "cgroup_root", cfg.CgroupRoot)
		return nil, nil
	}
	cacheMax := cfg.CacheMaxBytes
	if cacheMax == 0 {
		cacheMax = DefaultNativeCacheMaxBytes
	}
	opts := native.Options{
		Sandbox:       sb,
		CacheDir:      cfg.CacheDir,
		CacheMaxBytes: cacheMax,
		Ceilings: native.Ceilings{
			CPU:            cfg.Ceilings.CPU,
			MemoryBytes:    cfg.Ceilings.MemoryBytes,
			Pids:           cfg.Ceilings.Pids,
			TmpBytes:       cfg.Ceilings.TmpBytes,
			OpenFiles:      cfg.Ceilings.OpenFiles,
			Timeout:        cfg.Ceilings.Timeout,
			MaxOutputBytes: cfg.Ceilings.MaxOutputBytes,
		},
	}
	if m != nil {
		opts.Observer = metrics.NewNativeMetrics(m)
	}
	logger.Info("xflow.native enabled: sandbox self-check passed",
		"cgroup_root", cfg.CgroupRoot, "cache_dir", cfg.CacheDir, "cache_max_bytes", cacheMax,
		"arch", nativeGOARCH)
	return &nativeRuntime{opts: opts}, nil
}

// register installs the handler through register (a runner-scoped registry).
func (n *nativeRuntime) register(register func(nodeType string, h types.ActionHandler)) {
	native.RegisterInto(func(h types.ActionHandler) { register(native.NodeType, h) }, n.opts)
}

// features are what the runner advertises for xflow.native besides the
// engine-wide ones.
func nativeFeatures() []string {
	return []string{native.CapabilitySandbox, "arch." + nativeGOARCH}
}

// withoutNativeType drops xflow.native from a declared capability list. The
// advertised entry is owned by NativeConfig, so a hand-declared one would be a
// duplicate without the sandbox and arch features.
func withoutNativeType(declared []string) []string {
	out := make([]string, 0, len(declared))
	for _, d := range declared {
		if strings.TrimSpace(d) != native.NodeType {
			out = append(out, d)
		}
	}
	return out
}

// capabilitiesWithNative builds the advertised capability list. n is nil when
// native is off, in which case xflow.native is not advertised at all.
func capabilitiesWithNative(declared []string, n *nativeRuntime) []protocol.Capability {
	if n == nil {
		return runnerCapabilities(declared)
	}
	caps := runnerCapabilities(append(withoutNativeType(declared), native.NodeType))
	for i := range caps {
		if caps[i].NodeType == native.NodeType {
			caps[i].Features = append(caps[i].Features, nativeFeatures()...)
		}
	}
	return caps
}

// descriptorsWithNative returns the node/registry descriptors plus, when native
// is on, the xflow.native one, and the declared list that selects them.
func descriptorsWithNative(declared []string, registered []registry.RegisteredDescriptor, n *nativeRuntime) ([]string, []registry.RegisteredDescriptor) {
	if n == nil {
		return declared, registered
	}
	out := make([]registry.RegisteredDescriptor, 0, len(registered)+1)
	for _, d := range registered {
		if d.Type != native.NodeType {
			out = append(out, d)
		}
	}
	for _, d := range native.Descriptors() {
		out = append(out, registry.RegisteredDescriptor{Type: d.Type, Version: 1, Descriptor: d})
	}
	return append(withoutNativeType(declared), native.NodeType), out
}

// nativeCapability returns the advertised xflow.native entry, if any.
func nativeCapability(caps []protocol.Capability) (protocol.Capability, bool) {
	for _, c := range caps {
		if c.NodeType == native.NodeType {
			return c, true
		}
	}
	return protocol.Capability{}, false
}
