package runner

import (
	"strings"
	"testing"
	"time"

	xflowsdk "github.com/xbcio/xflow/sdk/xflow"
)

func loadNative(t *testing.T, yamlText string) (runnerConfig, error) {
	t.Helper()
	cfg, err := loadRunnerConfigFromBytes([]byte("security:\n  allow_plaintext: true\n" + yamlText))
	if err != nil {
		return cfg, err
	}
	return cfg, validateRunnerConfig(cfg)
}

func TestNativeDefaultsToDisabled(t *testing.T) {
	cfg, err := loadNative(t, "runner:\n  id: r1\n")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.native.Enabled {
		t.Fatal("native must default to disabled")
	}
	sdkCfg, err := toSDKRunnerConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if sdkCfg.Native.Enabled {
		t.Fatal("disabled config reached the SDK as enabled")
	}
}

func TestNativeFullSectionParsesAndWires(t *testing.T) {
	cfg, err := loadNative(t, `
native:
  enabled: true
  sandbox: ns
  cgroup_root: /sys/fs/cgroup/xflow-native
  cache_dir: /var/lib/xflow/native
  cache_max_bytes: 8Gi
  rootfs:
    mode: dir
    path: /opt/rootfs
  ceilings:
    cpu: 2.5
    memory: 512Mi
    pids: 128
    tmp: 64Mi
    open_files: 1024
    timeout: 90s
    max_output_bytes: 1048576
`)
	if err != nil {
		t.Fatal(err)
	}
	sdkCfg, err := toSDKRunnerConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	want := xflowsdk.NativeConfig{
		Enabled: true, Sandbox: "ns",
		CgroupRoot: "/sys/fs/cgroup/xflow-native", CacheDir: "/var/lib/xflow/native",
		CacheMaxBytes: 8 << 30, RootFSMode: "dir", RootFSPath: "/opt/rootfs",
		Ceilings: xflowsdk.NativeCeilings{
			CPU: 2.5, MemoryBytes: 512 << 20, Pids: 128, TmpBytes: 64 << 20,
			OpenFiles: 1024, Timeout: 90 * time.Second, MaxOutputBytes: 1 << 20,
		},
	}
	if sdkCfg.Native != want {
		t.Fatalf("native = %+v\nwant   %+v", sdkCfg.Native, want)
	}
}

func TestNativeAppliesDefaultsWhenEnabled(t *testing.T) {
	cfg, err := loadNative(t, `
native:
  enabled: true
  cgroup_root: /sys/fs/cgroup/xflow-native
  cache_dir: /var/lib/xflow/native
`)
	if err != nil {
		t.Fatal(err)
	}
	n := cfg.native
	if n.Sandbox != "ns" || n.RootFSMode != "host-libs" || n.CacheMaxBytes != xflowsdk.DefaultNativeCacheMaxBytes {
		t.Fatalf("defaults = %+v", n)
	}
}

func TestNativeRejectsBadValues(t *testing.T) {
	const ok = "  cgroup_root: /c\n  cache_dir: /d\n"
	cases := []struct{ name, yaml, want string }{
		{"unknown key", "native:\n  enabled: true\n" + ok + "  cache_max_byts: 1\n", "cache_max_byts"},
		{"unknown nested key", "native:\n  enabled: true\n" + ok + "  ceilings:\n    memroy: 1Gi\n", "memroy"},
		{"gvisor", "native:\n  enabled: true\n  sandbox: gvisor\n" + ok, "native.sandbox"},
		{"missing cgroup", "native:\n  enabled: true\n  cache_dir: /d\n", "cgroup_root is required"},
		{"missing cache dir", "native:\n  enabled: true\n  cgroup_root: /c\n", "cache_dir is required"},
		{"relative cache dir", "native:\n  enabled: true\n  cgroup_root: /c\n  cache_dir: rel\n", "absolute"},
		{"bad quantity", "native:\n  enabled: true\n" + ok + "  cache_max_bytes: 4GB\n", "cache_max_bytes"},
		{"negative quantity", "native:\n  enabled: true\n" + ok + "  cache_max_bytes: -5\n", "cache_max_bytes"},
		{"bad memory", "native:\n  enabled: true\n" + ok + "  ceilings:\n    memory: lots\n", "ceilings.memory"},
		{"zero pids", "native:\n  enabled: true\n" + ok + "  ceilings:\n    pids: 0\n", "ceilings.pids"},
		{"bad cpu", "native:\n  enabled: true\n" + ok + "  ceilings:\n    cpu: -1\n", "ceilings.cpu"},
		{"bad timeout", "native:\n  enabled: true\n" + ok + "  ceilings:\n    timeout: 10\n", "ceilings.timeout"},
		{"bad rootfs mode", "native:\n  enabled: true\n" + ok + "  rootfs:\n    mode: chroot\n", "rootfs.mode"},
		{"dir without path", "native:\n  enabled: true\n" + ok + "  rootfs:\n    mode: dir\n", "rootfs.path is required"},
		{"path with host-libs", "native:\n  enabled: true\n" + ok + "  rootfs:\n    path: /x\n", "only valid"},
		{"enabled wrong type", "native:\n  enabled: maybe\n" + ok, "native"},
		{"capability declared by hand", "runner:\n  capabilities: [xflow.function, xflow.native]\n", "must not be listed in capabilities"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := loadNative(t, tc.yaml)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want containing %q", err, tc.want)
			}
		})
	}
}

func TestNativeDisabledSectionStillStrictlyParsed(t *testing.T) {
	if _, err := loadNative(t, "native:\n  enabled: false\n  bogus: 1\n"); err == nil {
		t.Fatal("unknown key in a disabled native section must be rejected")
	}
	// A disabled section with otherwise-incomplete settings is fine.
	if _, err := loadNative(t, "native:\n  enabled: false\n"); err != nil {
		t.Fatal(err)
	}
}

func TestNativeByteQuantity(t *testing.T) {
	for in, want := range map[any]int64{"1Ki": 1 << 10, "3Mi": 3 << 20, "4Gi": 4 << 30, "1Ti": 1 << 40, "123": 123, 77: 77, int64(9): 9} {
		got, err := parseByteQuantity("f", in)
		if err != nil || got != want {
			t.Errorf("%v = %d, %v; want %d", in, got, err, want)
		}
	}
	for _, in := range []any{"", "Gi", "0", "-1Gi", "1.5Gi", "1GB", 0, 1.5, true} {
		if _, err := parseByteQuantity("f", in); err == nil {
			t.Errorf("%v accepted", in)
		}
	}
}

// NewCommand calls sandbox.Init as a safety net for hosts whose main does not.
// In a normal process that must neither exit nor block.
func TestNewCommandInitIsNoOpInNormalProcess(t *testing.T) {
	cmd, err := NewCommand(Profile{})
	if err != nil || cmd == nil {
		t.Fatalf("NewCommand = %v, %v", cmd, err)
	}
}
