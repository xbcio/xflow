// Package sandbox runs one untrusted native process inside a set of Linux
// isolation layers: user, mount, pid, net, ipc, uts and cgroup namespaces, a
// per-run cgroup v2 leaf for resource limits, and a seccomp allowlist.
//
// The package is the isolation half of the xflow.native node. It knows nothing
// about workflows: a caller hands it a host path to an executable and a set of
// limits, and gets back an exit status and resource usage.
//
// Any binary that hosts a Sandbox must call Init first thing in main (and in
// TestMain for tests), because the sandbox re-executes the host binary to enter
// the namespaces.
package sandbox

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"time"
)

// Limits are hard per-process ceilings enforced by the sandbox.
type Limits struct {
	CPU         float64 // cores -> cgroup cpu.max
	MemoryBytes int64   // cgroup memory.max; memory.swap.max = 0
	Pids        int64   // cgroup pids.max
	TmpBytes    int64   // /tmp tmpfs size
	OpenFiles   uint64  // RLIMIT_NOFILE
}

// RootFSMode selects which read-only runtime libraries the guest can see.
type RootFSMode string

const (
	// RootFSHostLibs bind-mounts the host's /usr, /lib, /lib64,
	// /etc/ld.so.cache and /etc/ssl/certs read-only (those that exist).
	RootFSHostLibs RootFSMode = "host-libs"
	// RootFSDir bind-mounts the top-level entries of Config.RootFSPath read-only.
	RootFSDir RootFSMode = "dir"
	// RootFSNone gives an empty root: only statically linked guests can run.
	RootFSNone RootFSMode = "none"
)

// Config configures a Sandbox.
type Config struct {
	CgroupRoot string // delegated cgroup v2 dir, e.g. /sys/fs/cgroup/xflow-native
	RootFS     RootFSMode
	RootFSPath string // only for RootFSDir
}

// Spec describes one sandboxed process.
type Spec struct {
	BinaryPath string   // host path of a 0500 runner-owned file; mounted read-only at /app/bin
	Args       []string // argv[1:]; argv[0] is /app/bin
	Env        []string // KEY=VALUE, the whole environment (nothing inherited)
	Limits     Limits
	Stdin      io.Reader
	Stdout     io.Writer // caller bounds the size
	Stderr     io.Writer
}

// Result is the outcome of one sandboxed process tree.
type Result struct {
	ExitCode   int           // -1 when killed by signal
	Signal     string        // e.g. "SIGKILL", empty otherwise
	OOMKilled  bool          // memory.events oom_kill > 0
	ExecFailed bool          // execve in the sandbox failed (binary/loader missing)
	CPUUsage   time.Duration // cpu.stat usage_usec
	MemoryPeak int64         // memory.peak
}

// Sandbox runs guests in isolation.
type Sandbox interface {
	// Run blocks until the process tree exits. When ctx is done the whole
	// cgroup is killed (cgroup.kill) and Run returns ctx.Err() together with
	// the partial Result. Infrastructure failures (cgroup create/write, clone)
	// return an error wrapping ErrUnavailable.
	Run(ctx context.Context, spec Spec) (Result, error)
}

// ErrUnavailable marks an infrastructure failure: the sandbox could not be set
// up, as opposed to the guest failing.
var ErrUnavailable = errors.New("sandbox: unavailable")

// ErrUnsupported is returned on platforms without a sandbox implementation.
var ErrUnsupported = errors.New("sandbox: unsupported platform")

// normalize validates c and fills defaults. It touches no kernel state.
func (c Config) normalize() (Config, error) {
	if c.CgroupRoot == "" || !filepath.IsAbs(c.CgroupRoot) {
		return c, fmt.Errorf("sandbox: CgroupRoot must be an absolute path, got %q", c.CgroupRoot)
	}
	c.CgroupRoot = filepath.Clean(c.CgroupRoot)
	switch c.RootFS {
	case "":
		c.RootFS = RootFSHostLibs
	case RootFSHostLibs, RootFSNone:
	case RootFSDir:
		if c.RootFSPath == "" || !filepath.IsAbs(c.RootFSPath) {
			return c, fmt.Errorf("sandbox: RootFSPath must be an absolute path for mode %q", RootFSDir)
		}
		c.RootFSPath = filepath.Clean(c.RootFSPath)
	default:
		return c, fmt.Errorf("sandbox: unknown RootFS mode %q", c.RootFS)
	}
	return c, nil
}
