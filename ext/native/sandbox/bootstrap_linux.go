//go:build linux

package sandbox

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"runtime"
	"syscall"

	"golang.org/x/sys/unix"
)

// bootstrapEnv marks the re-executed child. Init acts only when it is "1".
const bootstrapEnv = "XFLOW_NATIVE_BOOTSTRAP"

// File descriptors the parent passes to the bootstrap child (ExtraFiles order).
const (
	fdConfig = 3 // JSON bootConfig, closed by the parent after writing
	fdStatus = 4 // failure marker pipe, close-on-exec
	fdBinary = 5 // the guest executable, copied into the sandbox
)

// Status pipe prefixes. Anything written means the guest did not start.
const (
	statusSetup = "setup:"
	statusExec  = "exec:"
)

// exitExecFailed is the bootstrap child's exit status when execve fails.
const exitExecFailed = 127

// bootConfig is what the parent sends over fdConfig.
type bootConfig struct {
	Stage      string     `json:"stage"` // empty dir on the host used as the new root
	BinSize    int64      `json:"bin_size"`
	Args       []string   `json:"args"`
	Env        []string   `json:"env"`
	RootFS     RootFSMode `json:"rootfs"`
	RootFSPath string     `json:"rootfs_path"`
	TmpBytes   int64      `json:"tmp_bytes"`
	OpenFiles  uint64     `json:"open_files"`
}

// Init must be called first thing in main() of any binary that hosts the
// sandbox. In the re-exec'd bootstrap child it performs in-namespace setup
// (mounts, pivot_root, rlimits, caps, no_new_privs, seccomp) and execve's the
// guest, never returning. In a normal process it returns immediately.
func Init() {
	if os.Getenv(bootstrapEnv) != "1" {
		return
	}
	// Capabilities, no_new_privs, seccomp and the parent-death signal are
	// per-thread attributes, and execve must run on the thread that carries
	// them.
	runtime.LockOSThread()
	status := os.NewFile(fdStatus, "status")
	unix.CloseOnExec(fdStatus)
	fail := func(prefix string, code int, err error) {
		fmt.Fprintf(status, "%s%v", prefix, err)
		os.Exit(code)
	}

	cfgFile := os.NewFile(fdConfig, "config")
	raw, err := io.ReadAll(cfgFile)
	cfgFile.Close()
	var cfg bootConfig
	if err == nil {
		err = json.Unmarshal(raw, &cfg)
	}
	if err != nil {
		fail(statusSetup, 1, fmt.Errorf("read config: %w", err))
	}
	if err := setupFilesystem(cfg); err != nil {
		fail(statusSetup, 1, fmt.Errorf("filesystem: %w", err))
	}
	if err := unix.Sethostname([]byte("xflow-native")); err != nil {
		fail(statusSetup, 1, fmt.Errorf("sethostname: %w", err))
	}
	if err := loopbackUp(); err != nil {
		fail(statusSetup, 1, fmt.Errorf("loopback: %w", err))
	}
	if err := setRlimits(cfg.OpenFiles); err != nil {
		fail(statusSetup, 1, err)
	}
	if err := unix.Chdir("/tmp"); err != nil {
		fail(statusSetup, 1, fmt.Errorf("chdir /tmp: %w", err))
	}
	if err := dropCapabilities(); err != nil {
		fail(statusSetup, 1, err)
	}
	if err := unix.Prctl(unix.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0); err != nil {
		fail(statusSetup, 1, fmt.Errorf("no_new_privs: %w", err))
	}
	// The guest is pid 1 of its pid namespace, so it dies with it, but the
	// signal also covers the window before exec.
	if err := unix.Prctl(unix.PR_SET_PDEATHSIG, uintptr(unix.SIGKILL), 0, 0, 0); err != nil {
		fail(statusSetup, 1, fmt.Errorf("pdeathsig: %w", err))
	}
	if err := installSeccomp(); err != nil {
		fail(statusSetup, 1, err)
	}
	argv := append([]string{guestPath}, cfg.Args...)
	err = syscall.Exec(guestPath, argv, cfg.Env)
	fail(statusExec, exitExecFailed, err)
}

// setRlimits applies RLIMIT_NOFILE and disables core dumps. A user namespace
// cannot raise a hard limit, so a larger request is clamped to the inherited
// hard limit.
func setRlimits(openFiles uint64) error {
	if openFiles > 0 {
		var cur unix.Rlimit
		if err := unix.Getrlimit(unix.RLIMIT_NOFILE, &cur); err != nil {
			return fmt.Errorf("getrlimit nofile: %w", err)
		}
		n := openFiles
		if n > cur.Max {
			n = cur.Max
		}
		if err := unix.Setrlimit(unix.RLIMIT_NOFILE, &unix.Rlimit{Cur: n, Max: n}); err != nil {
			return fmt.Errorf("setrlimit nofile: %w", err)
		}
	}
	if err := unix.Setrlimit(unix.RLIMIT_CORE, &unix.Rlimit{}); err != nil {
		return fmt.Errorf("setrlimit core: %w", err)
	}
	return nil
}

// dropCapabilities empties the ambient, bounding, effective, permitted and
// inheritable sets. With an empty bounding set, execve as uid 0 yields no
// capabilities.
func dropCapabilities() error {
	_ = unix.Prctl(unix.PR_CAP_AMBIENT, unix.PR_CAP_AMBIENT_CLEAR_ALL, 0, 0, 0)
	for c := 0; c < 64; c++ {
		if err := unix.Prctl(unix.PR_CAPBSET_DROP, uintptr(c), 0, 0, 0); err != nil {
			if err == unix.EINVAL {
				break // past the last capability
			}
			return fmt.Errorf("capbset_drop %d: %w", c, err)
		}
	}
	hdr := unix.CapUserHeader{Version: unix.LINUX_CAPABILITY_VERSION_3}
	var data [2]unix.CapUserData
	if err := unix.Capset(&hdr, &data[0]); err != nil {
		return fmt.Errorf("capset: %w", err)
	}
	return nil
}

// loopbackUp brings up lo in the fresh network namespace.
func loopbackUp() error {
	fd, err := unix.Socket(unix.AF_INET, unix.SOCK_DGRAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	ifr, err := unix.NewIfreq("lo")
	if err != nil {
		return err
	}
	if err := unix.IoctlIfreq(fd, unix.SIOCGIFFLAGS, ifr); err != nil {
		return err
	}
	ifr.SetUint16(ifr.Uint16() | unix.IFF_UP)
	return unix.IoctlIfreq(fd, unix.SIOCSIFFLAGS, ifr)
}
