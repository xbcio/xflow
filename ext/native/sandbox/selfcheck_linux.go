//go:build linux

package sandbox

import (
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

var requiredControllers = []string{"cpu", "memory", "pids"}

// SelfCheck verifies that the host can run the sandbox, then starts a trivial
// guest that exits 0. A runner advertises the capability only when it returns
// nil.
func SelfCheck(ctx context.Context, cfg Config) error {
	cfg, err := cfg.normalize()
	if err != nil {
		return err
	}
	if err := checkUserNS(); err != nil {
		return unavailable("user namespaces: %v", err)
	}
	if err := checkCgroup(cfg.CgroupRoot); err != nil {
		return unavailable("cgroup: %v", err)
	}
	if err := checkSeccomp(); err != nil {
		return unavailable("seccomp: %v", err)
	}
	sb, err := New(cfg)
	if err != nil {
		return err
	}
	return runTrivialGuest(ctx, sb)
}

func checkUserNS() error {
	if b, err := os.ReadFile("/proc/sys/user/max_user_namespaces"); err == nil {
		if n, _ := strconv.Atoi(strings.TrimSpace(string(b))); n <= 0 {
			return fmt.Errorf("user.max_user_namespaces is %d", n)
		}
	}
	if b, err := os.ReadFile("/proc/sys/kernel/unprivileged_userns_clone"); err == nil && os.Geteuid() != 0 {
		if strings.TrimSpace(string(b)) == "0" {
			return fmt.Errorf("kernel.unprivileged_userns_clone is 0")
		}
	}
	return nil
}

func checkCgroup(root string) error {
	var st unix.Statfs_t
	if err := unix.Statfs(root, &st); err != nil {
		return err
	}
	if st.Type != unix.CGROUP2_SUPER_MAGIC {
		return fmt.Errorf("%s is not a cgroup v2 mount", root)
	}
	if err := unix.Access(root, unix.W_OK); err != nil {
		return fmt.Errorf("%s not writable: %w", root, err)
	}
	b, err := os.ReadFile(filepath.Join(root, "cgroup.subtree_control"))
	if err != nil {
		return err
	}
	enabled := strings.Fields(string(b))
	for _, c := range requiredControllers {
		if !contains(enabled, c) {
			// Try to enable it; fails when the root still has member
			// processes or the controller is not delegated.
			if err := os.WriteFile(filepath.Join(root, "cgroup.subtree_control"), []byte("+"+c), 0); err != nil {
				return fmt.Errorf("controller %s not enabled in cgroup.subtree_control and cannot be enabled: %w", c, err)
			}
		}
	}
	return nil
}

func contains(s []string, v string) bool {
	for _, x := range s {
		if x == v {
			return true
		}
	}
	return false
}

func checkSeccomp() error {
	if seccompArch == 0 {
		return fmt.Errorf("no policy for GOARCH=%s", runtime.GOARCH)
	}
	if err := unix.Prctl(unix.PR_GET_SECCOMP, 0, 0, 0, 0); err != nil {
		return fmt.Errorf("kernel lacks seccomp: %w", err)
	}
	return nil
}

func runTrivialGuest(ctx context.Context, sb Sandbox) error {
	elf, err := exitZeroELF()
	if err != nil {
		return err
	}
	f, err := os.CreateTemp("", "xflow-native-selfcheck-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err := f.Write(elf); err != nil {
		f.Close()
		return err
	}
	if err := f.Chmod(0o500); err != nil {
		f.Close()
		return err
	}
	f.Close()

	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	res, err := sb.Run(ctx, Spec{
		BinaryPath: f.Name(),
		Limits:     Limits{CPU: 1, MemoryBytes: 64 << 20, Pids: 16, TmpBytes: 1 << 20, OpenFiles: 64},
	})
	if err != nil {
		return fmt.Errorf("trivial guest: %w", err)
	}
	if res.ExecFailed || res.ExitCode != 0 {
		return unavailable("trivial guest: exit=%d signal=%q execFailed=%v", res.ExitCode, res.Signal, res.ExecFailed)
	}
	return nil
}

// exitZeroELF returns a minimal static ELF executable that calls exit(0), so
// the self-check needs neither a runtime library nor a helper binary.
func exitZeroELF() ([]byte, error) {
	var machine uint16
	var code []byte
	switch runtime.GOARCH {
	case "amd64":
		machine = 62 // EM_X86_64
		// xor edi,edi; mov eax,60; syscall
		code = []byte{0x31, 0xff, 0xb8, 0x3c, 0x00, 0x00, 0x00, 0x0f, 0x05}
	case "arm64":
		machine = 183 // EM_AARCH64
		// mov x0,#0; mov x8,#93; svc #0
		code = []byte{0x00, 0x00, 0x80, 0xd2, 0xa8, 0x0b, 0x80, 0xd2, 0x01, 0x00, 0x00, 0xd4}
	default:
		return nil, fmt.Errorf("self-check guest not available for GOARCH=%s", runtime.GOARCH)
	}
	const (
		base    = 0x400000
		ehdrLen = 64
		phdrLen = 56
	)
	le := binary.LittleEndian
	b := make([]byte, ehdrLen+phdrLen, ehdrLen+phdrLen+len(code))
	copy(b, "\x7fELF")
	b[4], b[5], b[6] = 2, 1, 1 // 64-bit, little endian, version 1
	le.PutUint16(b[16:], 2)    // ET_EXEC
	le.PutUint16(b[18:], machine)
	le.PutUint32(b[20:], 1)
	le.PutUint64(b[24:], base+ehdrLen+phdrLen) // entry
	le.PutUint64(b[32:], ehdrLen)              // phoff
	le.PutUint16(b[52:], ehdrLen)
	le.PutUint16(b[54:], phdrLen)
	le.PutUint16(b[56:], 1) // phnum
	ph := b[ehdrLen:]
	total := uint64(ehdrLen + phdrLen + len(code))
	le.PutUint32(ph[0:], 1) // PT_LOAD
	le.PutUint32(ph[4:], 5) // R+X
	le.PutUint64(ph[16:], base)
	le.PutUint64(ph[24:], base)
	le.PutUint64(ph[32:], total)
	le.PutUint64(ph[40:], total)
	le.PutUint64(ph[48:], 0x1000)
	return append(b, code...), nil
}
