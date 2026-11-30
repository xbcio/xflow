//go:build linux

package sandbox

import (
	"testing"

	"golang.org/x/sys/unix"
)

// TestRealPolicyDeniesDangerousSyscalls checks the production allowlist
// against the syscalls the sandbox must never let through.
func TestRealPolicyDeniesDangerousSyscalls(t *testing.T) {
	prog, err := buildSeccomp(seccompPolicy{
		Arch:   seccompArch,
		Allow:  append(append([]uint32(nil), commonAllow...), archAllow...),
		Errno:  map[uint32]uint32{unix.SYS_CLONE3: errnoNosys},
		Clone:  unix.SYS_CLONE,
		Socket: unix.SYS_SOCKET,
	})
	if err != nil {
		t.Fatal(err)
	}
	denied := map[string]uint32{
		"mount": unix.SYS_MOUNT, "umount2": unix.SYS_UMOUNT2, "pivot_root": unix.SYS_PIVOT_ROOT,
		"ptrace": unix.SYS_PTRACE, "bpf": unix.SYS_BPF, "kexec_load": unix.SYS_KEXEC_LOAD,
		"kexec_file_load": unix.SYS_KEXEC_FILE_LOAD, "keyctl": unix.SYS_KEYCTL,
		"add_key": unix.SYS_ADD_KEY, "request_key": unix.SYS_REQUEST_KEY,
		"unshare": unix.SYS_UNSHARE, "setns": unix.SYS_SETNS,
		"perf_event_open": unix.SYS_PERF_EVENT_OPEN, "init_module": unix.SYS_INIT_MODULE,
		"finit_module": unix.SYS_FINIT_MODULE, "delete_module": unix.SYS_DELETE_MODULE,
		"reboot": unix.SYS_REBOOT, "swapon": unix.SYS_SWAPON, "swapoff": unix.SYS_SWAPOFF,
		"chroot": unix.SYS_CHROOT, "setuid": unix.SYS_SETUID, "process_vm_readv": unix.SYS_PROCESS_VM_READV,
	}
	for name, nr := range denied {
		if got := runBPF(t, prog, seccompArch, uint32(nr), 0); got != seccompRetKillProcess {
			t.Errorf("%s verdict %#x, want KILL_PROCESS", name, got)
		}
	}
	allowed := map[string]uint32{
		"read": unix.SYS_READ, "write": unix.SYS_WRITE, "openat": unix.SYS_OPENAT,
		"execve": unix.SYS_EXECVE, "futex": unix.SYS_FUTEX, "mmap": unix.SYS_MMAP,
		"exit_group": unix.SYS_EXIT_GROUP,
	}
	for name, nr := range allowed {
		if got := runBPF(t, prog, seccompArch, uint32(nr), 0); got != seccompRetAllow {
			t.Errorf("%s verdict %#x, want ALLOW", name, got)
		}
	}
	if got := runBPF(t, prog, seccompArch, unix.SYS_CLONE3, 0); got != seccompRetErrno|errnoNosys {
		t.Errorf("clone3 verdict %#x, want ENOSYS", got)
	}
}

func TestExitZeroELFShape(t *testing.T) {
	b, err := exitZeroELF()
	if err != nil {
		t.Skip(err)
	}
	if string(b[:4]) != "\x7fELF" || len(b) < 120 {
		t.Fatalf("bad ELF: len=%d", len(b))
	}
}
