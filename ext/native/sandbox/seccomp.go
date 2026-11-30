package sandbox

import (
	"fmt"
	"sort"
)

// Classic BPF opcodes and seccomp return values (linux/filter.h,
// linux/seccomp.h). Defined here so the assembler is portable and testable on
// any host.
const (
	bpfLdAbsW  = 0x20 // BPF_LD | BPF_W | BPF_ABS
	bpfJeqK    = 0x15 // BPF_JMP | BPF_JEQ | BPF_K
	bpfJsetK   = 0x45 // BPF_JMP | BPF_JSET | BPF_K
	bpfRetK    = 0x06 // BPF_RET | BPF_K
	bpfMaxInsn = 4096

	seccompRetKillProcess = 0x80000000
	seccompRetAllow       = 0x7fff0000
	seccompRetErrno       = 0x00050000

	// seccomp_data offsets.
	offNr   = 0
	offArch = 4
	offArg0 = 16

	// clone(2) flags that create a namespace; a guest may not ask for them.
	cloneNSMask = 0x00020000 | // CLONE_NEWNS
		0x02000000 | // CLONE_NEWCGROUP
		0x04000000 | // CLONE_NEWUTS
		0x08000000 | // CLONE_NEWIPC
		0x10000000 | // CLONE_NEWUSER
		0x20000000 | // CLONE_NEWPID
		0x40000000 | // CLONE_NEWNET
		0x00000080 // CLONE_NEWTIME

	afUnix  = 1
	afInet  = 2
	afInet6 = 10

	errnoPerm  = 1
	errnoNosys = 38
)

// bpfInsn mirrors struct sock_filter.
type bpfInsn struct {
	Code uint16
	Jt   uint8
	Jf   uint8
	K    uint32
}

// seccompPolicy is an allowlist for one architecture. Everything not listed is
// answered with SECCOMP_RET_KILL_PROCESS.
type seccompPolicy struct {
	Arch   uint32            // AUDIT_ARCH_*
	Allow  []uint32          // syscalls allowed unconditionally
	Errno  map[uint32]uint32 // syscalls answered with an errno instead of kill
	Clone  uint32            // clone(2): allowed unless it asks for a namespace
	Socket uint32            // socket(2): allowed only for AF_UNIX/AF_INET/AF_INET6
}

// buildSeccomp assembles the policy into a linear classic-BPF program.
//
// Layout: verify arch, load nr, then two instructions per unconditional rule
// (jump over the verdict when nr differs), then the two conditional rules
// (clone, socket) as self-contained groups, then the default kill. Each
// conditional group leaves the accumulator (nr) untouched on a non-match, so
// groups can follow one another. All jumps are local, so offsets stay below 256
// regardless of list length.
func buildSeccomp(p seccompPolicy) ([]bpfInsn, error) {
	prog := []bpfInsn{
		{Code: bpfLdAbsW, K: offArch},
		{Code: bpfJeqK, Jt: 1, K: p.Arch},
		{Code: bpfRetK, K: seccompRetKillProcess},
		{Code: bpfLdAbsW, K: offNr},
	}
	rule := func(nr, verdict uint32) {
		prog = append(prog,
			bpfInsn{Code: bpfJeqK, Jf: 1, K: nr},
			bpfInsn{Code: bpfRetK, K: verdict})
	}
	allow := append([]uint32(nil), p.Allow...)
	sort.Slice(allow, func(i, j int) bool { return allow[i] < allow[j] })
	for _, nr := range allow {
		rule(nr, seccompRetAllow)
	}
	errs := make([]uint32, 0, len(p.Errno))
	for nr := range p.Errno {
		errs = append(errs, nr)
	}
	sort.Slice(errs, func(i, j int) bool { return errs[i] < errs[j] })
	for _, nr := range errs {
		rule(nr, seccompRetErrno|p.Errno[nr])
	}
	// clone: deny when any namespace flag is set.
	prog = append(prog,
		bpfInsn{Code: bpfJeqK, Jf: 4, K: p.Clone},
		bpfInsn{Code: bpfLdAbsW, K: offArg0},
		bpfInsn{Code: bpfJsetK, Jt: 1, K: cloneNSMask},
		bpfInsn{Code: bpfRetK, K: seccompRetAllow},
		bpfInsn{Code: bpfRetK, K: seccompRetErrno | errnoPerm})
	// socket: allow only the three families a loopback-only guest can use.
	prog = append(prog,
		bpfInsn{Code: bpfJeqK, Jf: 6, K: p.Socket},
		bpfInsn{Code: bpfLdAbsW, K: offArg0},
		bpfInsn{Code: bpfJeqK, Jt: 3, K: afUnix},
		bpfInsn{Code: bpfJeqK, Jt: 2, K: afInet},
		bpfInsn{Code: bpfJeqK, Jt: 1, K: afInet6},
		bpfInsn{Code: bpfRetK, K: seccompRetErrno | errnoPerm},
		bpfInsn{Code: bpfRetK, K: seccompRetAllow})
	prog = append(prog, bpfInsn{Code: bpfRetK, K: seccompRetKillProcess})
	if len(prog) > bpfMaxInsn {
		return nil, fmt.Errorf("seccomp program has %d instructions, limit %d", len(prog), bpfMaxInsn)
	}
	return prog, nil
}
