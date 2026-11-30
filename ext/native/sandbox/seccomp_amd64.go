//go:build linux && amd64

package sandbox

import "golang.org/x/sys/unix"

const seccompArch = 0xC000003E // AUDIT_ARCH_X86_64

// archAllow holds amd64-only syscalls, mostly the legacy non-*at variants that
// older libcs still use, plus arch_prctl.
var archAllow = []uint32{
	unix.SYS_ARCH_PRCTL, unix.SYS_OPEN, unix.SYS_CREAT, unix.SYS_STAT,
	unix.SYS_LSTAT, unix.SYS_ACCESS, unix.SYS_READLINK, unix.SYS_MKDIR,
	unix.SYS_RMDIR, unix.SYS_UNLINK, unix.SYS_RENAME, unix.SYS_LINK,
	unix.SYS_SYMLINK, unix.SYS_CHMOD, unix.SYS_CHOWN, unix.SYS_LCHOWN,
	unix.SYS_UTIMES, unix.SYS_GETDENTS, unix.SYS_GETPGRP, unix.SYS_PIPE,
	unix.SYS_DUP2, unix.SYS_POLL, unix.SYS_SELECT, unix.SYS_EPOLL_WAIT,
	unix.SYS_EPOLL_CREATE, unix.SYS_EVENTFD, unix.SYS_ALARM, unix.SYS_PAUSE,
	unix.SYS_FORK, unix.SYS_VFORK,
}
