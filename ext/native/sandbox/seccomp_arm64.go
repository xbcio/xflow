//go:build linux && arm64

package sandbox

const seccompArch = 0xC00000B7 // AUDIT_ARCH_AARCH64

// archAllow is empty: arm64 only has the *at syscalls already in commonAllow.
var archAllow []uint32
