//go:build linux && !amd64 && !arm64

package sandbox

// seccompArch is zero on architectures without an allowlist; the sandbox
// refuses to start there rather than run without a syscall filter.
const seccompArch = 0

var archAllow []uint32
