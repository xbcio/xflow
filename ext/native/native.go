// Package native is the standalone, opt-in extension module that runs
// user-uploaded native (ELF) binaries inside a resource-limited sandbox. It
// provides one action node, xflow.native, of which P1 supports the command
// mode: one sandboxed process per invocation, one framed request on stdin and
// one framed response on stdout.
//
// The module is independent of engine/ and of the default node builtins:
// importing it registers nothing. A host opts in by calling Register (the
// global node registry) or RegisterInto (a custom registrar) with Options that
// carry the sandbox, the artifact cache directory and the runner ceilings.
//
// Production imports are limited to the standard library, types,
// node/registry and ext/native/sandbox.
package native

import (
	"time"

	"github.com/xbcio/xflow/ext/native/sandbox"
	"github.com/xbcio/xflow/node/registry"
	"github.com/xbcio/xflow/types"
)

// NodeType is the node type registered by NativeNode.
const NodeType = "xflow.native"

// CapabilitySandbox is the capability tag the node declares.
const CapabilitySandbox = "native.sandbox.v1"

// Ceilings are the runner-side upper bounds for one invocation. A node that
// requests more is rejected with native.limit_exceeded; nothing is clamped.
// A zero field selects the built-in default ceiling.
type Ceilings struct {
	CPU            float64
	MemoryBytes    int64
	Pids           int64
	TmpBytes       int64
	OpenFiles      uint64
	Timeout        time.Duration
	MaxOutputBytes int64
}

// Built-in ceilings used for zero Ceilings fields.
const (
	defaultCeilingCPU            = 4
	defaultCeilingMemoryBytes    = 4 << 30
	defaultCeilingPids           = 512
	defaultCeilingTmpBytes       = 4 << 30
	defaultCeilingOpenFiles      = 4096
	defaultCeilingTimeout        = 10 * time.Minute
	defaultCeilingMaxOutputBytes = 64 << 20
)

func (c Ceilings) withDefaults() Ceilings {
	if c.CPU <= 0 {
		c.CPU = defaultCeilingCPU
	}
	if c.MemoryBytes <= 0 {
		c.MemoryBytes = defaultCeilingMemoryBytes
	}
	if c.Pids <= 0 {
		c.Pids = defaultCeilingPids
	}
	if c.TmpBytes <= 0 {
		c.TmpBytes = defaultCeilingTmpBytes
	}
	if c.OpenFiles == 0 {
		c.OpenFiles = defaultCeilingOpenFiles
	}
	if c.Timeout <= 0 {
		c.Timeout = defaultCeilingTimeout
	}
	if c.MaxOutputBytes <= 0 {
		c.MaxOutputBytes = defaultCeilingMaxOutputBytes
	}
	return c
}

// Options configures a registered xflow.native handler.
type Options struct {
	// Sandbox runs the guest. nil makes Execute return the permanent
	// native.sandbox_unavailable error.
	Sandbox sandbox.Sandbox
	// CacheDir is the runner-local artifact cache root; binaries are
	// materialized at CacheDir/native/<hex>.
	CacheDir string
	// Ceilings bound every node's resource request.
	Ceilings Ceilings
	// CacheMaxBytes caps the total size of CacheDir/native. Least recently used
	// binaries that no invocation is using are evicted once it is exceeded. Zero
	// or negative disables eviction. It is independent of any artifact cache
	// budget the host runs elsewhere.
	CacheMaxBytes int64
	// Observer, when set, receives one record per invocation (metrics).
	Observer Observer
}

// Register registers xflow.native in the process-global node registry. It is
// the explicit opt-in; importing this package alone registers nothing.
func Register(opts Options) {
	RegisterInto(registry.Register, opts)
}

// RegisterInto registers the handler through the supplied registrar. A nil
// registrar is a no-op.
func RegisterInto(register func(types.ActionHandler), opts Options) {
	if register == nil {
		return
	}
	register(newHandler(opts))
}

// Descriptors returns freshly built descriptors of the node types in this
// module.
func Descriptors() []types.Descriptor {
	return []types.Descriptor{(&NativeNode{}).Descriptor()}
}
