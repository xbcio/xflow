package native

import (
	"runtime"
	"strings"
	"sync"

	"github.com/xbcio/xflow/types"
)

// NativeNode implements xflow.native. The value registered by Register carries
// the host Options; a NativeNode built with Native is a builder and carries only
// parameters.
type NativeNode struct {
	opts    Options
	onError types.OnError

	// verified remembers which cached binaries already passed the digest and ELF
	// check, so a cache hit does not re-hash a multi-hundred-MiB file per call.
	verified sync.Map

	// store tracks pins and enforces the cache cap; nil on a builder.
	store *binStore

	// goarch overrides runtime.GOARCH for the artifact architecture check.
	goarch string

	digest      string
	mode        string
	args        []string
	env         map[string]any
	credentials []string
	roots       []string
	resources   map[string]any
	timeout     any
	maxOutput   int64
}

func newHandler(opts Options) *NativeNode {
	n := &NativeNode{opts: opts}
	if opts.CacheDir != "" {
		n.store = newBinStore(opts.CacheDir, opts.CacheMaxBytes, func(path string) { n.verified.Delete(path) })
	}
	return n
}

// Native creates a builder for an xflow.native node.
//
//	node := native.Native("sha256:...", "command").SetArgs("--fast")
func Native(artifactDigest, mode string) *NativeNode {
	return &NativeNode{digest: artifactDigest, mode: mode}
}

// SetArgs sets the fixed argv (after argv[0]).
func (n *NativeNode) SetArgs(args ...string) *NativeNode { n.args = args; return n }

// SetEnv sets the explicit environment.
func (n *NativeNode) SetEnv(env map[string]any) *NativeNode { n.env = env; return n }

// SetCredentials declares the credential names delivered in the invoke frame.
func (n *NativeNode) SetCredentials(names ...string) *NativeNode { n.credentials = names; return n }

// SetRoots declares the expression roots the guest reads.
func (n *NativeNode) SetRoots(names ...string) *NativeNode { n.roots = names; return n }

// SetResources sets the resources object (cpu, memory, pids, tmp, open_files).
func (n *NativeNode) SetResources(res map[string]any) *NativeNode { n.resources = res; return n }

// SetTimeout sets the wall-clock limit, a duration string or seconds.
func (n *NativeNode) SetTimeout(timeout any) *NativeNode { n.timeout = timeout; return n }

// SetMaxOutputBytes sets the stdout limit.
func (n *NativeNode) SetMaxOutputBytes(v int64) *NativeNode { n.maxOutput = v; return n }

func (n *NativeNode) NodeType() string               { return NodeType }
func (n *NativeNode) NodeVersion() int               { return 1 }
func (n *NativeNode) OnErrorStrategy() types.OnError { return n.onError }
func (n *NativeNode) Handler() types.ActionHandler   { return n }

func (n *NativeNode) OnError(strategy types.OnError) types.Builder {
	n.onError = strategy
	return n
}

func (n *NativeNode) RawParams() any {
	p := map[string]any{"artifact_digest": n.digest, "mode": n.mode}
	if len(n.args) > 0 {
		p["args"] = n.args
	}
	if len(n.env) > 0 {
		p["env"] = n.env
	}
	if len(n.credentials) > 0 {
		p["credentials"] = n.credentials
	}
	if len(n.roots) > 0 {
		p["roots"] = n.roots
	}
	if len(n.resources) > 0 {
		p["resources"] = n.resources
	}
	if n.timeout != nil {
		p["timeout"] = n.timeout
	}
	if n.maxOutput > 0 {
		p["max_output_bytes"] = n.maxOutput
	}
	return p
}

func floatPtr(f float64) *float64 { return &f }

func (n *NativeNode) Descriptor() types.Descriptor {
	str := func() *types.ParamSpec { return &types.ParamSpec{Type: types.ParamString} }
	return types.Descriptor{
		Type:         NodeType,
		Kind:         types.NodeKindAction,
		DisplayName:  "Native Binary",
		Description:  "在资源受限的沙箱中运行已上传的原生 ELF 二进制（command 模式：每次调用一个进程）。",
		Category:     "action",
		CardSummary:  []string{"artifact_digest", "mode"},
		Capabilities: []string{CapabilitySandbox},
		Params: []types.ParamSpec{
			{Name: "artifact_digest", DisplayName: "Artifact Digest", Type: types.ParamString, Required: true,
				Description: "sha256:<hex> of an uploaded ELF binary whose architecture matches the runner.",
				Constraints: &types.Constraints{Format: "sha256-digest"}},
			{Name: "mode", DisplayName: "Mode", Type: types.ParamString, Required: true,
				Description: "Execution model. Only command is supported; reactor is rejected with native.mode_unsupported.",
				Enum: []types.EnumOption{
					{Value: "command", DisplayName: "Command", Description: "One sandboxed process per invocation."},
					{Value: "reactor", DisplayName: "Reactor", Description: "Reserved; not supported yet."},
				}},
			{Name: "args", DisplayName: "Arguments", Type: types.ParamArray, Item: str(),
				Description: "Fixed argv passed to the binary as-is, never through a shell."},
			{Name: "env", DisplayName: "Environment", Type: types.ParamObject,
				Description: "Explicit environment variables; nothing is inherited. Keys must match ^[A-Z_][A-Z0-9_]*$."},
			{Name: "credentials", DisplayName: "Credentials", Type: types.ParamArray, Item: str(),
				Description: "Credential names delivered in the invoke frame only, never in env or argv."},
			{Name: "roots", DisplayName: "Roots", Type: types.ParamArray, Item: str(),
				Description: "Expression roots the guest reads; omit to send the whole environment."},
			{Name: "resources", DisplayName: "Resources", Type: types.ParamObject, Group: "limits",
				Description: "Hard per-process limits. Values above the runner ceiling are rejected, not clamped.",
				Fields: []types.ParamSpec{
					{Name: "cpu", DisplayName: "CPU", Type: types.ParamNumber, Default: 1, Description: "Cores.", Constraints: &types.Constraints{Min: floatPtr(0.01)}},
					{Name: "memory", DisplayName: "Memory", Type: types.ParamString, Default: "256Mi", Description: "memory.max, for example 256Mi."},
					{Name: "pids", DisplayName: "Pids", Type: types.ParamNumber, Default: 64, Description: "pids.max.", Constraints: &types.Constraints{Min: floatPtr(1)}},
					{Name: "tmp", DisplayName: "Tmp", Type: types.ParamString, Default: "64Mi", Description: "/tmp tmpfs size."},
					{Name: "open_files", DisplayName: "Open Files", Type: types.ParamNumber, Default: 256, Description: "RLIMIT_NOFILE.", Constraints: &types.Constraints{Min: floatPtr(1)}},
				}},
			{Name: "timeout", DisplayName: "Timeout", Type: types.ParamAny, Group: "limits", Default: "30s",
				Description: "Wall-clock limit for one invocation: a duration string or a number of seconds."},
			{Name: "max_output_bytes", DisplayName: "Max Output Bytes", Type: types.ParamNumber, Group: "limits", Default: defaultMaxOutputBytes,
				Description: "stdout limit; exceeding it kills the process with native.protocol.", Constraints: &types.Constraints{Min: floatPtr(1)}},
		},
		Groups: []types.GroupSpec{
			{Key: "limits", DisplayName: "Limits", Collapsed: true},
		},
		Inputs:  []types.PortSpec{{Name: "main", DisplayName: "Main"}},
		Outputs: []types.PortSpec{{Name: "main", DisplayName: "Main"}, {Name: "error", DisplayName: "Error"}},
		Examples: []types.DescriptorExample{{
			Name:        "Run a static binary",
			Description: "Run an uploaded binary with default limits.",
			Params: map[string]any{
				"artifact_digest": "sha256:" + strings.Repeat("0", 64),
				"mode":            "command",
			},
		}},
		Docs: "Runs an uploaded ELF binary in a sandbox (namespaces, seccomp, cgroup limits, no network). " +
			"The node writes one invoke frame (uint32 big-endian length + JSON) to stdin and reads exactly one " +
			"result or error frame from stdout. stderr is kept (last 64 KiB) for diagnostics only.\n\n" +
			"Resource requests above the runner ceilings fail permanently with native.limit_exceeded. Guest error " +
			"frames route to the error port, or retry when marked retryable. Timeout is node.timeout, OOM is " +
			"native.oom, loader failures are native.exec_failed, and oversized or malformed output is native.protocol.",
		OutputSchema: map[string]any{
			"type":                 "object",
			"description":          "The data object of the guest's result frame; a non-object value is wrapped as {\"result\": value}.",
			"additionalProperties": true,
		},
	}
}

func (n *NativeNode) arch() string {
	if n.goarch != "" {
		return n.goarch
	}
	return runtime.GOARCH
}

var _ types.ActionHandler = (*NativeNode)(nil)
