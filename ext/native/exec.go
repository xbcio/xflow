package native

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/xbcio/xflow/ext/native/sandbox"
	"github.com/xbcio/xflow/types"
)

const (
	stderrKeepBytes   = 64 << 10
	stderrDetailBytes = 4 << 10
	invokeID          = "1"
	redacted          = "[REDACTED]"
)

func permanent(code, message string) *types.ClassifiedError {
	return types.NewPermanentError(code, message)
}

func permanentDetails(code, message string, details map[string]any) *types.ClassifiedError {
	e := types.NewPermanentError(code, message)
	e.Details = details
	return e
}

func transient(code, message string) *types.ClassifiedError {
	return types.NewTransientError(code, message)
}

// Execute implements types.ActionHandler.
func (n *NativeNode) Execute(ctx context.Context, input *types.Input) (*types.Output, error) {
	start := time.Now()
	var rec runRecord
	out, err := n.execute(ctx, input, &rec)
	n.observe(ctx, start, &rec, out, err)
	return out, err
}

func (n *NativeNode) execute(ctx context.Context, input *types.Input, rec *runRecord) (*types.Output, error) {
	if input == nil {
		return nil, permanent(codeInvalidParams, "xflow.native: input is required")
	}
	cfg, perr := parseConfig(input.Params, n.opts.Ceilings)
	if perr != nil {
		return nil, permanent(perr.code, perr.msg)
	}
	rec.mode = "command"
	if n.opts.Sandbox == nil {
		return nil, permanent(codeSandboxUnavailable, "xflow.native: no sandbox is configured on this runner")
	}
	if n.opts.CacheDir == "" {
		return nil, permanent(codeSandboxUnavailable, "xflow.native: no artifact cache directory is configured on this runner")
	}

	// Pin the digest before installing so eviction can neither remove the file
	// between install and execution nor while the guest runs, then trim the cache
	// once this invocation is done with it.
	if n.store != nil {
		release := n.store.pin(cfg.hexDigest)
		defer func() {
			release()
			n.store.evict()
		}()
	}

	// Artifact: resolve, validate, materialize.
	path, aerr := n.installArtifact(ctx, input, cfg)
	if aerr != nil {
		return nil, aerr
	}
	types.ArtifactUseCollectorFrom(ctx).Record(input.NodeName, cfg.digest)

	// Credentials: resolved values go in the frame only.
	creds := make(map[string]any, len(cfg.credentials))
	for _, name := range cfg.credentials {
		v := input.Credential(name)
		if v == nil {
			return nil, permanent(codeCredentials, fmt.Sprintf("xflow.native: declared credential %q is not available", name))
		}
		creds[name] = v
	}
	secrets := collectSecrets(creds)

	reqFrame, err := encodeFrame(map[string]any{
		"type":        "invoke",
		"id":          invokeID,
		"input":       projectRoots(buildEnv(input), cfg.roots),
		"credentials": creds,
	})
	if err != nil {
		return nil, permanent(codeInvalidParams, "xflow.native: cannot encode the input frame: "+err.Error())
	}

	out := &boundedBuffer{limit: cfg.maxOutputBytes + 4}
	errTail := &tailBuffer{max: stderrKeepBytes}

	tctx, tcancel := context.WithTimeout(ctx, cfg.timeout)
	defer tcancel()
	rctx, rcancel := context.WithCancel(tctx)
	defer rcancel()
	out.onOverflow = rcancel

	res, runErr := n.opts.Sandbox.Run(rctx, sandbox.Spec{
		BinaryPath: path,
		Args:       cfg.args,
		Env:        cfg.env,
		Limits: sandbox.Limits{
			CPU:         cfg.cpu,
			MemoryBytes: cfg.memoryBytes,
			Pids:        cfg.pids,
			TmpBytes:    cfg.tmpBytes,
			OpenFiles:   cfg.openFiles,
		},
		Stdin:  bytes.NewReader(reqFrame),
		Stdout: out,
		Stderr: errTail,
	})

	rec.ran = true
	rec.res = res

	tail := lastBytes(redact(errTail.tail(stderrKeepBytes), secrets), stderrDetailBytes)
	details := map[string]any{"stderr": tail}

	// Classification order matters: the cause we triggered ourselves (output
	// overflow) wins over the cancellation it produced.
	if out.overflowed() {
		return nil, permanentDetails(codeProtocol,
			fmt.Sprintf("xflow.native: stdout exceeded max_output_bytes (%d)", cfg.maxOutputBytes), details)
	}
	if runErr != nil {
		switch {
		case errors.Is(tctx.Err(), context.DeadlineExceeded):
			return nil, permanentDetails(types.NodeTimeoutErrorCode,
				fmt.Sprintf("xflow.native: timed out after %v", cfg.timeout), details)
		case ctx.Err() != nil:
			return nil, ctx.Err()
		case errors.Is(runErr, sandbox.ErrUnsupported):
			return nil, permanent(codeSandboxUnavailable, "xflow.native: sandbox is not supported on this platform")
		default:
			// ErrUnavailable and any other infrastructure failure: retry,
			// possibly on another runner.
			return nil, transient(codeSandboxUnavailable, "xflow.native: sandbox failure: "+redact(runErr.Error(), secrets))
		}
	}
	if errors.Is(tctx.Err(), context.DeadlineExceeded) {
		return nil, permanentDetails(types.NodeTimeoutErrorCode,
			fmt.Sprintf("xflow.native: timed out after %v", cfg.timeout), details)
	}
	if res.OOMKilled {
		details["memory_limit_bytes"] = cfg.memoryBytes
		return nil, permanentDetails(codeOOM,
			fmt.Sprintf("xflow.native: process was killed after exceeding the memory limit (%d bytes)", cfg.memoryBytes), details)
	}
	if res.ExecFailed || res.ExitCode == 127 {
		// Diagnostics only: read from the installed file, so the same code serves
		// the in-memory and the streaming install paths.
		info := installedELFInfo(path)
		details["needed"] = append([]string{}, info.Needed...)
		if info.Interp != "" {
			details["interp"] = info.Interp
		}
		return nil, permanentDetails(codeExecFailed,
			"xflow.native: the binary could not be started (missing dynamic loader or shared library, or a bad executable)", details)
	}

	// A valid error frame is the guest's own verdict, whatever the exit code.
	body, frameErr := decodeSingleFrame(out.bytes(), cfg.maxOutputBytes)
	var resp responseFrame
	if frameErr == nil {
		resp, frameErr = parseResponse(body, invokeID)
	}
	if frameErr == nil && resp.Type == "error" {
		msg := redact(resp.Message, secrets)
		if resp.Retryable {
			e := transient(resp.Code, msg)
			e.Details = details
			return nil, e
		}
		return businessError(input, resp.Code, msg, details), nil
	}

	if res.ExitCode != 0 {
		details["exit_code"] = res.ExitCode
		if res.Signal != "" {
			details["signal"] = res.Signal
		}
		msg := fmt.Sprintf("xflow.native: process exited with code %d", res.ExitCode)
		if res.Signal != "" {
			msg = fmt.Sprintf("xflow.native: process was killed by %s", res.Signal)
		}
		return businessError(input, codeExitNonzero, msg, details), nil
	}
	if frameErr != nil {
		return nil, permanentDetails(codeProtocol, "xflow.native: invalid output frame: "+frameErr.Error(), details)
	}

	var data any
	if err := json.Unmarshal(resp.Data, &data); err != nil {
		return nil, permanentDetails(codeProtocol, "xflow.native: invalid result data: "+err.Error(), details)
	}
	m, ok := data.(map[string]any)
	if !ok {
		m = map[string]any{"result": data}
	}
	return &types.Output{Data: m}, nil
}

// businessError routes a guest-level failure to the error port.
func businessError(input *types.Input, code, message string, details map[string]any) *types.Output {
	data := map[string]any{"error": message, "code": code}
	for k, v := range details {
		data[k] = v
	}
	return &types.Output{
		Port:  "error",
		Data:  data,
		Error: &types.Error{Message: message, NodeName: input.NodeName, Timestamp: time.Now()},
	}
}

// buildEnv assembles the expression roots visible to the guest. It mirrors the
// roots the script node publishes, restricted to what this module can build
// without depending on exprx.
func buildEnv(input *types.Input) map[string]any {
	env := make(map[string]any, len(input.Data)+10)
	for k, v := range input.Data {
		env[k] = v
	}
	env["$input"] = input.Data
	env["$inputs"] = input.Inputs
	env["$vars"] = input.Vars
	env["$config"] = input.Config
	env["$params"] = input.Params
	env["$nodes"] = input.Nodes
	env["$execution"] = map[string]any{"id": input.ExecutionID}
	env["$workflow"] = map[string]any{"name": input.WorkflowName, "version": input.WorkflowVersion}
	return env
}

// projectRoots narrows env to the declared roots, with the same semantics as
// the script node: nothing declared keeps everything; $input is kept whole only
// when declared, and the flattened copies of $input are otherwise dropped.
func projectRoots(env map[string]any, declared []string) map[string]any {
	if len(declared) == 0 {
		return env
	}
	keep := make(map[string]bool, len(declared))
	for _, d := range declared {
		keep[d] = true
	}
	out := make(map[string]any, len(keep))
	for k, v := range env {
		if k == "$input" {
			continue
		}
		if keep[k] {
			out[k] = v
		}
	}
	if keep["$input"] {
		if v, ok := env["$input"]; ok {
			out["$input"] = v
		}
	}
	return out
}

// collectSecrets returns every non-empty string inside the credential values,
// longest first so a value that contains another is replaced whole.
func collectSecrets(v any) []string {
	set := map[string]struct{}{}
	var walk func(any)
	walk = func(x any) {
		switch t := x.(type) {
		case string:
			if t != "" {
				set[t] = struct{}{}
			}
		case map[string]any:
			for _, e := range t {
				walk(e)
			}
		case []any:
			for _, e := range t {
				walk(e)
			}
		case map[string]string:
			for _, e := range t {
				walk(e)
			}
		case []string:
			for _, e := range t {
				walk(e)
			}
		}
	}
	walk(v)
	out := make([]string, 0, len(set))
	for s := range set {
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool {
		if len(out[i]) != len(out[j]) {
			return len(out[i]) > len(out[j])
		}
		return out[i] < out[j]
	})
	return out
}

func redact(s string, secrets []string) string {
	for _, sec := range secrets {
		s = strings.ReplaceAll(s, sec, redacted)
	}
	return s
}

// boundedBuffer collects stdout up to limit bytes. The first write that would
// pass the limit sets the overflow flag and calls onOverflow (which kills the
// process); the excess is discarded.
type boundedBuffer struct {
	mu         sync.Mutex
	buf        bytes.Buffer
	limit      int64
	over       bool
	onOverflow func()
}

func (b *boundedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	if b.over {
		b.mu.Unlock()
		return len(p), nil
	}
	if int64(b.buf.Len()+len(p)) > b.limit {
		b.over = true
		cb := b.onOverflow
		b.mu.Unlock()
		if cb != nil {
			cb()
		}
		return len(p), nil
	}
	b.buf.Write(p)
	b.mu.Unlock()
	return len(p), nil
}

func (b *boundedBuffer) overflowed() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.over
}

func (b *boundedBuffer) bytes() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]byte(nil), b.buf.Bytes()...)
}

// tailBuffer keeps the last max bytes written to it.
type tailBuffer struct {
	mu  sync.Mutex
	buf []byte
	max int
}

func (t *tailBuffer) Write(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	n := len(p)
	if len(p) >= t.max {
		t.buf = append(t.buf[:0], p[len(p)-t.max:]...)
		return n, nil
	}
	t.buf = append(t.buf, p...)
	if over := len(t.buf) - t.max; over > 0 {
		t.buf = append(t.buf[:0], t.buf[over:]...)
	}
	return n, nil
}

// tail returns the last n bytes as valid UTF-8.
func (t *tailBuffer) tail(n int) string {
	t.mu.Lock()
	defer t.mu.Unlock()
	b := t.buf
	if len(b) > n {
		b = b[len(b)-n:]
	}
	return strings.ToValidUTF8(string(b), "?")
}

// lastBytes returns the last n bytes of s without splitting a UTF-8 sequence.
func lastBytes(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return strings.ToValidUTF8(s[len(s)-n:], "")
}

// errProbeStop ends an ArtifactStream probe after the first byte.
var errProbeStop = errors.New("native: probe complete")

type probeWriter struct{}

func (probeWriter) Write([]byte) (int, error) { return 0, errProbeStop }

// installArtifact makes the artifact available in the local cache and returns
// its path. It prefers the streaming resolver (input.ArtifactStream): the bytes
// go straight into the cache temp file and are never held as one slice. Without
// one it falls back to ArtifactCode, which returns the whole binary in memory.
func (n *NativeNode) installArtifact(ctx context.Context, input *types.Input, cfg *config) (string, *types.ClassifiedError) {
	if input.HasArtifactStream() {
		return n.installArtifactStream(ctx, input, cfg)
	}
	if !input.HasArtifactResolver() {
		return "", permanent(codeArtifactUnavail, "xflow.native: artifact_digest is set but no artifact resolver is configured")
	}
	bin, err := input.ArtifactCode(ctx, cfg.digest)
	if err != nil {
		return "", transient(codeArtifactFetch, fmt.Sprintf("xflow.native: failed to fetch artifact %s: %v", cfg.digest, err))
	}
	if len(bin) == 0 {
		return "", permanent(codeArtifactUnavail, fmt.Sprintf("xflow.native: artifact %s is empty or unavailable", cfg.digest))
	}
	info, err := ValidateELF(bin)
	if err != nil {
		return "", permanent(codeArtifactInvalid, "xflow.native: "+err.Error())
	}
	if info.Arch != n.arch() {
		return "", permanent(codeArtifactInvalid,
			fmt.Sprintf("xflow.native: artifact architecture %s does not match runner architecture %s", info.Arch, n.arch()))
	}
	path, err := materialize(n.opts.CacheDir, cfg.hexDigest, bin)
	if err != nil {
		if errors.Is(err, errDigestMismatch) {
			return "", permanent(codeArtifactInvalid, "xflow.native: artifact bytes do not match "+cfg.digest)
		}
		return "", transient("native.cache", "xflow.native: failed to materialize artifact: "+err.Error())
	}
	return path, nil
}

// validateInstalled is the ELF and architecture check shared by a fresh install
// and a cache hit.
func (n *NativeNode) validateInstalled(f *os.File) error {
	info, err := ValidateELFAt(f)
	if err != nil {
		return &artifactInvalidError{err}
	}
	if info.Arch != n.arch() {
		return &artifactInvalidError{fmt.Errorf("artifact architecture %s does not match runner architecture %s", info.Arch, n.arch())}
	}
	return nil
}

// artifactFetchError marks a failure of the resolver itself (network, store,
// digest mismatch inside the store), as opposed to a local cache problem.
type artifactFetchError struct{ error }

// artifactInvalidError marks a failure that retrying cannot fix.
type artifactInvalidError struct{ error }

func (n *NativeNode) installArtifactStream(ctx context.Context, input *types.Input, cfg *config) (string, *types.ClassifiedError) {
	// Authorization probe. The server's per-namespace artifact check runs when
	// the runner's read-through cache fetches the object, and that cache is
	// partitioned by namespace, so asking for the first byte makes this
	// namespace pass (or fail) that check even when another namespace already
	// installed the same binary in the native cache below. After the first
	// fetch it costs one small read. The native cache is keyed by digest alone,
	// so skipping the probe would hand any namespace that knows a digest the
	// binary another one uploaded.
	err := input.ArtifactStream(ctx, cfg.digest, probeWriter{})
	if err != nil && !errors.Is(err, errProbeStop) {
		return "", transient(codeArtifactFetch, fmt.Sprintf("xflow.native: failed to fetch artifact %s: %v", cfg.digest, err))
	}
	if err == nil {
		return "", permanent(codeArtifactUnavail, fmt.Sprintf("xflow.native: artifact %s is empty or unavailable", cfg.digest))
	}

	final := filepath.Join(n.opts.CacheDir, "native", cfg.hexDigest)
	if cachedFileOK(final, cfg.hexDigest, &n.verified, func(f *os.File) error { return n.validateInstalled(f) }) {
		return final, nil
	}

	path, err := materializeStream(n.opts.CacheDir, cfg.hexDigest,
		func(w io.Writer) error {
			if err := input.ArtifactStream(ctx, cfg.digest, w); err != nil {
				return &artifactFetchError{err}
			}
			return nil
		},
		n.validateInstalled)
	if err != nil {
		var invalid *artifactInvalidError
		var fetchErr *artifactFetchError
		switch {
		case errors.Is(err, errDigestMismatch):
			return "", permanent(codeArtifactInvalid, "xflow.native: artifact bytes do not match "+cfg.digest)
		case errors.As(err, &invalid):
			return "", permanent(codeArtifactInvalid, "xflow.native: "+invalid.Error())
		case errors.As(err, &fetchErr):
			return "", transient(codeArtifactFetch, fmt.Sprintf("xflow.native: failed to fetch artifact %s: %v", cfg.digest, err))
		default:
			return "", transient("native.cache", "xflow.native: failed to materialize artifact: "+err.Error())
		}
	}
	return path, nil
}

// installedELFInfo reads the loader and library list of an installed binary for
// diagnostics. A failure yields the zero value.
func installedELFInfo(path string) ELFInfo {
	f, err := os.Open(path)
	if err != nil {
		return ELFInfo{}
	}
	defer f.Close()
	info, _ := ValidateELFAt(f)
	return info
}
