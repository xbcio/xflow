package native

import (
	"context"
	"errors"
	"time"

	"github.com/xbcio/xflow/ext/native/sandbox"
	"github.com/xbcio/xflow/types"
)

// Observer receives one record per xflow.native invocation. Its signature uses
// only primitive types so a metrics package can implement it without importing
// this module.
//
// outcome is one of: ok, guest_error, timeout, oom, canceled, limit_exceeded,
// exec_failed, protocol, invalid, artifact, sandbox, error. duration is the
// whole Execute call. cpu, memoryPeak and oomKilled come from the sandbox and
// are zero when no guest ran.
type Observer interface {
	OnNativeInvocation(ctx context.Context, mode, outcome string, duration, cpu time.Duration, memoryPeak int64, oomKilled bool)
}

// runRecord carries what execute learned that the observer needs.
type runRecord struct {
	mode string
	ran  bool
	res  sandbox.Result
}

func (n *NativeNode) observe(ctx context.Context, start time.Time, rec *runRecord, out *types.Output, err error) {
	if n.opts.Observer == nil {
		return
	}
	mode := rec.mode
	if mode == "" {
		mode = "unknown"
	}
	var cpu time.Duration
	var peak int64
	var oom bool
	if rec.ran {
		cpu, peak, oom = rec.res.CPUUsage, rec.res.MemoryPeak, rec.res.OOMKilled
	}
	n.opts.Observer.OnNativeInvocation(ctx, mode, outcomeOf(out, err), time.Since(start), cpu, peak, oom)
}

func outcomeOf(out *types.Output, err error) string {
	if err == nil {
		if out != nil && out.Port == "error" {
			return "guest_error"
		}
		return "ok"
	}
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	var ce *types.ClassifiedError
	if !errors.As(err, &ce) {
		return "error"
	}
	switch ce.Code {
	case types.NodeTimeoutErrorCode:
		return "timeout"
	case codeOOM:
		return "oom"
	case codeLimitExceeded:
		return "limit_exceeded"
	case codeExecFailed:
		return "exec_failed"
	case codeProtocol:
		return "protocol"
	case codeInvalidParams, codeModeUnsupported, codeCredentials:
		return "invalid"
	case codeArtifactInvalid, codeArtifactUnavail, codeArtifactFetch, "native.cache":
		return "artifact"
	case codeSandboxUnavailable:
		return "sandbox"
	}
	return "error"
}
