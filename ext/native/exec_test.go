package native

import (
	"context"
	"debug/elf"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/xbcio/xflow/ext/native/sandbox"
	"github.com/xbcio/xflow/types"
)

type runFn = func(context.Context, sandbox.Spec, []byte) (sandbox.Result, error)

func classified(t *testing.T, err error, code string, permanent bool) *types.ClassifiedError {
	t.Helper()
	var ce *types.ClassifiedError
	if !errors.As(err, &ce) {
		t.Fatalf("err = %v (%T), want ClassifiedError %s", err, err, code)
	}
	if ce.Code != code || ce.Permanent != permanent || ce.Retryable == permanent {
		t.Fatalf("got code=%s permanent=%v retryable=%v, want %s permanent=%v (%s)", ce.Code, ce.Permanent, ce.Retryable, code, permanent, ce.Message)
	}
	return ce
}

func okReply(t testing.TB, data any) runFn {
	return reply(t, map[string]any{"type": "result", "id": "1", "data": data})
}

func TestExecuteSuccess(t *testing.T) {
	h := newHarness(t, staticAMD64(), Ceilings{}, okReply(t, map[string]any{"sum": 3}))
	ctx, coll := types.WithArtifactUseCollector(context.Background())
	in := h.input(map[string]any{
		"args":      []any{"--flag", "a b; rm -rf /"},
		"env":       map[string]any{"MODE": "fast"},
		"resources": map[string]any{"cpu": 2, "memory": "128Mi", "pids": 10, "tmp": "8Mi", "open_files": 32},
	})
	out, err := h.node.Execute(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	if out.Port != "" || out.Data["sum"] != float64(3) && out.Data["sum"] != 3 {
		t.Fatalf("out = %+v", out)
	}
	spec := h.fake.spec
	if strings.Join(spec.Args, "|") != "--flag|a b; rm -rf /" || strings.Join(spec.Env, "|") != "MODE=fast" {
		t.Fatalf("argv/env: %v %v", spec.Args, spec.Env)
	}
	if spec.Limits != (sandbox.Limits{CPU: 2, MemoryBytes: 128 << 20, Pids: 10, TmpBytes: 8 << 20, OpenFiles: 32}) {
		t.Fatalf("limits %+v", spec.Limits)
	}
	info, err := os.Stat(spec.BinaryPath)
	if err != nil || info.Mode().Perm() != 0o500 || !strings.HasPrefix(spec.BinaryPath, filepath.Join(h.node.opts.CacheDir, "native")) {
		t.Fatalf("binary path %s: %v %v", spec.BinaryPath, info, err)
	}
	if uses := coll.Uses(); len(uses) != 1 || uses[0].Node != "n1" || uses[0].Digest != digestOf(h.bin) {
		t.Fatalf("artifact uses %+v", uses)
	}

	// The request on stdin is one valid invoke frame.
	body, err := decodeSingleFrame(h.fake.stdin, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	var req map[string]any
	if err := json.Unmarshal(body, &req); err != nil {
		t.Fatal(err)
	}
	if req["type"] != "invoke" || req["id"] != "1" {
		t.Fatalf("frame %v", req)
	}
	if req["input"].(map[string]any)["x"] != float64(1) {
		t.Fatalf("input %v", req["input"])
	}
}

func TestExecuteWrapsNonObjectResult(t *testing.T) {
	h := newHarness(t, staticAMD64(), Ceilings{}, okReply(t, []int{1, 2}))
	out, err := h.node.Execute(context.Background(), h.input(nil))
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := out.Data["result"]; !ok {
		t.Fatalf("out = %+v", out)
	}
}

func TestExecuteRootsProjection(t *testing.T) {
	h := newHarness(t, staticAMD64(), Ceilings{}, okReply(t, map[string]any{}))
	in := h.input(map[string]any{"roots": []any{"x"}})
	if _, err := h.node.Execute(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	body, _ := decodeSingleFrame(h.fake.stdin, 1<<20)
	var req struct{ Input map[string]any }
	_ = json.Unmarshal(body, &req)
	if len(req.Input) != 1 || req.Input["x"] != float64(1) {
		t.Fatalf("projected input %v", req.Input)
	}
}

func TestExecuteCredentialsOnlyInFrame(t *testing.T) {
	const secret = "s3cr3t-token-value"
	h := newHarness(t, staticAMD64(), Ceilings{}, okReply(t, map[string]any{}))
	in := h.input(map[string]any{"credentials": []any{"api"}, "env": map[string]any{"PLAIN": "v"}, "args": []any{"-x"}})
	in.SetCredentialResolver(func(_ namespaceT, name string) map[string]any {
		if name == "api" {
			return map[string]any{"token": secret}
		}
		return nil
	})
	if _, err := h.node.Execute(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	for _, s := range append(append([]string{}, h.fake.spec.Env...), h.fake.spec.Args...) {
		if strings.Contains(s, secret) {
			t.Fatalf("credential leaked into env/argv: %q", s)
		}
	}
	body, _ := decodeSingleFrame(h.fake.stdin, 1<<20)
	var req struct {
		Credentials map[string]map[string]any
	}
	_ = json.Unmarshal(body, &req)
	if req.Credentials["api"]["token"] != secret {
		t.Fatalf("credentials not in frame: %v", req.Credentials)
	}
}

func TestExecuteMissingCredential(t *testing.T) {
	h := newHarness(t, staticAMD64(), Ceilings{}, okReply(t, map[string]any{}))
	_, err := h.node.Execute(context.Background(), h.input(map[string]any{"credentials": []any{"nope"}}))
	classified(t, err, codeCredentials, true)
	if h.fake.calls != 0 {
		t.Fatal("sandbox ran without credentials")
	}
}

func TestExecuteRejectsBeforeRunning(t *testing.T) {
	h := newHarness(t, staticAMD64(), Ceilings{MemoryBytes: 64 << 20}, okReply(t, map[string]any{}))
	_, err := h.node.Execute(context.Background(), h.input(map[string]any{"resources": map[string]any{"memory": "1Gi"}}))
	classified(t, err, codeLimitExceeded, true)
	_, err = h.node.Execute(context.Background(), h.input(map[string]any{"mode": "reactor"}))
	classified(t, err, codeModeUnsupported, true)
	if h.fake.calls != 0 {
		t.Fatal("sandbox ran for a rejected request")
	}
}

func TestExecuteNoSandbox(t *testing.T) {
	n := newHandler(Options{CacheDir: t.TempDir()})
	n.goarch = "amd64"
	h := &harness{bin: staticAMD64()}
	_, err := n.Execute(context.Background(), h.input(nil))
	classified(t, err, codeSandboxUnavailable, true)
}

func TestExecuteArtifactErrors(t *testing.T) {
	h := newHarness(t, staticAMD64(), Ceilings{}, okReply(t, map[string]any{}))

	t.Run("no resolver", func(t *testing.T) {
		in := &types.Input{Params: map[string]any{"artifact_digest": digestOf(h.bin), "mode": "command"}}
		_, err := h.node.Execute(context.Background(), in)
		classified(t, err, codeArtifactUnavail, true)
	})
	t.Run("fetch error is transient", func(t *testing.T) {
		in := h.input(nil)
		in.SetArtifactCodeResolver(func(context.Context, string) ([]byte, error) { return nil, errors.New("boom") })
		_, err := h.node.Execute(context.Background(), in)
		classified(t, err, codeArtifactFetch, false)
	})
	t.Run("not elf", func(t *testing.T) {
		bad := newHarness(t, []byte("#!/bin/sh\n"), Ceilings{}, okReply(t, map[string]any{}))
		_, err := bad.node.Execute(context.Background(), bad.input(nil))
		classified(t, err, codeArtifactInvalid, true)
	})
	t.Run("arch mismatch", func(t *testing.T) {
		arm := newHarness(t, buildELF(elf.EM_AARCH64, elf.ET_EXEC, ""), Ceilings{}, okReply(t, map[string]any{}))
		_, err := arm.node.Execute(context.Background(), arm.input(nil))
		ce := classified(t, err, codeArtifactInvalid, true)
		if !strings.Contains(ce.Message, "arm64") {
			t.Fatalf("message %q", ce.Message)
		}
	})
	t.Run("digest mismatch", func(t *testing.T) {
		in := h.input(map[string]any{"artifact_digest": digestOf([]byte("something else"))})
		_, err := h.node.Execute(context.Background(), in)
		classified(t, err, codeArtifactInvalid, true)
	})
	if h.fake.calls != 0 {
		t.Fatal("sandbox ran despite artifact errors")
	}
}

func TestExecuteErrorMapping(t *testing.T) {
	dyn := buildELF(elf.EM_X86_64, elf.ET_DYN, "/lib64/ld-linux-x86-64.so.2", "libfoo.so.1")

	t.Run("timeout", func(t *testing.T) {
		h := newHarness(t, staticAMD64(), Ceilings{}, func(ctx context.Context, _ sandbox.Spec, _ []byte) (sandbox.Result, error) {
			<-ctx.Done()
			return sandbox.Result{ExitCode: -1, Signal: "SIGKILL"}, ctx.Err()
		})
		start := time.Now()
		_, err := h.node.Execute(context.Background(), h.input(map[string]any{"timeout": "50ms"}))
		classified(t, err, types.NodeTimeoutErrorCode, true)
		if time.Since(start) > 5*time.Second {
			t.Fatal("timeout not enforced")
		}
	})
	t.Run("caller cancel is not a timeout", func(t *testing.T) {
		h := newHarness(t, staticAMD64(), Ceilings{}, func(ctx context.Context, _ sandbox.Spec, _ []byte) (sandbox.Result, error) {
			<-ctx.Done()
			return sandbox.Result{}, ctx.Err()
		})
		ctx, cancel := context.WithCancel(context.Background())
		go func() { time.Sleep(20 * time.Millisecond); cancel() }()
		_, err := h.node.Execute(ctx, h.input(nil))
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("oom", func(t *testing.T) {
		h := newHarness(t, staticAMD64(), Ceilings{}, func(context.Context, sandbox.Spec, []byte) (sandbox.Result, error) {
			return sandbox.Result{ExitCode: -1, Signal: "SIGKILL", OOMKilled: true}, nil
		})
		_, err := h.node.Execute(context.Background(), h.input(nil))
		classified(t, err, codeOOM, true)
	})
	t.Run("exec failed with needed libs", func(t *testing.T) {
		h := newHarness(t, dyn, Ceilings{}, func(_ context.Context, spec sandbox.Spec, _ []byte) (sandbox.Result, error) {
			_, _ = spec.Stderr.Write([]byte("error while loading shared libraries: libfoo.so.1\n"))
			return sandbox.Result{ExitCode: 127, ExecFailed: true}, nil
		})
		_, err := h.node.Execute(context.Background(), h.input(nil))
		ce := classified(t, err, codeExecFailed, true)
		needed, _ := ce.Details["needed"].([]string)
		if len(needed) != 1 || needed[0] != "libfoo.so.1" {
			t.Fatalf("needed = %v", ce.Details["needed"])
		}
		if !strings.Contains(ce.Details["stderr"].(string), "libfoo.so.1") || ce.Details["interp"] != "/lib64/ld-linux-x86-64.so.2" {
			t.Fatalf("details %v", ce.Details)
		}
	})
	t.Run("exit 127 without flag", func(t *testing.T) {
		h := newHarness(t, staticAMD64(), Ceilings{}, func(context.Context, sandbox.Spec, []byte) (sandbox.Result, error) {
			return sandbox.Result{ExitCode: 127}, nil
		})
		_, err := h.node.Execute(context.Background(), h.input(nil))
		classified(t, err, codeExecFailed, true)
	})
	t.Run("exit nonzero is a business error", func(t *testing.T) {
		h := newHarness(t, staticAMD64(), Ceilings{}, func(_ context.Context, spec sandbox.Spec, _ []byte) (sandbox.Result, error) {
			_, _ = spec.Stderr.Write([]byte("panic: nope"))
			return sandbox.Result{ExitCode: 3}, nil
		})
		out, err := h.node.Execute(context.Background(), h.input(nil))
		if err != nil {
			t.Fatal(err)
		}
		if out.Port != "error" || out.Data["code"] != codeExitNonzero || out.Data["exit_code"] != 3 ||
			out.Data["stderr"] != "panic: nope" || out.Error == nil {
			t.Fatalf("out = %+v", out)
		}
	})
	t.Run("killed by signal is a business error", func(t *testing.T) {
		h := newHarness(t, staticAMD64(), Ceilings{}, func(context.Context, sandbox.Spec, []byte) (sandbox.Result, error) {
			return sandbox.Result{ExitCode: -1, Signal: "SIGSYS"}, nil
		})
		out, err := h.node.Execute(context.Background(), h.input(nil))
		if err != nil || out.Port != "error" || out.Data["signal"] != "SIGSYS" {
			t.Fatalf("out=%+v err=%v", out, err)
		}
	})
	t.Run("result frame with nonzero exit", func(t *testing.T) {
		ok := okReply(t, map[string]any{})
		h := newHarness(t, staticAMD64(), Ceilings{}, func(ctx context.Context, s sandbox.Spec, in []byte) (sandbox.Result, error) {
			res, err := ok(ctx, s, in)
			res.ExitCode = 1
			return res, err
		})
		out, err := h.node.Execute(context.Background(), h.input(nil))
		if err != nil || out.Port != "error" || out.Data["code"] != codeExitNonzero {
			t.Fatalf("out=%+v err=%v", out, err)
		}
	})
	t.Run("guest error frame", func(t *testing.T) {
		h := newHarness(t, staticAMD64(), Ceilings{}, reply(t, map[string]any{"type": "error", "id": "1", "code": "bad_input", "message": "x is required"}))
		out, err := h.node.Execute(context.Background(), h.input(nil))
		if err != nil || out.Port != "error" || out.Data["code"] != "bad_input" || out.Data["error"] != "x is required" {
			t.Fatalf("out=%+v err=%v", out, err)
		}
	})
	t.Run("retryable guest error", func(t *testing.T) {
		h := newHarness(t, staticAMD64(), Ceilings{}, reply(t, map[string]any{"type": "error", "id": "1", "code": "busy", "message": "try later", "retryable": true}))
		_, err := h.node.Execute(context.Background(), h.input(nil))
		classified(t, err, "busy", false)
	})
	t.Run("output over limit", func(t *testing.T) {
		h := newHarness(t, staticAMD64(), Ceilings{}, func(ctx context.Context, spec sandbox.Spec, _ []byte) (sandbox.Result, error) {
			_, _ = spec.Stdout.Write(make([]byte, 2000))
			<-ctx.Done() // the node must kill the process by cancelling ctx
			return sandbox.Result{ExitCode: -1, Signal: "SIGKILL"}, ctx.Err()
		})
		_, err := h.node.Execute(context.Background(), h.input(map[string]any{"max_output_bytes": 1000}))
		classified(t, err, codeProtocol, true)
	})
	t.Run("output split across writes over limit", func(t *testing.T) {
		h := newHarness(t, staticAMD64(), Ceilings{}, func(ctx context.Context, spec sandbox.Spec, _ []byte) (sandbox.Result, error) {
			for i := 0; i < 5; i++ {
				_, _ = spec.Stdout.Write(make([]byte, 300))
			}
			return sandbox.Result{}, nil
		})
		_, err := h.node.Execute(context.Background(), h.input(map[string]any{"max_output_bytes": 1000}))
		classified(t, err, codeProtocol, true)
	})
	for name, raw := range map[string][]byte{
		"empty stdout":    nil,
		"garbage":         []byte("hello"),
		"bad json body":   append([]byte{0, 0, 0, 3}, "{{{"...),
		"trailing bytes":  nil, // filled below
		"declared length": {0xff, 0xff, 0xff, 0xff},
	} {
		raw := raw
		if name == "trailing bytes" {
			f, _ := encodeFrame(map[string]any{"type": "result", "id": "1", "data": map[string]any{}})
			raw = append(f, 'x')
		}
		t.Run("protocol "+name, func(t *testing.T) {
			h := newHarness(t, staticAMD64(), Ceilings{}, func(_ context.Context, spec sandbox.Spec, _ []byte) (sandbox.Result, error) {
				_, _ = spec.Stdout.Write(raw)
				return sandbox.Result{}, nil
			})
			_, err := h.node.Execute(context.Background(), h.input(nil))
			classified(t, err, codeProtocol, true)
		})
	}
	t.Run("sandbox unavailable is transient", func(t *testing.T) {
		h := newHarness(t, staticAMD64(), Ceilings{}, func(context.Context, sandbox.Spec, []byte) (sandbox.Result, error) {
			return sandbox.Result{}, errors.Join(sandbox.ErrUnavailable, errors.New("cgroup write failed"))
		})
		_, err := h.node.Execute(context.Background(), h.input(nil))
		classified(t, err, codeSandboxUnavailable, false)
	})
	t.Run("unsupported platform is permanent", func(t *testing.T) {
		h := newHarness(t, staticAMD64(), Ceilings{}, func(context.Context, sandbox.Spec, []byte) (sandbox.Result, error) {
			return sandbox.Result{}, sandbox.ErrUnsupported
		})
		_, err := h.node.Execute(context.Background(), h.input(nil))
		classified(t, err, codeSandboxUnavailable, true)
	})
}

func TestExecuteRedactsCredentialsFromStderr(t *testing.T) {
	const secret = "hunter2-very-secret"
	h := newHarness(t, staticAMD64(), Ceilings{}, func(_ context.Context, spec sandbox.Spec, _ []byte) (sandbox.Result, error) {
		_, _ = spec.Stderr.Write([]byte("auth failed for token " + secret + " (retry " + secret + ")"))
		return sandbox.Result{ExitCode: 1}, nil
	})
	in := h.input(map[string]any{"credentials": []any{"api"}})
	in.SetCredentialResolver(func(_ namespaceT, _ string) map[string]any {
		return map[string]any{"token": secret, "nested": []any{"x" + secret}}
	})
	out, err := h.node.Execute(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(out)
	if strings.Contains(string(raw), secret) {
		t.Fatalf("secret in output: %s", raw)
	}
	if !strings.Contains(out.Data["stderr"].(string), redacted) {
		t.Fatalf("stderr = %v", out.Data["stderr"])
	}
}

func TestExecuteRedactsGuestErrorMessage(t *testing.T) {
	const secret = "topsecretvalue"
	h := newHarness(t, staticAMD64(), Ceilings{}, reply(t, map[string]any{"type": "error", "id": "1", "code": "c", "message": "failed with " + secret}))
	in := h.input(map[string]any{"credentials": []any{"api"}})
	in.SetCredentialResolver(func(_ namespaceT, _ string) map[string]any { return map[string]any{"k": secret} })
	out, err := h.node.Execute(context.Background(), in)
	if err != nil || strings.Contains(out.Data["error"].(string), secret) {
		t.Fatalf("out=%+v err=%v", out, err)
	}
}

func TestStderrTail(t *testing.T) {
	h := newHarness(t, staticAMD64(), Ceilings{}, func(_ context.Context, spec sandbox.Spec, _ []byte) (sandbox.Result, error) {
		// 200 KiB of noise, then a recognizable end marker.
		for i := 0; i < 200; i++ {
			_, _ = spec.Stderr.Write([]byte(strings.Repeat("a", 1024)))
		}
		_, _ = spec.Stderr.Write([]byte("THE-END"))
		return sandbox.Result{ExitCode: 2}, nil
	})
	out, err := h.node.Execute(context.Background(), h.input(nil))
	if err != nil {
		t.Fatal(err)
	}
	s := out.Data["stderr"].(string)
	if len(s) > stderrDetailBytes || !strings.HasSuffix(s, "THE-END") {
		t.Fatalf("stderr len=%d suffix=%q", len(s), s[len(s)-10:])
	}
	tb := &tailBuffer{max: 10}
	_, _ = tb.Write([]byte("0123456789abcdef"))
	_, _ = tb.Write([]byte("XY"))
	if got := tb.tail(100); got != "89abcdefXY" {
		t.Fatalf("tail = %q", got)
	}
}

func TestEnvDoesNotInheritRunner(t *testing.T) {
	t.Setenv("RUNNER_SECRET", "leak")
	h := newHarness(t, staticAMD64(), Ceilings{}, okReply(t, map[string]any{}))
	if _, err := h.node.Execute(context.Background(), h.input(nil)); err != nil {
		t.Fatal(err)
	}
	if len(h.fake.spec.Env) != 0 {
		t.Fatalf("env = %v", h.fake.spec.Env)
	}
}
