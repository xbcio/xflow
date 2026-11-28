package engine

import (
	"context"
	"testing"
)

// loggingRecorder records the last logging call. The two wrapper types below
// exist because Go interfaces are satisfied by the method SET of a type: a
// single type with both Logger and ContextLogger methods would make every
// instance context-aware, so the fallback branch could never be exercised.
type loggingRecorder struct {
	method  string
	message string
	ctx     context.Context
}

// plainLogger is a plain engine.Logger: it deliberately does NOT implement
// ContextLogger.
type plainLogger struct{ rec *loggingRecorder }

func (l plainLogger) Debug(msg string, _ ...any) { l.rec.method = "debug"; l.rec.message = msg }
func (l plainLogger) Debugf(string, ...any)      { l.rec.method = "debugf" }
func (l plainLogger) Info(msg string, _ ...any)  { l.rec.method = "info"; l.rec.message = msg }
func (l plainLogger) Infof(string, ...any)       { l.rec.method = "infof" }
func (l plainLogger) Warn(msg string, _ ...any)  { l.rec.method = "warn"; l.rec.message = msg }
func (l plainLogger) Warnf(string, ...any)       { l.rec.method = "warnf" }
func (l plainLogger) Error(msg string, _ ...any) { l.rec.method = "error"; l.rec.message = msg }
func (l plainLogger) Errorf(string, ...any)      { l.rec.method = "errorf" }
func (l plainLogger) Panic(msg string, _ ...any) { l.rec.method = "panic"; l.rec.message = msg }
func (l plainLogger) Panicf(string, ...any)      { l.rec.method = "panicf" }

// contextAwareLogger adds the ContextLogger surface on top of plainLogger.
type contextAwareLogger struct{ plainLogger }

func (l contextAwareLogger) DebugContext(ctx context.Context, msg string, _ ...any) {
	l.rec.method, l.rec.message, l.rec.ctx = "debug_ctx", msg, ctx
}
func (l contextAwareLogger) InfoContext(ctx context.Context, msg string, _ ...any) {
	l.rec.method, l.rec.message, l.rec.ctx = "info_ctx", msg, ctx
}
func (l contextAwareLogger) WarnContext(ctx context.Context, msg string, _ ...any) {
	l.rec.method, l.rec.message, l.rec.ctx = "warn_ctx", msg, ctx
}
func (l contextAwareLogger) ErrorContext(ctx context.Context, msg string, _ ...any) {
	l.rec.method, l.rec.message, l.rec.ctx = "error_ctx", msg, ctx
}

type ctxKey string

// TestEngineLogHelpersPreferContextLogger proves the capability check is a real
// switch: a Logger that also implements ContextLogger receives the context,
// while one that does not still logs through the older methods.
func TestEngineLogHelpersPreferContextLogger(t *testing.T) {
	ctx := context.WithValue(context.Background(), ctxKey("k"), "v")

	plainRec := &loggingRecorder{}
	eng := New(newFakeState(), &fakeQueue{}, WithLogger(plainLogger{rec: plainRec}))
	eng.logWarn(ctx, "plain warning")
	if plainRec.method != "warn" || plainRec.message != "plain warning" {
		t.Fatalf("plain logger method=%q message=%q, want warn/plain warning", plainRec.method, plainRec.message)
	}

	awareRec := &loggingRecorder{}
	eng = New(newFakeState(), &fakeQueue{}, WithLogger(contextAwareLogger{plainLogger{rec: awareRec}}))
	eng.logError(ctx, "aware error")
	if awareRec.method != "error_ctx" || awareRec.message != "aware error" {
		t.Fatalf("context logger method=%q message=%q, want error_ctx/aware error", awareRec.method, awareRec.message)
	}
	if got := awareRec.ctx.Value(ctxKey("k")); got != "v" {
		t.Fatalf("context logger received ctx value %v, want v", got)
	}
}

// TestEngineLogHelpersTolerateNilLogger pins the invariant every call site
// relies on: no logger is a supported configuration, not a panic.
func TestEngineLogHelpersTolerateNilLogger(t *testing.T) {
	eng := New(newFakeState(), &fakeQueue{})
	ctx := context.Background()
	eng.logDebug(ctx, "debug")
	eng.logInfo(ctx, "info")
	eng.logWarn(ctx, "warn")
	eng.logError(ctx, "error")
}
