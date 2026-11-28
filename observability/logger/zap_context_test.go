package logger

import (
	"context"
	"testing"

	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/namespace"
)

func traceContext() (context.Context, trace.SpanContext) {
	traceID, _ := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	spanID, _ := trace.SpanIDFromHex("00f067aa0ba902b7")
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: trace.FlagsSampled,
	})
	ctx := trace.ContextWithSpanContext(context.Background(), sc)
	return namespace.WithNamespace(ctx, namespace.Namespace("tenant-a")), sc
}

// TestZapLoggerContextMethodsAttachFields pins the ctx-aware surface: the
// namespace and the OTel trace/span identity are appended automatically, so an
// engine lifecycle log is correlatable without every call site repeating them.
func TestZapLoggerContextMethodsAttachFields(t *testing.T) {
	var _ engine.ContextLogger = ZapLogger{}

	core, observed := observer.New(zapcore.DebugLevel)
	log := NewZapLogger(zap.New(core))
	ctx, sc := traceContext()

	log.DebugContext(ctx, "debug ctx", "node", "a")
	log.InfoContext(ctx, "info ctx")
	log.WarnContext(ctx, "warn ctx")
	log.ErrorContext(ctx, "error ctx")

	entries := observed.All()
	if len(entries) != 4 {
		t.Fatalf("entry count = %d, want 4", len(entries))
	}
	for i, entry := range entries {
		fields := entry.ContextMap()
		if got, want := fields["namespace"], "tenant-a"; got != want {
			t.Errorf("entry[%d] namespace = %v, want %v", i, got, want)
		}
		if got, want := fields["trace_id"], sc.TraceID().String(); got != want {
			t.Errorf("entry[%d] trace_id = %v, want %v", i, got, want)
		}
		if got, want := fields["span_id"], sc.SpanID().String(); got != want {
			t.Errorf("entry[%d] span_id = %v, want %v", i, got, want)
		}
	}
	if got := entries[0].ContextMap()["node"]; got != "a" {
		t.Errorf("debug ctx node field = %v, want a", got)
	}
}

// TestZapLoggerContextMethodsDoNotDuplicateCallerFields pins the no-duplicate
// rule: a caller that already supplies namespace/trace_id/span_id owns those
// keys, because a duplicate JSON key is silently collapsed by log shippers and
// would misreport which value was recorded.
func TestZapLoggerContextMethodsDoNotDuplicateCallerFields(t *testing.T) {
	core, observed := observer.New(zapcore.DebugLevel)
	log := NewZapLogger(zap.New(core))
	ctx, sc := traceContext()

	log.InfoContext(ctx, "explicit fields",
		"namespace", "explicit-ns",
		"trace_id", "explicit-trace",
		"span_id", "explicit-span")

	entries := observed.All()
	if len(entries) != 1 {
		t.Fatalf("entry count = %d, want 1", len(entries))
	}
	fields := entries[0].ContextMap()
	if got := fields["namespace"]; got != "explicit-ns" {
		t.Errorf("namespace = %v, want explicit-ns", got)
	}
	if got := fields["trace_id"]; got != "explicit-trace" {
		t.Errorf("trace_id = %v, want explicit-trace", got)
	}
	if got := fields["span_id"]; got != "explicit-span" {
		t.Errorf("span_id = %v, want explicit-span", got)
	}
	if got := entries[0].Context; len(got) != 3 {
		t.Errorf("field count = %d, want 3 (no duplicate keys): %v", len(got), got)
	}
	// The explicit values must not have been joined by the ctx's ids either.
	for _, field := range entries[0].Context {
		if field.Key == "trace_id" && field.String == sc.TraceID().String() {
			t.Errorf("trace_id field was overwritten by the ctx's %s", sc.TraceID())
		}
	}
}

// TestZapLoggerContextMethodsSkipInvalidSpan pins the IsValid gate: a context
// with no (or an invalid) span must not emit zero trace/span ids that look like
// correlation but correlate to nothing.
func TestZapLoggerContextMethodsSkipInvalidSpan(t *testing.T) {
	core, observed := observer.New(zapcore.DebugLevel)
	log := NewZapLogger(zap.New(core))
	ctx := namespace.WithNamespace(context.Background(), namespace.Default)

	log.InfoContext(ctx, "no span")

	entries := observed.All()
	if len(entries) != 1 {
		t.Fatalf("entry count = %d, want 1", len(entries))
	}
	fields := entries[0].ContextMap()
	if _, ok := fields["trace_id"]; ok {
		t.Errorf("trace_id present for an invalid span: %v", fields["trace_id"])
	}
	if _, ok := fields["span_id"]; ok {
		t.Errorf("span_id present for an invalid span: %v", fields["span_id"])
	}
	if got := fields["namespace"]; got != string(namespace.Default) {
		t.Errorf("namespace = %v, want %v", got, namespace.Default)
	}
}
