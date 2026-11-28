package logger

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/namespace"
)

var _ engine.ContextLogger = ZapLogger{}

// ZapLogger adapts a zap logger to engine.Logger.
type ZapLogger struct {
	logger *zap.Logger
}

// NewZapLogger returns a zap-backed structured logger adapter. A nil logger
// falls back to zap.NewNop().
func NewZapLogger(logger *zap.Logger) ZapLogger {
	if logger == nil {
		logger = zap.NewNop()
	}
	return ZapLogger{logger: logger}
}

func (l ZapLogger) Error(msg string, args ...any) { l.logger.Error(msg, zapFields(args...)...) }
func (l ZapLogger) Warn(msg string, args ...any)  { l.logger.Warn(msg, zapFields(args...)...) }
func (l ZapLogger) Info(msg string, args ...any)  { l.logger.Info(msg, zapFields(args...)...) }
func (l ZapLogger) Debug(msg string, args ...any) { l.logger.Debug(msg, zapFields(args...)...) }
func (l ZapLogger) Panic(msg string, args ...any) { l.logger.Panic(msg, zapFields(args...)...) }

// The ContextLogger methods attach the request-scoped fields the plain
// methods cannot know about. See contextFields.
func (l ZapLogger) ErrorContext(ctx context.Context, msg string, args ...any) {
	l.logger.Error(msg, contextFields(ctx, args...)...)
}
func (l ZapLogger) WarnContext(ctx context.Context, msg string, args ...any) {
	l.logger.Warn(msg, contextFields(ctx, args...)...)
}
func (l ZapLogger) InfoContext(ctx context.Context, msg string, args ...any) {
	l.logger.Info(msg, contextFields(ctx, args...)...)
}
func (l ZapLogger) DebugContext(ctx context.Context, msg string, args ...any) {
	l.logger.Debug(msg, contextFields(ctx, args...)...)
}
func (l ZapLogger) Debugf(format string, args ...any) {
	l.logger.Sugar().Debugf(format, args...)
}
func (l ZapLogger) Infof(format string, args ...any) {
	l.logger.Sugar().Infof(format, args...)
}
func (l ZapLogger) Warnf(format string, args ...any) {
	l.logger.Sugar().Warnf(format, args...)
}
func (l ZapLogger) Errorf(format string, args ...any) {
	l.logger.Sugar().Errorf(format, args...)
}
func (l ZapLogger) Panicf(format string, args ...any) {
	l.logger.Sugar().Panicf(format, args...)
}

// contextFields builds the structured fields for a ctx-aware log call: the
// caller's explicit args, plus the namespace and OTel trace/span identity the
// context carries.
//
// The caller's args win. A call site that already passes "namespace" or
// "trace_id" (an aggregate log that merges several executions, say) must not
// get a duplicate key: JSON log shippers keep one of the two and silently drop
// the other, so a duplicate would misreport which value was recorded.
//
// namespace.FromContext never returns an empty namespace (it falls back to the
// default namespace), so a log emitted inside a namespace always says which one.
func contextFields(ctx context.Context, args ...any) []zap.Field {
	fields := zapFields(args...)
	if ctx == nil {
		return fields
	}
	present := make(map[string]struct{}, len(fields)+3)
	for _, field := range fields {
		present[field.Key] = struct{}{}
	}
	if ns := namespace.FromContext(ctx); ns != "" {
		if _, ok := present["namespace"]; !ok {
			fields = append(fields, zap.String("namespace", string(ns)))
		}
	}
	if sc := trace.SpanFromContext(ctx).SpanContext(); sc.IsValid() {
		if _, ok := present["trace_id"]; !ok {
			fields = append(fields, zap.String("trace_id", sc.TraceID().String()))
		}
		if _, ok := present["span_id"]; !ok {
			fields = append(fields, zap.String("span_id", sc.SpanID().String()))
		}
	}
	return fields
}

func zapFields(args ...any) []zap.Field {
	if len(args) == 0 {
		return nil
	}
	fields := make([]zap.Field, 0, (len(args)+1)/2)
	for i := 0; i < len(args); i += 2 {
		key := fmt.Sprint(args[i])
		var value any
		if i+1 < len(args) {
			value = args[i+1]
		}
		if err, ok := value.(error); ok {
			fields = append(fields, zap.NamedError(key, err))
			continue
		}
		fields = append(fields, zap.Any(key, value))
	}
	return fields
}
