package engine

import "context"

// The four helpers below are the engine's single logging entry point for
// paths that hold a context. They prefer ContextLogger so an implementation
// can attach ctx-derived fields (namespace, trace/span ids) without the engine
// ever importing an observability package, and fall back to the plain Logger
// for implementations that only satisfy the older surface.
//
// A nil logger is allowed everywhere: the engine must run without one.

func (e *Engine) logDebug(ctx context.Context, msg string, args ...any) {
	if e == nil || e.logger == nil {
		return
	}
	if cl, ok := e.logger.(ContextLogger); ok {
		cl.DebugContext(ctx, msg, args...)
		return
	}
	e.logger.Debug(msg, args...)
}

func (e *Engine) logInfo(ctx context.Context, msg string, args ...any) {
	if e == nil || e.logger == nil {
		return
	}
	if cl, ok := e.logger.(ContextLogger); ok {
		cl.InfoContext(ctx, msg, args...)
		return
	}
	e.logger.Info(msg, args...)
}

func (e *Engine) logWarn(ctx context.Context, msg string, args ...any) {
	if e == nil || e.logger == nil {
		return
	}
	if cl, ok := e.logger.(ContextLogger); ok {
		cl.WarnContext(ctx, msg, args...)
		return
	}
	e.logger.Warn(msg, args...)
}

func (e *Engine) logError(ctx context.Context, msg string, args ...any) {
	if e == nil || e.logger == nil {
		return
	}
	if cl, ok := e.logger.(ContextLogger); ok {
		cl.ErrorContext(ctx, msg, args...)
		return
	}
	e.logger.Error(msg, args...)
}
