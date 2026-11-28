package apiserver

import (
	"net/http"

	"github.com/xbcio/xflow/service/control"
)

// Option configures an APIServer.
type Option func(*APIServer)

// WithModule registers a Module (HTTPModule, GRPCModule, or both) with the
// APIServer. Modules are aggregated in registration order.
func WithModule(m Module) Option {
	return func(s *APIServer) {
		s.modules = append(s.modules, m)
	}
}

// WithHTTPMiddleware appends HTTP middleware to the APIServer's handler
// chain. Middleware is applied outermost-last so the first registered
// middleware wraps the outermost layer and runs first on incoming requests.
func WithHTTPMiddleware(mw ...func(http.Handler) http.Handler) Option {
	return func(s *APIServer) {
		s.middleware = append(s.middleware, mw...)
	}
}

// WithControlPlane injects an externally-owned ControlPlane. The APIServer
// will not own its lifecycle (Shutdown will not tear it down) — useful when
// the host program constructs the ControlPlane itself.
func WithControlPlane(cp *control.ControlPlane) Option {
	return func(s *APIServer) {
		s.cp = cp
		s.ownsCP = false
	}
}

// WithResumeCallbackKey sets the HMAC key for one-time resume callback URLs.
// The key must be at least 16 bytes; an empty or shorter key leaves the feature
// fail-closed with 501 resume_callback_unsupported rather than signing with a
// weak secret. The caller's slice is copied.
func WithResumeCallbackKey(key []byte) Option {
	return func(s *APIServer) {
		s.cfg.ResumeCallbackKey = append([]byte(nil), key...)
	}
}

// WithPublicBaseURL sets the externally reachable base URL used in minted
// callback URLs. It is optional; see Config.PublicBaseURL.
func WithPublicBaseURL(base string) Option {
	return func(s *APIServer) {
		s.cfg.PublicBaseURL = base
	}
}

// WithDiagnosticSnapshots turns on opt-in node input and attempt-history
// snapshots in the underlying engine. Off by default.
func WithDiagnosticSnapshots(enabled bool) Option {
	return func(s *APIServer) {
		s.cfg.DiagnosticSnapshots = enabled
	}
}

// WithManagement registers the management (ops read-only) module. Opt-in:
// management is NOT registered by default to avoid exposing the runner
// directory, leader state, and execution inspect surface without an auth
// middleware. When enabled, mount an authz middleware via WithHTTPMiddleware
// that gates /v1/management/*. The module is assembled at the end of New
// (after the ControlPlane is guaranteed to be non-nil), so this option is
// safe to combine with either an injected ControlPlane or a built one.
func WithManagement() Option {
	return func(s *APIServer) {
		s.enableManagement = true
	}
}
