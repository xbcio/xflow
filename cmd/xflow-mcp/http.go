package main

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"strings"
	"time"
)

// maxHTTPBodyBytes bounds one Streamable HTTP JSON-RPC request.
const maxHTTPBodyBytes = 4 << 20

// httpTransport is the Streamable HTTP face. It is stateless: every POST is one
// JSON-RPC message, answered with application/json. A notification is answered
// 202 with no body.
type httpTransport struct {
	server         *server
	logger         *log.Logger
	allowedOrigins map[string]bool
	passthrough    bool
	staticToken    string
}

func newHTTPTransport(s *server, logger *log.Logger, allowedOrigins map[string]bool, passthrough bool, staticToken string) *httpTransport {
	return &httpTransport{
		server:         s,
		logger:         logger,
		allowedOrigins: allowedOrigins,
		passthrough:    passthrough,
		staticToken:    staticToken,
	}
}

func (t *httpTransport) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/mcp" {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	// Origin is checked before credentials and before the body: a cross-origin
	// browser request is refused on its own, which is the DNS-rebinding defense.
	// A request with no Origin is not a browser cross-origin request and is
	// allowed to proceed to authentication.
	if !t.originAllowed(r.Header.Get("Origin")) {
		t.logger.Printf("http rejected disallowed origin")
		http.Error(w, "forbidden origin", http.StatusForbidden)
		return
	}

	token, ok := t.authenticate(r)
	if !ok {
		w.Header().Set("WWW-Authenticate", `Bearer realm="xflow-mcp"`)
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxHTTPBodyBytes))
	if err != nil {
		http.Error(w, "request body too large or unreadable", http.StatusBadRequest)
		return
	}
	resp := t.server.handle(r.Context(), body, token)
	if resp == nil {
		w.WriteHeader(http.StatusAccepted)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if err := json.NewEncoder(w).Encode(resp); err != nil {
		t.logger.Printf("http write response: %v", err)
	}
}

// originAllowed enforces the strict allowlist. No Origin header means a
// non-browser client (curl, an MCP host over IPC, a test) and is allowed;
// anything else must match an origin the operator named with
// --allowed-origins exactly.
func (t *httpTransport) originAllowed(origin string) bool {
	if origin == "" {
		return true
	}
	return t.allowedOrigins[normalizeOrigin(origin)]
}

// authenticate resolves the API token the tool call uses. In passthrough mode
// the caller's own Bearer token is forwarded; otherwise it must equal the
// configured MCP-layer token and the configured API token is used.
func (t *httpTransport) authenticate(r *http.Request) (string, bool) {
	const prefix = "Bearer "
	header := r.Header.Get("Authorization")
	if !strings.HasPrefix(header, prefix) {
		return "", false
	}
	presented := strings.TrimSpace(strings.TrimPrefix(header, prefix))
	if presented == "" {
		return "", false
	}
	if t.passthrough {
		return presented, true
	}
	if subtle.ConstantTimeCompare([]byte(presented), []byte(t.staticToken)) != 1 {
		return "", false
	}
	return t.server.cfg.apiToken, true
}

// serveHTTP listens on addr and serves until ctx is canceled. Shutdown is
// bounded and explicitly requested, so an idle keep-alive connection cannot
// hold the process open.
func serveHTTP(ctx context.Context, addr string, handler http.Handler, logger *log.Logger) error {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       2 * time.Minute,
		MaxHeaderBytes:    64 << 10,
	}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()
	logger.Printf("listening on %s (Streamable HTTP: POST /mcp)", listener.Addr())
	if err := srv.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
