package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"time"
)

// defaults for the server's own knobs.
const (
	serverName          = "xflow-mcp"
	serverVersion       = "1.0.0"
	defaultMaxToolBytes = 16384
	defaultRequestLimit = 30 * time.Second
)

// config is the fully parsed command line. It is deliberately not the runtime
// configuration: resolving the API token, the HTTP authentication material and
// the transport's safety checks happens after parsing, so a bad combination is
// refused before any listener is opened.
type config struct {
	api               string
	tokenFile         string
	httpAddr          string
	allowNonLoopback  bool
	allowedOrigins    []string
	allowedOriginsRaw string
	passthroughAuth   bool
	httpAuthTokenFile string
	readOnly          bool
	maxToolBytes      int
	requestTimeout    time.Duration
	showVersion       bool
}

// runtimeConfig is cfg plus the resolved secrets and the derived transport
// settings. httpToken is empty exactly when the HTTP transport authenticates
// by passing the caller's Bearer token through to the API.
type runtimeConfig struct {
	config
	apiToken       string
	httpToken      string
	allowedOrigins map[string]bool
}

// parseConfig parses args and applies the documented environment fallbacks.
// getenv is injected so tests do not have to mutate the process environment;
// fsOut receives flag usage and parse errors.
func parseConfig(args []string, getenv func(string) string, fsOut io.Writer) (*config, error) {
	fs := flag.NewFlagSet(serverName, flag.ContinueOnError)
	fs.SetOutput(fsOut)

	cfg := &config{maxToolBytes: defaultMaxToolBytes, requestTimeout: defaultRequestLimit}
	fs.StringVar(&cfg.api, "api", "", "XFlow API base URL (env: XFLOW_API, fallback XFLOW_API_ADDR)")
	fs.StringVar(&cfg.tokenFile, "token-file", "", "path to a 0600 file holding the API bearer token")
	fs.StringVar(&cfg.httpAddr, "http-addr", "", "serve Streamable HTTP on this address instead of stdio (e.g. 127.0.0.1:8765)")
	fs.BoolVar(&cfg.allowNonLoopback, "allow-non-loopback", false, "permit --http-addr to bind a non-loopback interface")
	fs.StringVar(&cfg.allowedOriginsRaw, "allowed-origins", "", "comma-separated Origin header allowlist; cross-origin browser requests are rejected by default")
	fs.BoolVar(&cfg.passthroughAuth, "passthrough-auth", false, "forward each HTTP request's Bearer token to the API")
	fs.StringVar(&cfg.httpAuthTokenFile, "http-auth-token-file", "", "0600 file holding the MCP-layer HTTP bearer token")
	fs.BoolVar(&cfg.readOnly, "read-only", false, "hide and refuse mutating tools")
	fs.IntVar(&cfg.maxToolBytes, "max-tool-bytes", defaultMaxToolBytes, "maximum bytes of one tool result payload")
	fs.DurationVar(&cfg.requestTimeout, "request-timeout", defaultRequestLimit, "timeout for one ordinary API request")
	fs.BoolVar(&cfg.showVersion, "version", false, "print the server version and exit")

	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if fs.NArg() > 0 {
		return nil, fmt.Errorf("unexpected argument(s): %s", strings.Join(fs.Args(), " "))
	}

	changed := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { changed[f.Name] = true })

	if !changed["api"] {
		cfg.api = firstNonEmpty(getenv("XFLOW_API"), getenv("XFLOW_API_ADDR"))
	}
	cfg.api = strings.TrimRight(strings.TrimSpace(cfg.api), "/")
	if cfg.api == "" && !cfg.showVersion {
		return nil, errors.New("an API endpoint is required: pass --api or set XFLOW_API (fallback XFLOW_API_ADDR)")
	}
	if cfg.maxToolBytes <= 0 {
		return nil, fmt.Errorf("--max-tool-bytes must be positive, got %d", cfg.maxToolBytes)
	}
	if cfg.requestTimeout <= 0 {
		return nil, fmt.Errorf("--request-timeout must be positive, got %s", cfg.requestTimeout)
	}

	rawOrigins := cfg.allowedOriginsRaw
	for _, origin := range strings.Split(rawOrigins, ",") {
		if origin = strings.TrimSpace(origin); origin != "" {
			cfg.allowedOrigins = append(cfg.allowedOrigins, origin)
		}
	}
	return cfg, nil
}

// firstNonEmpty returns the first non-empty value.
func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

// prepareRuntime resolves secrets and enforces the transport's security
// requirements. Every refusal names the flag or environment variable that fixes
// it; nothing is silently downgraded.
func prepareRuntime(cfg *config, getenv func(string) string) (*runtimeConfig, error) {
	rt := &runtimeConfig{config: *cfg, allowedOrigins: map[string]bool{}}
	for _, origin := range cfg.allowedOrigins {
		origin = normalizeOrigin(origin)
		if origin == "" {
			continue
		}
		rt.allowedOrigins[origin] = true
	}

	token, err := resolveAPIToken(cfg, getenv)
	if err != nil {
		return nil, err
	}
	rt.apiToken = token

	if cfg.httpAddr == "" {
		return rt, nil
	}

	loopback, err := isLoopbackBind(cfg.httpAddr)
	if err != nil {
		return nil, fmt.Errorf("invalid --http-addr %q: %w", cfg.httpAddr, err)
	}
	if !loopback && !cfg.allowNonLoopback {
		return nil, fmt.Errorf("--http-addr %q is not a loopback address; pass --allow-non-loopback to bind it", cfg.httpAddr)
	}

	envHTTPToken := strings.TrimSpace(getenv("XFLOW_MCP_HTTP_TOKEN"))
	hasStatic := cfg.httpAuthTokenFile != "" || envHTTPToken != ""
	switch {
	case cfg.passthroughAuth && hasStatic:
		return nil, errors.New("--passthrough-auth cannot be combined with --http-auth-token-file or XFLOW_MCP_HTTP_TOKEN: choose one HTTP authentication mode")
	case cfg.passthroughAuth:
		// Per-request Bearer tokens reach the API; the startup token is unused
		// by the HTTP transport and may be empty.
	case cfg.httpAuthTokenFile != "":
		httpToken, err := readTokenFile(cfg.httpAuthTokenFile)
		if err != nil {
			return nil, fmt.Errorf("read --http-auth-token-file: %w", err)
		}
		rt.httpToken = httpToken
	case envHTTPToken != "":
		rt.httpToken = envHTTPToken
	default:
		return nil, errors.New("HTTP transport requires authentication: pass --passthrough-auth (recommended) or configure --http-auth-token-file / XFLOW_MCP_HTTP_TOKEN")
	}
	return rt, nil
}

// resolveAPIToken applies the token precedence: an explicit --token-file wins,
// then XFLOW_TOKEN, then XFLOW_API_TOKEN. There is deliberately no --token flag:
// a secret on a command line is visible to every process list and shell history.
func resolveAPIToken(cfg *config, getenv func(string) string) (string, error) {
	if cfg.tokenFile != "" {
		token, err := readTokenFile(cfg.tokenFile)
		if err != nil {
			return "", fmt.Errorf("read --token-file: %w", err)
		}
		return token, nil
	}
	if token := strings.TrimSpace(getenv("XFLOW_TOKEN")); token != "" {
		return token, nil
	}
	if token := strings.TrimSpace(getenv("XFLOW_API_TOKEN")); token != "" {
		return token, nil
	}
	return "", nil
}

// readTokenFile reads a bearer token from a 0600 regular file. A group- or
// world-readable token file is refused rather than used: the permission check
// is what keeps a shared account from reading another user's token.
func readTokenFile(path string) (string, error) {
	info, err := os.Stat(path)
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("%s is not a regular file", path)
	}
	if perm := info.Mode().Perm(); perm&0o077 != 0 {
		return "", fmt.Errorf("%s has permissions %04o; 0600 is required (run: chmod 600 %s)", path, perm, path)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	token := strings.TrimSpace(string(data))
	if token == "" {
		return "", fmt.Errorf("%s is empty", path)
	}
	return token, nil
}

// isLoopbackBind reports whether addr binds a provably loopback interface. An
// empty host (":8080") and a non-IP hostname both count as non-loopback: an
// empty host listens on every interface, and a hostname cannot be proven local
// without a resolution that could change between the check and the bind.
func isLoopbackBind(addr string) (bool, error) {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false, err
	}
	if host == "" {
		return false, nil
	}
	if strings.EqualFold(host, "localhost") {
		return true, nil
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return false, nil
	}
	return ip.IsLoopback(), nil
}

// normalizeOrigin lowercases the scheme and host and strips a trailing slash so
// the allowlist compares the Origin header's exact syntax.
func normalizeOrigin(origin string) string {
	origin = strings.TrimSpace(origin)
	origin = strings.TrimSuffix(origin, "/")
	return strings.ToLower(origin)
}
