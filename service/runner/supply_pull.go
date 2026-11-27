package runner

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/spf13/cast"

	"github.com/xbcio/xflow/internal/netguard"
	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/node/supply"
	"github.com/xbcio/xflow/store"
	"github.com/xbcio/xflow/types"
)

// ErrSupplyPullSourceConflict reports that one supply key — a (namespace, node
// name) pair — is declared with two different content sources. Content is
// cached per key and shared by every consumer of that key, so serving the first
// source to the second declaration's workflow would silently feed one tenant's
// rules to another's nodes. The declaring activation is declined instead.
var ErrSupplyPullSourceConflict = errors.New("supply pull: conflicting declarations for one supply key")

// ErrSupplyPullUnavailable reports that an activation declared a pull source
// but this runner has no PullSupplyFetcher configured (it hosts no triggers, so
// no gate wiring ran). Refusing is the only safe answer: the alternative is to
// treat the requirement as store-backed and serve content from an unrelated
// record, or serve nothing while the author believes a source is configured.
var ErrSupplyPullUnavailable = errors.New("supply pull: this runner has no pull fetcher configured")

// Pull fetch bounds. Both mirror the control-plane supply client
// (supply_client.go): one timeout budget per fetch, one cap on the body. The
// cap also bounds the return-on-304 cache below, so the fetcher's memory is
// bounded by hosted-key count x 1 MiB.
const (
	pullFetchTimeout     = supplyFetchTimeout
	maxPullResponseBytes = maxSupplyResponseBytes
)

// PullSupplyFetcher fetches supply content from a source declared by an
// xflow.supply.http node (types.SupplyPullSource). It is the runner-side half
// of pull mode: the URL, the runner's network position, and the runner's
// credentials never leave this process, and the content goes into the local
// registry only — there is no store write.
//
// Transport policy, all fail-closed:
//
//   - https only, re-checked here even though the compiler already validated it;
//   - redirects are NOT followed (a 3xx is a fetch failure), so every request
//     goes to the configured URL and one SSRF check covers the whole fetch;
//   - the resolved IP is validated AT DIAL TIME, after resolution, against the
//     operator's allowlist (or the default reserved/private/loopback/link-local
//     block, see pullBlockedRanges), which is what makes DNS rebinding
//     harmless: the address that was checked is the address that is dialed;
//   - no proxy: an environment proxy would make the dial guard inspect the
//     proxy's address instead of the target's.
type PullSupplyFetcher struct {
	// AllowedHosts is the operator's runner-level allowlist (RunnerConfig.
	// SupplyPullAllowedHosts). Empty means "any public host": reserved,
	// loopback, private, link-local and unspecified addresses are then refused
	// at dial time. A non-empty list permits only matching hosts and is an
	// explicit operator decision to allow whatever address they resolve to,
	// private included.
	// Entries mirror the node host-policy forms: an exact host, a suffix
	// prefixed with '.', or a wildcard prefixed with '*.', matched
	// case-insensitively against the hostname only (no port, no scheme).
	AllowedHosts []string
	// Credentials resolves the `authentication` name of a pull node to the
	// credential map held in the runner's process configuration. A name that
	// does not resolve fails the fetch; it is never downgraded to an anonymous
	// request, because an unauthenticated fetch against an endpoint that
	// expected credentials is an authorization failure the operator must see.
	//
	// The resolver is namespace-agnostic here, matching the executor's
	// CredentialResolver: a known gap (a same-named credential in another
	// namespace resolves to the same map), documented in DEPLOYMENT-TOPOLOGIES.
	Credentials func(namespace.Namespace, string) map[string]any
	// NamespacedCredentials, when non-nil, is the only credential source: an
	// unknown namespace or name resolves to nil and never falls back to
	// Credentials. This mirrors execution.Runner's structural isolation.
	NamespacedCredentials map[namespace.Namespace]map[string]map[string]any
	// NamespaceStrict isolates Credentials to namespace.Default.
	NamespaceStrict bool
	// CredentialPolicies is the per-credential authorization envelope, keyed by
	// "namespace/name" or bare name.
	CredentialPolicies map[string]types.CredentialPolicy
	// CredentialPolicyResolver overrides CredentialPolicies when set.
	CredentialPolicyResolver func(namespace.Namespace, string) *types.CredentialPolicy
	// TLSClientConfig, when non-nil, replaces the transport's TLS configuration.
	// Tests use it to trust an httptest server's certificate; production leaves
	// it nil. It cannot weaken the dial-time address guard.
	TLSClientConfig *tls.Config
	// Logger receives pull-level diagnostics. nil disables logging.
	Logger *slog.Logger
	// Observer, when non-nil, receives one observation per Fetch attempt:
	// result "ok" or "error". It feeds xflow_supply_pull_fetch_total, a series
	// separate from the gate's fetch counter — the gate counts who asked for a
	// fetch, this counts whether the EXTERNAL source answered it (see
	// observability/metrics.SupplyMetrics.OnSupplyPullFetch).
	Observer SupplyPullObserver

	policy     pullHostPolicy
	dialPolicy netguard.DialPolicy
	// AllowPrivateIPs is the operator's explicit consent for a pull source on
	// a private/special address. It is false by default; an exact-IP allowlist
	// entry sets it in NewPullSupplyFetcher. A hostname pattern deliberately
	// does not, because its DNS answer can change after the operator wrote it.
	AllowPrivateIPs bool

	buildOnce sync.Once
	built     *http.Client

	// cacheMu guards etagCache: the content last seen for a key together with
	// the validator that asks the source for a cheap 304 next time. Only keys
	// whose server sends an ETag are cached (P6: a conditional request is only
	// possible when the source offers a validator).
	cacheMu   sync.Mutex
	etagCache map[supply.Key]pullCachedContent
}

// pullCachedContent is what a 304 answers from: the content and hash of the
// last full response, keyed by the validator the source gave for it.
type pullCachedContent struct {
	etag    string
	content []byte
	hash    string
}

// NewPullSupplyFetcher builds the fetcher, compiling the allowlist up front so
// a malformed entry fails the runner's construction rather than every fetch.
func NewPullSupplyFetcher(allowedHosts []string, creds func(namespace.Namespace, string) map[string]any, logger *slog.Logger) (*PullSupplyFetcher, error) {
	policy, err := compilePullHostAllowlist(allowedHosts)
	if err != nil {
		return nil, err
	}
	dialPolicy := netguard.DialPolicy{AllowHosts: append([]string(nil), allowedHosts...)}
	// The operator allowlist is explicit consent for the destinations it
	// names. An exact IP literal names the address itself, so it also permits
	// a private/special address. A hostname pattern does NOT: it must still
	// resolve to a public address unless the operator sets AllowPrivateIPs on
	// a DialPolicy explicitly. This closes the old wildcard-plus-private-DNS
	// bypass while keeping the documented "allowlist this loopback source"
	// behavior for exact entries.
	dialPolicy.AllowPrivateIPs = allowlistNamesExactAddressesOnly(allowedHosts)
	f := &PullSupplyFetcher{
		AllowedHosts:    allowedHosts,
		Credentials:     creds,
		Logger:          logger,
		policy:          policy,
		dialPolicy:      dialPolicy,
		AllowPrivateIPs: dialPolicy.AllowPrivateIPs,
	}
	return f, nil
}

// allowlistNamesExactAddressesOnly reports whether every non-empty allowlist
// entry is an exact IP literal. In that case the operator named the actual
// addresses (the common `127.0.0.1` test/local-source case), so permitting
// private IPs preserves the documented behavior. A hostname pattern gets no
// such consent: its DNS answer can later change to a private address.
func allowlistNamesExactAddressesOnly(hosts []string) bool {
	if len(hosts) == 0 {
		return false
	}
	for _, host := range hosts {
		normalized, err := netguard.NormalizeHost(strings.TrimPrefix(host, "."))
		if err != nil {
			return false
		}
		if _, err := netguard.ParseAddr(normalized); err != nil {
			return false
		}
	}
	return true
}

// ValidateSupplyPullAllowedHosts reports whether an allowlist is usable. It is
// the config-surface check (sdk/xflow.RunnerConfig): a malformed entry must be
// refused at startup, not silently turned into a fetcher that declines every
// source.
func ValidateSupplyPullAllowedHosts(hosts []string) error {
	_, err := compilePullHostAllowlist(hosts)
	return err
}

// SupplyPullObserver receives one observation per pull fetch attempt, with
// result "ok" or "error". It is satisfied by the metrics observer; a caller
// that wires none leaves the metric unrecorded rather than recording zero.
type SupplyPullObserver interface {
	OnSupplyPullFetch(ctx context.Context, result string)
}

// Fetch retrieves the current content of k from src. The returned hash is
// computed from the content (store.ContentHash), so it is identical whether the
// body arrived on a 200 or from the 304 cache. revision is always 0: a pull
// source has no cluster-wide version, and the field exists for the store-backed
// path's X-Supply-Revision.
//
// Fetch observes every attempt exactly once, on every return path, including
// the ones that fail before a request is sent (a blocked host, an unresolvable
// credential): to an operator watching xflow_supply_pull_fetch_total, a source
// this runner refuses to contact and a source that timed out are the same
// event — the pull did not produce content.
//
// A failure is also logged through Logger, with the reason. That line is the
// only place a refusal is explained: the gate's own log is deliberately
// cause-free, and a fetch this runner declined to make (a blocked address, a
// missing credential) has no request and therefore no access log anywhere
// else. See logFailure for exactly what it carries and what it refuses to.
func (f *PullSupplyFetcher) Fetch(ctx context.Context, k supply.Key, src types.SupplyPullSource) ([]byte, string, uint64, error) {
	content, hash, revision, err := f.fetch(ctx, k, src)
	if f != nil {
		if err != nil {
			f.logFailure(ctx, k, err)
		}
		if f.Observer != nil {
			result := "ok"
			if err != nil {
				result = "error"
			}
			f.Observer.OnSupplyPullFetch(ctx, result)
		}
	}
	return content, hash, revision, err
}

// logFailure records one failed or refused pull: the supply key, and the
// reason an operator needs. Never the URL (a query string may carry a token the
// operator did not intend as log content), never a credential value, never
// content, never a response body — the fetcher's errors are built to that rule
// (pullReason strips the URL out of the ones net/http echoes).
//
// The two errors the gate logs itself are skipped, so one event is one line
// where both loggers are installed: ErrSupplyNotFound is the ordinary cold
// start (the gate logs it at info), and ErrSupplyPullUnavailable is already
// reported by the gate with its own message.
func (f *PullSupplyFetcher) logFailure(ctx context.Context, k supply.Key, err error) {
	if f == nil || f.Logger == nil {
		return
	}
	if errors.Is(err, ErrSupplyNotFound) || errors.Is(err, ErrSupplyPullUnavailable) {
		return
	}
	f.Logger.WarnContext(ctx, "supply pull: fetch failed",
		slog.String("supply", k.Name),
		slog.String("namespace", string(k.Namespace)),
		slog.String("error", err.Error()))
}

// fetch is Fetch's body; the split exists only so every return path is observed
// in one place (see Fetch).
func (f *PullSupplyFetcher) fetch(ctx context.Context, k supply.Key, src types.SupplyPullSource) ([]byte, string, uint64, error) {
	if f == nil {
		return nil, "", 0, ErrSupplyPullUnavailable
	}
	u, err := url.Parse(src.URL)
	if err != nil {
		return nil, "", 0, fmt.Errorf("supply pull: source URL for %q is not a URL: %w", k.Name, pullReason(err))
	}
	if u.User != nil {
		// The compiler refuses userinfo, but a requirement can also arrive from a
		// stored activation written by another version. Both directions leak:
		// net/http echoes the URL in its errors, and this fetcher's errors reach
		// operators' logs. A source that needs a credential names one through the
		// node's `authentication` field, which sets a header and never the URL.
		return nil, "", 0, fmt.Errorf("supply pull: source for %q carries userinfo in its URL; name a credential in the node's authentication field instead", k.Name)
	}
	if !strings.EqualFold(u.Scheme, "https") {
		// Unreachable through the compiler, which rejects non-https at
		// registration. It stays as the fetcher's own guard: a requirement can
		// also arrive from a stored activation written by another version.
		return nil, "", 0, fmt.Errorf("supply pull: source for %q is not https", k.Name)
	}
	host := u.Hostname()
	if err := f.policy.checkHost(host); err != nil {
		return nil, "", 0, fmt.Errorf("supply pull: host %q is not in the runner's pull allowlist", host)
	}

	ctx, cancel := context.WithTimeout(ctx, pullFetchTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, src.URL, nil)
	if err != nil {
		return nil, "", 0, fmt.Errorf("supply pull: build request for %q: %w", k.Name, pullReason(err))
	}
	if src.Authentication != "" {
		cred, policy := f.resolveCredential(k.Namespace, src.Authentication)
		if cred == nil {
			return nil, "", 0, fmt.Errorf("supply pull: credential %q is not configured on this runner; refusing to fetch %q anonymously",
				src.Authentication, k.Name)
		}
		if policy != nil {
			if !policy.AllowsNodeType(types.SupplyPullNodeType) {
				return nil, "", 0, fmt.Errorf("supply pull: credential %q is not allowed for node type %q",
					src.Authentication, types.SupplyPullNodeType)
			}
			// Check before any bytes are sent. A pull fetch does not follow
			// redirects, but the same check is the only destination guard this
			// credential-bound request needs.
			if err := policy.CheckURL(u); err != nil {
				return nil, "", 0, fmt.Errorf("supply pull: credential %q: %w", src.Authentication, err)
			}
		}
		if err := applyPullAuth(req, cred); err != nil {
			return nil, "", 0, fmt.Errorf("supply pull: credential %q: %w", src.Authentication, err)
		}
	}
	cached, hasCache := f.cachedContent(k)
	if hasCache {
		req.Header.Set("If-None-Match", cached.etag)
	}

	resp, err := f.httpClient().Do(req)
	if err != nil {
		return nil, "", 0, fmt.Errorf("supply pull: fetch %s: %w", host, pullReason(err))
	}
	defer func() { _ = resp.Body.Close() }()

	switch resp.StatusCode {
	case http.StatusNotModified:
		if !hasCache {
			// A 304 with nothing cached means the source's validator does not
			// match any request we could have sent, or the cache was lost while
			// the validator survived. There is nothing to serve, and inventing
			// content would be worse.
			return nil, "", 0, fmt.Errorf("supply pull: source %s answered 304 with no cached content", host)
		}
		return cached.content, cached.hash, 0, nil
	case http.StatusOK:
	case http.StatusNotFound:
		// The source has no content yet. Distinct from a transport failure: it
		// is the ordinary cold-start state, and the gate logs it at info.
		return nil, "", 0, ErrSupplyNotFound
	default:
		// A redirect lands here too (CheckRedirect returns ErrUseLastResponse),
		// as does every other status. Do not echo the body: it is not ours.
		return nil, "", 0, fmt.Errorf("supply pull: unexpected status %d from %s", resp.StatusCode, host)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxPullResponseBytes+1))
	if err != nil {
		return nil, "", 0, fmt.Errorf("supply pull: read body: %w", err)
	}
	if len(body) > maxPullResponseBytes {
		return nil, "", 0, fmt.Errorf("supply pull: content exceeds %d bytes", maxPullResponseBytes)
	}
	hash := store.ContentHash(body)
	f.storeCache(k, resp.Header.Get("ETag"), body, hash)
	return body, hash, 0, nil
}

// resolveCredential looks the name up through the configured source and returns
// the authorization envelope that governs it. A nil resolver means "this runner
// has no credentials configured". When NamespacedCredentials is non-nil the
// lookup is namespaced-only and never falls back to the legacy map.
func (f *PullSupplyFetcher) resolveCredential(ns namespace.Namespace, name string) (map[string]any, *types.CredentialPolicy) {
	var cred map[string]any
	switch {
	case f.NamespacedCredentials != nil:
		cred = types.ResolveNamespacedCredential(nil, f.NamespacedCredentials, true, ns, name)
	case f.Credentials != nil:
		if f.NamespaceStrict && types.NormalizeCredentialNamespace(ns) != namespace.Default {
			cred = nil
		} else {
			cred = f.Credentials(ns, name)
		}
	}
	var policy *types.CredentialPolicy
	if f.CredentialPolicyResolver != nil {
		policy = f.CredentialPolicyResolver(ns, name)
	} else {
		policy = types.ResolveCredentialPolicy(f.CredentialPolicies, ns, name)
	}
	return cred, policy
}

// httpClient builds the one client every fetch uses. Building it once keeps the
// connection pool warm between ticks; the fields set here are exactly the ones
// the policy needs, so they cannot be dropped by a later edit that constructs a
// client somewhere else.
func (f *PullSupplyFetcher) httpClient() *http.Client {
	f.buildOnce.Do(func() {
		f.built = &http.Client{
			Transport: &http.Transport{
				// Deliberately no Proxy: the dial-time address check must see the
				// address the connection actually goes to, and with a proxy that
				// is the proxy's address, not the source's.
				DialContext:         f.dialContext,
				MaxIdleConns:        8,
				MaxIdleConnsPerHost: 2,
				IdleConnTimeout:     30 * time.Second,
				TLSClientConfig:     f.TLSClientConfig,
				ForceAttemptHTTP2:   true,
			},
			CheckRedirect: func(*http.Request, []*http.Request) error {
				// ErrUseLastResponse makes the client return the 3xx response
				// itself, which Fetch then treats as a failure. Not following is
				// the policy: a redirect is a second destination that would need
				// its own SSRF check, and a configured source has a stable URL.
				return http.ErrUseLastResponse
			},
		}
	})
	return f.built
}

// dialContext delegates to netguard: resolution, every-address validation and
// dialing the validated literal all happen in one place shared with the HTTP,
// gRPC and browser egress paths. The wrapper only re-words a blocked-address
// error for an operator reading a supply-pull diagnostic.
func (f *PullSupplyFetcher) dialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	policy := f.dialPolicy
	policy.AllowPrivateIPs = policy.AllowPrivateIPs || f.AllowPrivateIPs
	conn, err := netguard.SafeDialContext(policy)(ctx, network, addr)
	if err != nil && errors.Is(err, netguard.ErrBlockedAddress) {
		return nil, fmt.Errorf("supply pull: %w (the runner's default pull policy blocks reserved, loopback, private, link-local, and unspecified addresses); add the host to SupplyPullAllowedHosts to permit it", err)
	}
	return conn, err
}

// cachedContent returns the stored content for k, if a full response with an
// ETag was seen before.
func (f *PullSupplyFetcher) cachedContent(k supply.Key) (pullCachedContent, bool) {
	f.cacheMu.Lock()
	defer f.cacheMu.Unlock()
	entry, ok := f.etagCache[k]
	return entry, ok
}

// storeCache records the response body as the content a later 304 answers
// with. No ETag means no conditional request is possible, so any earlier entry
// is dropped rather than left to be paired with a validator the source no
// longer uses.
func (f *PullSupplyFetcher) storeCache(k supply.Key, etag string, content []byte, hash string) {
	f.cacheMu.Lock()
	defer f.cacheMu.Unlock()
	if etag == "" {
		delete(f.etagCache, k)
		return
	}
	if f.etagCache == nil {
		f.etagCache = make(map[supply.Key]pullCachedContent)
	}
	f.etagCache[k] = pullCachedContent{etag: etag, content: content, hash: hash}
}

// Invalidate drops the cached content and validator for k. An ETag validates
// ONE representation of ONE URL, so when a key's declaration moves to a
// different source (the PUT-replace path in the supply gate) the cached entry
// belongs to the old source and must not answer a conditional request sent to
// the new one.
func (f *PullSupplyFetcher) Invalidate(k supply.Key) {
	if f == nil {
		return
	}
	f.cacheMu.Lock()
	defer f.cacheMu.Unlock()
	delete(f.etagCache, k)
}

// pullReason strips the URL out of an error the net/http stack built from one.
// Every *url.Error's text starts `Get "<full url>":` or `parse "<full url>":` —
// URL, query string and any userinfo included — and these errors become
// caller-visible results and log lines (see logFailure). The underlying cause
// ("dial tcp 10.0.0.7:443: connect: connection refused") is what an operator
// needs; where the URL pointed is already in the declaration they wrote.
func pullReason(err error) error {
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return urlErr.Err
	}
	return err
}

// applyPullAuth sets the request's credential header from a credential map.
//
// The three shapes mirror node/internal/action/http.go's applyHTTPAuth
// (bearer/basic/api_key with token/username+password/header+value), which is
// unexported and lives under node/internal — out of reach for this package.
// Unlike the node helper, every malformed shape is an error rather than a
// silent no-op: a fetch that drops its credential would hit the source
// unauthenticated, and "which credential failed" must be answerable.
func applyPullAuth(req *http.Request, cred map[string]any) error {
	switch cast.ToString(cred["type"]) {
	case "bearer":
		token := cast.ToString(cred["token"])
		if token == "" {
			return errors.New(`a "bearer" credential has no token`)
		}
		req.Header.Set("Authorization", "Bearer "+token)
	case "basic":
		user := cast.ToString(cred["username"])
		if user == "" {
			return errors.New(`a "basic" credential has no username`)
		}
		req.SetBasicAuth(user, cast.ToString(cred["password"]))
	case "api_key":
		value := cast.ToString(cred["value"])
		if value == "" {
			return errors.New(`an "api_key" credential has no value`)
		}
		header := cast.ToString(cred["header"])
		if header == "" {
			header = "X-API-Key"
		}
		req.Header.Set(header, value)
	default:
		return fmt.Errorf("unsupported credential type %q (want bearer, basic, or api_key)", cast.ToString(cred["type"]))
	}
	return nil
}

// pullHostPolicy is a thin runner-facing wrapper over netguard's host
// allowlist. The matching forms are the node host policy's (exact,
// '.suffix', '*.wildcard', case-insensitive, hostname only) because both
// delegate to the same implementation.
type pullHostPolicy struct {
	policy netguard.DialPolicy
}

func compilePullHostAllowlist(raw []string) (pullHostPolicy, error) {
	if err := netguard.ValidateHostPatterns(raw); err != nil {
		return pullHostPolicy{}, fmt.Errorf("supply pull allowed host: %w", err)
	}
	return pullHostPolicy{policy: netguard.DialPolicy{AllowHosts: raw}}, nil
}

// checkHost applies the allowlist half of the policy, on the hostname, before
// any request is built. With an empty allowlist every syntactically valid host
// passes here; the address-level decision happens at dial time.
func (p pullHostPolicy) checkHost(host string) error {
	return netguard.CheckHost(p.policy, host)
}

// pullIPBlocked reports whether an address is unreachable-by-design from a
// runner under the default policy. It delegates to the shared netguard tables
// so a range added there is never missing here.
func pullIPBlocked(ip net.IP) bool {
	addr, ok := netguard.AddrFromIP(ip)
	if !ok {
		return true
	}
	return netguard.IsBlocked(addr)
}
