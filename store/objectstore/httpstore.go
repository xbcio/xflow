package objectstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/xbcio/xflow/namespace"
)

// maxArtifactResponseBytes is the default response cap (16 MiB, equal to
// store.MaxArtifactBytes). A caller on the streaming path raises it per call
// with WithMaxObjectBytes; the legacy whole-buffer path never does.
const maxArtifactResponseBytes = DefaultMaxObjectBytes

// artifactFetchTimeout bounds a legacy-path fetch (<= 16 MiB) end to end:
// generous for a cross-cloud link, bounded so a stalled server cannot block a
// runner indefinitely. This is unchanged from before large artifacts existed.
const artifactFetchTimeout = 60 * time.Second

// Timeouts for the streaming path (ceiling above 16 MiB, up to 512 MiB).
//
// One fixed total cannot fit both a fast LAN pull of 512 MiB (seconds) and a
// slow cross-cloud one (minutes), and any fixed value either kills slow healthy
// transfers or lets a stalled one hold a runner slot. So the streaming path is
// bounded by progress instead:
//
//   - DefaultStreamIdleTimeout: the transfer is cancelled when no response
//     header or body byte arrives for this long. The watchdog is re-armed on
//     every read that delivers bytes, so a healthy transfer of any size never
//     trips it, while a stalled connection is cut after one minute, the same
//     patience the legacy path gives a whole 16 MiB body.
//   - DefaultStreamMaxDuration: a hard ceiling on the whole transfer, so a
//     server that trickles one byte just under the idle limit cannot hold the
//     runner forever. 30 minutes still admits 512 MiB at about 0.3 MB/s.
//
// Both are overridable per HTTPStore (IdleTimeout, MaxStreamDuration). The
// http.Client the store uses must NOT carry its own Client.Timeout for this
// path: that timeout covers reading the body and would cut a large transfer
// regardless of progress.
const (
	DefaultStreamIdleTimeout = 60 * time.Second
	DefaultStreamMaxDuration = 30 * time.Minute
)

// errStreamIdle is the cancellation cause when the idle watchdog fires.
var errStreamIdle = errors.New("objectstore/http: no data received before the idle timeout")

// runnerIDHeaderName carries the runner's self-declared ID on every artifact
// fetch. Its value MUST equal service/protocol.RunnerIDHeader (pinned by a
// test in this package) — defined as a local literal rather than importing
// service/protocol, which would pull the entire engine/types/exprx graph into
// this otherwise dependency-free store leaf package for two string constants.
const runnerIDHeaderName = "X-Xflow-Runner-Id"

// NamespaceHeader is the request header a runner uses to declare the
// namespace of the task it is currently executing (read from ctx via
// namespace.FromContext). The server
// (service/apiserver/module_artifact.go) trusts this declaration only when
// its own runner-protocol authenticator is configured AND the declared
// namespace is present in the caller's RunnerPolicy.AllowedNamespaces.
// Exported so the server package references the exact same constant
// instead of re-typing the literal.
const NamespaceHeader = "X-Xflow-Namespace"

// HTTPStore implements the read-only portion of Store by fetching artifacts from
// the server's GET /v1/artifacts/{digest} endpoint. It is the runner-side origin
// in a ReadThrough composition.
//
// Shape mirrors service/runner/supply_client.go's HTTPSupplyFetcher: same
// BaseURL/Token/Client triple, same Authorization header pattern, same
// "never echo response body in errors" discipline.
type HTTPStore struct {
	BaseURL string
	Token   string
	Client  *http.Client

	// RunnerID, when set, is sent as X-Xflow-Runner-Id on every request so the
	// server can resolve this runner's RunnerPolicy (via the runner-protocol
	// Authenticator) when validating a declared namespace. Empty is a valid
	// value (matches RunnerConfig.RunnerID's "empty lets the server generate
	// one" contract) — the server-side check degrades to "no runner ID
	// declared", not a fetch failure.
	RunnerID string

	// IdleTimeout and MaxStreamDuration bound a streaming-path fetch (one whose
	// context carries a WithMaxObjectBytes ceiling above the 16 MiB default).
	// Zero uses DefaultStreamIdleTimeout / DefaultStreamMaxDuration. The legacy
	// path ignores both and keeps its fixed 60 s total.
	IdleTimeout       time.Duration
	MaxStreamDuration time.Duration
}

// declareNamespace sets X-Xflow-Runner-Id and X-Xflow-Namespace on req from
// ctx and h.RunnerID. Called by both GetObject and HeadObject so the two
// verbs make the identical declaration.
func (h *HTTPStore) declareNamespace(ctx context.Context, req *http.Request) {
	if h.RunnerID != "" {
		req.Header.Set(runnerIDHeaderName, h.RunnerID)
	}
	if ns := namespace.FromContext(ctx); ns != "" {
		req.Header.Set(NamespaceHeader, string(ns))
	}
}

var _ Store = (*HTTPStore)(nil)

// PutObject is not supported: a runner never uploads artifacts to the server.
func (h *HTTPStore) PutObject(_ context.Context, _ string, _ io.Reader, _ int64, _ PutOptions) (*Object, error) {
	return nil, fmt.Errorf("objectstore/http: PutObject not supported (runner is read-only)")
}

// GetObject fetches the artifact identified by key from the server. Returns
// ErrNotFound when the server responds 404.
func (h *HTTPStore) GetObject(ctx context.Context, key string) (io.ReadCloser, *Object, error) {
	digest := digestFromKey(key)
	if digest == "" {
		return nil, nil, fmt.Errorf("objectstore/http: cannot derive digest from key %q", key)
	}

	limit := maxObjectBytes(ctx)
	stream := limit > maxArtifactResponseBytes
	var (
		cancel context.CancelFunc
		idle   *time.Timer
		window time.Duration
	)
	if stream {
		window = h.IdleTimeout
		if window <= 0 {
			window = DefaultStreamIdleTimeout
		}
		total := h.MaxStreamDuration
		if total <= 0 {
			total = DefaultStreamMaxDuration
		}
		var cancelCause context.CancelCauseFunc
		ctx, cancelCause = context.WithCancelCause(ctx)
		timer := time.AfterFunc(total, func() {
			cancelCause(fmt.Errorf("objectstore/http: transfer exceeded %s", total))
		})
		idle = time.AfterFunc(window, func() { cancelCause(errStreamIdle) })
		cancel = func() {
			timer.Stop()
			idle.Stop()
			cancelCause(context.Canceled)
		}
	} else {
		ctx, cancel = context.WithTimeout(ctx, artifactFetchTimeout)
	}
	// On success the caller owns the body and cancel is attached to
	// limitedReadCloser below; every error path calls it explicitly.

	endpoint := h.BaseURL + "/v1/artifacts/" + url.PathEscape(digest)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		cancel()
		return nil, nil, fmt.Errorf("objectstore/http: build request: %w", err)
	}
	if h.Token != "" {
		req.Header.Set("Authorization", "Bearer "+h.Token)
	}
	h.declareNamespace(ctx, req)

	client := h.Client
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req)
	if err != nil {
		cause := context.Cause(ctx)
		cancel()
		if cause != nil && !errors.Is(cause, context.Canceled) {
			return nil, nil, fmt.Errorf("objectstore/http: %w", cause)
		}
		return nil, nil, fmt.Errorf("objectstore/http: %w", err)
	}

	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusNotFound:
		_ = resp.Body.Close()
		cancel()
		return nil, nil, fmt.Errorf("objectstore/http: get %s: %w", digest, ErrNotFound)
	default:
		// Do not echo the response body: it may carry server internals.
		_ = resp.Body.Close()
		cancel()
		return nil, nil, fmt.Errorf("objectstore/http: unexpected status %d", resp.StatusCode)
	}

	obj := &Object{
		Key:          key,
		Size:         resp.ContentLength,
		ETag:         digest,
		ContentType:  resp.Header.Get("Content-Type"),
		LastModified: time.Now(),
	}

	// Wrap body with a limit to defend against a misbehaving server. The seed
	// carries one byte past the cap so that a body of exactly the cap reads
	// through cleanly; see limitedReadCloser.
	if idle != nil {
		idle.Reset(window)
	}
	limited := &limitedReadCloser{
		rc:     resp.Body,
		remain: limit + 1,
		limit:  limit,
		cancel: cancel,
		ctx:    ctx,
		idle:   idle,
		window: window,
	}
	return limited, obj, nil
}

// HeadObject issues an HTTP HEAD to check existence and size without
// downloading the body.
func (h *HTTPStore) HeadObject(ctx context.Context, key string) (*Object, error) {
	digest := digestFromKey(key)
	if digest == "" {
		return nil, fmt.Errorf("objectstore/http: cannot derive digest from key %q", key)
	}

	ctx, cancel := context.WithTimeout(ctx, artifactFetchTimeout)
	defer cancel()

	endpoint := h.BaseURL + "/v1/artifacts/" + url.PathEscape(digest)
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, endpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("objectstore/http: build HEAD request: %w", err)
	}
	if h.Token != "" {
		req.Header.Set("Authorization", "Bearer "+h.Token)
	}
	h.declareNamespace(ctx, req)

	client := h.Client
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("objectstore/http: HEAD: %w", err)
	}
	_ = resp.Body.Close()

	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusNotFound:
		return nil, fmt.Errorf("objectstore/http: head %s: %w", digest, ErrNotFound)
	default:
		return nil, fmt.Errorf("objectstore/http: HEAD unexpected status %d", resp.StatusCode)
	}

	return &Object{
		Key:          key,
		Size:         resp.ContentLength,
		ETag:         digest,
		ContentType:  resp.Header.Get("Content-Type"),
		LastModified: time.Now(),
	}, nil
}

// limitedReadCloser wraps a body with a byte limit and owns a context cancel.
//
// remain is seeded with maxArtifactResponseBytes plus one detector byte, so the
// limit is "strictly more than the cap is too large" rather than "the cap
// itself is too large". The distinction is not academic: store.PutArtifact and
// sqlstore both admit a body of exactly MaxArtifactBytes, so treating that size
// as oversize here makes the largest artifact the server will store one that no
// runner can fetch back.
type limitedReadCloser struct {
	rc     io.ReadCloser
	remain int64
	limit  int64
	cancel context.CancelFunc

	// Streaming path only: ctx carries the cancellation cause so an idle or
	// overall timeout surfaces as itself rather than "context canceled", and
	// idle is re-armed whenever bytes arrive.
	ctx    context.Context
	idle   *time.Timer
	window time.Duration
}

func (l *limitedReadCloser) Read(p []byte) (int, error) {
	if l.remain <= 0 {
		return 0, l.tooLarge()
	}
	if int64(len(p)) > l.remain {
		p = p[:l.remain]
	}
	n, err := l.rc.Read(p)
	if n > 0 && l.idle != nil {
		l.idle.Reset(l.window)
	}
	l.remain -= int64(n)
	if l.remain <= 0 {
		// The detector byte was delivered, so the body is strictly larger than
		// the cap. Fail on this read rather than waiting for the next one:
		// whether a reader issues another Read depends on when the transport
		// happens to report EOF, and the over-cap bytes are dropped rather than
		// handed to a caller that is about to see an error anyway.
		return 0, l.tooLarge()
	}
	if err != nil && err != io.EOF && l.ctx != nil {
		if cause := context.Cause(l.ctx); cause != nil && !errors.Is(cause, context.Canceled) {
			return n, fmt.Errorf("objectstore/http: %w", cause)
		}
	}
	return n, err
}

func (l *limitedReadCloser) tooLarge() error {
	return fmt.Errorf("objectstore/http: response exceeds %d bytes", l.limit)
}

func (l *limitedReadCloser) Close() error {
	l.cancel()
	return l.rc.Close()
}
