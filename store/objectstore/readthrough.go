package objectstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"strings"
)

// ErrDigestMismatch is returned by ReadThrough, created with
// WithDigestVerification, when the origin's bytes do not hash to the digest in
// the key. Nothing is installed in the cache in that case. The parent package
// store re-exports it as store.ErrDigestMismatch.
var ErrDigestMismatch = errors.New("artifact digest mismatch")

// ReadThrough composes a fast local cache with a slower origin. On cache miss it
// fetches from origin, writes through to cache, and returns the content. This is
// the runner-side composition: fsstore (cache) + httpstore (origin).
type ReadThrough struct {
	cache  Store
	origin Store
	verify bool
}

// ReadThroughOption configures a ReadThrough.
type ReadThroughOption func(*ReadThrough)

// WithDigestVerification makes ReadThrough hash every origin body while it is
// being written to the cache and compare it with the digest named by the key
// (artifacts/sha256/xx/yy/<hex>) before the cache commits the object. On a
// mismatch the cache write is aborted, so a corrupt or substituted body never
// becomes a cache file that later hits would keep serving. Keys that are not
// in that layout are not verified.
//
// It is opt-in because the Store contract does not require content-addressed
// keys: this package's own tests store arbitrary bytes under digest-shaped
// keys. The runner artifact cache, which does hold only content-addressed
// objects, always enables it.
func WithDigestVerification() ReadThroughOption {
	return func(rt *ReadThrough) { rt.verify = true }
}

var _ Store = (*ReadThrough)(nil)

// NewReadThrough builds a read-through store. cache is typically an FSStore
// (local disk), origin is typically an HTTPStore (server endpoint).
func NewReadThrough(cache, origin Store, opts ...ReadThroughOption) *ReadThrough {
	rt := &ReadThrough{cache: cache, origin: origin}
	for _, o := range opts {
		o(rt)
	}
	return rt
}

// PutObject is forwarded to the origin. In the current architecture no caller
// uses this (runners are read-only), but the contract requires an implementation.
// If the origin does not support writes (e.g. HTTPStore) it will return its own
// unsupported error.
func (rt *ReadThrough) PutObject(ctx context.Context, key string, body io.Reader, size int64, opts PutOptions) (*Object, error) {
	return rt.origin.PutObject(ctx, key, body, size, opts)
}

// GetObject checks the cache first. On a miss it streams the origin body into
// the cache (the cache store's own temp-file-then-rename write), validating the
// byte count and, with WithDigestVerification, the sha256 before the rename, and
// then serves the cached file. The body is never held in memory as a whole: this
// is what lets an artifact of hundreds of MiB (see WithMaxObjectBytes) pass
// through a runner.
//
// The per-object ceiling is DefaultMaxObjectBytes (16 MiB) unless ctx carries a
// larger one from WithMaxObjectBytes.
//
// Cache failures are non-fatal (fail-open, design doc §8.2) and never fail a
// fetch the origin could still serve. An origin body of at most
// DefaultMaxObjectBytes is captured in memory while it streams so it can be
// served even though the cache write failed; a larger one is fetched from the
// origin a second time and served straight through, uncached. A body that is
// itself bad (wrong size, over the ceiling, wrong digest) is an error, never
// served.
//
// An origin that reports no size (-1, a chunked response) is buffered when the
// ceiling is the 16 MiB default, which yields the size the cache needs. Above
// that it cannot be buffered or cached, so it is verified and served straight
// from the origin.
func (rt *ReadThrough) GetObject(ctx context.Context, key string) (io.ReadCloser, *Object, error) {
	// A cache hit short-circuits. Any cache failure — missing key or a broken
	// cache directory alike — falls through to the origin: the cache is a cache,
	// so nothing it can do should be able to fail a fetch that the origin could
	// still serve. The two cases are deliberately NOT distinguished here.
	if rc, obj, err := rt.cache.GetObject(ctx, key); err == nil {
		return rc, obj, nil
	}

	limit := maxObjectBytes(ctx)
	originRC, originObj, err := rt.origin.GetObject(ctx, key)
	if err != nil {
		return nil, nil, err
	}
	size := int64(-1)
	if originObj != nil {
		size = originObj.Size
	}
	if size > limit {
		_ = originRC.Close()
		return nil, nil, fmt.Errorf("objectstore/readthrough: origin content exceeds %d bytes", limit)
	}

	src := rt.newGuard(originRC, key, size, limit)
	if size < 0 {
		if limit > DefaultMaxObjectBytes {
			// Too large to buffer and not cacheable without a size.
			return src, rt.objectFor(originObj, key, -1), nil
		}
		// Within the legacy ceiling an unknown-size body is buffered, as it
		// always was, which yields the size the cache needs.
		data, err := io.ReadAll(src)
		_ = originRC.Close()
		if err != nil {
			return nil, nil, err
		}
		_, _ = rt.cache.PutObject(ctx, key, bytes.NewReader(data), int64(len(data)), PutOptions{})
		return io.NopCloser(bytes.NewReader(data)), rt.objectFor(originObj, key, int64(len(data))), nil
	}

	capture := &captureReader{r: src, limit: DefaultMaxObjectBytes}
	_, putErr := rt.cache.PutObject(ctx, key, capture, size, PutOptions{})
	if src.err != nil {
		// The origin body was bad. Whatever the cache reported is a symptom of
		// the aborted read.
		_ = originRC.Close()
		return nil, nil, src.err
	}
	if putErr == nil {
		_ = originRC.Close()
		if rc, obj, err := rt.cache.GetObject(ctx, key); err == nil {
			return rc, obj, nil
		}
		// Written but not readable back (evicted at once, or a cache that lost
		// it): serve from the origin rather than fail.
		return rt.refetch(ctx, key, limit)
	}

	// Cache write failed (the origin body was fine so far). Serve without it.
	if !capture.overflow {
		rest := rt.newGuard(io.NopCloser(io.MultiReader(bytes.NewReader(capture.buf.Bytes()), originRC)), key, size, limit)
		rest.extraClose = originRC
		return rest, rt.objectFor(originObj, key, size), nil
	}
	_ = originRC.Close()
	return rt.refetch(ctx, key, limit)
}

// refetch serves the object straight from the origin, bypassing the cache.
func (rt *ReadThrough) refetch(ctx context.Context, key string, limit int64) (io.ReadCloser, *Object, error) {
	rc, obj, err := rt.origin.GetObject(ctx, key)
	if err != nil {
		return nil, nil, err
	}
	size := int64(-1)
	if obj != nil {
		size = obj.Size
	}
	return rt.newGuard(rc, key, size, limit), rt.objectFor(obj, key, size), nil
}

// objectFor copies rather than mutates: obj belongs to the origin backend, which
// may hand out a pointer into its own state (a cached header set, say).
func (rt *ReadThrough) objectFor(obj *Object, key string, size int64) *Object {
	out := &Object{Key: key}
	if obj != nil {
		c := *obj
		out = &c
	}
	out.Size = size
	return out
}

// HeadObject checks the cache first (a local stat is nearly free). On miss — or
// on any cache failure, for the same reason as GetObject — it delegates to origin.
func (rt *ReadThrough) HeadObject(ctx context.Context, key string) (*Object, error) {
	if obj, err := rt.cache.HeadObject(ctx, key); err == nil {
		return obj, nil
	}
	return rt.origin.HeadObject(ctx, key)
}

// guardReader wraps an origin body and enforces, as it is read: the byte
// ceiling, the origin-reported size, and (when enabled) the digest. Violations
// surface as a read error at the point they are known — the digest at what
// would otherwise be EOF — so a consumer that copies to a temp file (FSStore)
// aborts before committing it. The first violation is also kept in err.
type guardReader struct {
	rc    io.ReadCloser
	size  int64
	limit int64
	n     int64
	sum   hash.Hash
	want  string
	err   error

	extraClose io.Closer
}

func (rt *ReadThrough) newGuard(rc io.ReadCloser, key string, size, limit int64) *guardReader {
	g := &guardReader{rc: rc, size: size, limit: limit}
	if rt.verify {
		if d := digestOfKey(key); d != "" {
			g.sum = sha256.New()
			g.want = d
		}
	}
	return g
}

// digestOfKey returns "sha256:<64 hex>" for a key in the artifacts layout and
// "" for anything else.
func digestOfKey(key string) string {
	d := digestFromKey(key)
	hexPart, ok := strings.CutPrefix(d, "sha256:")
	if !ok || len(hexPart) != 64 {
		return ""
	}
	if _, err := hex.DecodeString(hexPart); err != nil {
		return ""
	}
	return d
}

func (g *guardReader) Read(p []byte) (int, error) {
	if g.err != nil {
		return 0, g.err
	}
	n, err := g.rc.Read(p)
	if n > 0 {
		g.n += int64(n)
		if g.sum != nil {
			g.sum.Write(p[:n])
		}
		if g.n > g.limit {
			g.err = fmt.Errorf("objectstore/readthrough: origin content exceeds %d bytes", g.limit)
			return 0, g.err
		}
		if g.size >= 0 && g.n > g.size {
			g.err = fmt.Errorf("objectstore/readthrough: size mismatch: origin reported %d, got more bytes", g.size)
			return 0, g.err
		}
	}
	if err == io.EOF {
		if g.size >= 0 && g.n != g.size {
			g.err = fmt.Errorf("objectstore/readthrough: size mismatch: origin reported %d, got %d bytes", g.size, g.n)
			return n, g.err
		}
		if g.sum != nil {
			if got := "sha256:" + hex.EncodeToString(g.sum.Sum(nil)); got != g.want {
				g.err = fmt.Errorf("objectstore/readthrough: %w: key names %s, origin sent bytes hashing %s", ErrDigestMismatch, g.want, got)
				return n, g.err
			}
		}
		return n, io.EOF
	}
	if err != nil {
		return n, fmt.Errorf("objectstore/readthrough: read origin: %w", err)
	}
	return n, nil
}

func (g *guardReader) Close() error {
	err := g.rc.Close()
	if g.extraClose != nil {
		_ = g.extraClose.Close()
	}
	return err
}

// captureReader remembers up to limit bytes of what flows through it, so a
// body that turns out to be un-cacheable can still be served. Past the limit it
// stops remembering and sets overflow.
type captureReader struct {
	r        io.Reader
	limit    int64
	buf      bytes.Buffer
	overflow bool
}

func (c *captureReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	if n > 0 && !c.overflow {
		if int64(c.buf.Len()+n) > c.limit {
			c.overflow = true
			c.buf = bytes.Buffer{}
		} else {
			c.buf.Write(p[:n])
		}
	}
	return n, err
}
