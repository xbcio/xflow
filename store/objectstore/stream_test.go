package objectstore_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/xbcio/xflow/store/objectstore"
)

func keyAndDigest(content []byte) (string, string) {
	sum := sha256.Sum256(content)
	h := hex.EncodeToString(sum[:])
	return "artifacts/sha256/" + h[0:2] + "/" + h[2:4] + "/" + h, "sha256:" + h
}

func bigContent(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i*31 + i>>8)
	}
	return b
}

func serveContent(t *testing.T, content []byte) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", strconv.Itoa(len(content)))
		_, _ = w.Write(content)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// The legacy path keeps its 16 MiB response cap even though the streaming path
// now admits more: only a context that opts in raises it.
func TestHTTPStore_StreamingCeilingIsOptIn(t *testing.T) {
	content := bigContent(17 << 20)
	key, _ := keyAndDigest(content)
	srv := serveContent(t, content)
	hs := &objectstore.HTTPStore{BaseURL: srv.URL, Client: srv.Client()}

	rc, _, err := hs.GetObject(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	_, err = io.Copy(io.Discard, rc)
	_ = rc.Close()
	if err == nil {
		t.Fatal("legacy path accepted a 17 MiB response")
	}

	ctx := objectstore.WithMaxObjectBytes(context.Background(), 512<<20)
	rc, _, err = hs.GetObject(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	n, err := io.Copy(io.Discard, rc)
	_ = rc.Close()
	if err != nil || n != int64(len(content)) {
		t.Fatalf("streaming path: n=%d err=%v", n, err)
	}

	// And the raised ceiling is still a ceiling.
	ctx = objectstore.WithMaxObjectBytes(context.Background(), 20<<20)
	big := bigContent(21 << 20)
	srv2 := serveContent(t, big)
	hs2 := &objectstore.HTTPStore{BaseURL: srv2.URL, Client: srv2.Client()}
	rc, _, err = hs2.GetObject(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	_, err = io.Copy(io.Discard, rc)
	_ = rc.Close()
	if err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("over the raised ceiling: err=%v", err)
	}
}

// A stalled server is cut by the idle timeout on the streaming path, and the
// error names the cause rather than "context canceled".
func TestHTTPStore_StreamingIdleTimeout(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "1000000")
		_, _ = w.Write([]byte("partial"))
		w.(http.Flusher).Flush()
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	defer close(release)

	hs := &objectstore.HTTPStore{BaseURL: srv.URL, Client: srv.Client(), IdleTimeout: 150 * time.Millisecond}
	ctx := objectstore.WithMaxObjectBytes(context.Background(), 512<<20)
	rc, _, err := hs.GetObject(ctx, "artifacts/sha256/ab/cd/abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789")
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	start := time.Now()
	_, err = io.Copy(io.Discard, rc)
	if err == nil || !strings.Contains(err.Error(), "idle timeout") {
		t.Fatalf("err = %v, want idle timeout", err)
	}
	if time.Since(start) > 5*time.Second {
		t.Fatalf("took %s", time.Since(start))
	}
}

// A slow but steady transfer is not cut by the idle timeout.
func TestHTTPStore_StreamingProgressKeepsTransferAlive(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "10")
		for i := 0; i < 10; i++ {
			_, _ = w.Write([]byte("x"))
			w.(http.Flusher).Flush()
			time.Sleep(60 * time.Millisecond)
		}
	}))
	defer srv.Close()
	hs := &objectstore.HTTPStore{BaseURL: srv.URL, Client: srv.Client(), IdleTimeout: 200 * time.Millisecond}
	ctx := objectstore.WithMaxObjectBytes(context.Background(), 512<<20)
	rc, _, err := hs.GetObject(ctx, "artifacts/sha256/ab/cd/abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789")
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	n, err := io.Copy(io.Discard, rc)
	if err != nil || n != 10 {
		t.Fatalf("n=%d err=%v", n, err)
	}
}

type staticOrigin struct {
	content []byte
	gets    int
}

func (o *staticOrigin) PutObject(context.Context, string, io.Reader, int64, objectstore.PutOptions) (*objectstore.Object, error) {
	return nil, errors.New("read-only")
}
func (o *staticOrigin) GetObject(_ context.Context, key string) (io.ReadCloser, *objectstore.Object, error) {
	o.gets++
	return io.NopCloser(bytes.NewReader(o.content)), &objectstore.Object{Key: key, Size: int64(len(o.content))}, nil
}
func (o *staticOrigin) HeadObject(_ context.Context, key string) (*objectstore.Object, error) {
	return &objectstore.Object{Key: key, Size: int64(len(o.content))}, nil
}

func cacheFileCount(t *testing.T, dir string) int {
	t.Helper()
	n := 0
	_ = filepath.Walk(dir, func(_ string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			n++
		}
		return nil
	})
	return n
}

func TestReadThrough_VerifiesDigestBeforeCaching(t *testing.T) {
	good := bigContent(1 << 20)
	key, _ := keyAndDigest(good)
	bad := append([]byte(nil), good...)
	bad[len(bad)/2] ^= 0xff

	dir := t.TempDir()
	cache := objectstore.NewFSStore(dir)
	origin := &staticOrigin{content: bad}
	rt := objectstore.NewReadThrough(cache, origin, objectstore.WithDigestVerification())

	_, _, err := rt.GetObject(context.Background(), key)
	if !errors.Is(err, objectstore.ErrDigestMismatch) {
		t.Fatalf("err = %v, want ErrDigestMismatch", err)
	}
	if n := cacheFileCount(t, dir); n != 0 {
		t.Fatalf("%d files left in the cache after a digest mismatch (temp file or object)", n)
	}

	// The same key with the right bytes is cached and then served from disk.
	origin.content = good
	rc, obj, err := rt.GetObject(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := io.ReadAll(rc)
	_ = rc.Close()
	if !bytes.Equal(got, good) || obj.Size != int64(len(good)) {
		t.Fatal("content or size differs")
	}
	before := origin.gets
	rc, _, err = rt.GetObject(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	_ = rc.Close()
	if origin.gets != before {
		t.Fatal("second read went to origin; cache was not populated")
	}
}

// Above the 16 MiB default the body is streamed to the cache, not buffered, and
// still verified. An unwritable cache falls back to a second origin fetch.
func TestReadThrough_LargeStreamsAndFailsOpen(t *testing.T) {
	content := bigContent(24 << 20)
	key, _ := keyAndDigest(content)
	ctx := objectstore.WithMaxObjectBytes(context.Background(), 512<<20)

	t.Run("cached", func(t *testing.T) {
		dir := t.TempDir()
		origin := &staticOrigin{content: content}
		rt := objectstore.NewReadThrough(objectstore.NewFSStore(dir), origin, objectstore.WithDigestVerification())
		rc, _, err := rt.GetObject(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		h := sha256.New()
		n, _ := io.Copy(h, rc)
		_ = rc.Close()
		if n != int64(len(content)) || "sha256:"+hex.EncodeToString(h.Sum(nil)) != func() string { _, d := keyAndDigest(content); return d }() {
			t.Fatal("served bytes differ")
		}
		if cacheFileCount(t, dir) != 1 || origin.gets != 1 {
			t.Fatalf("files=%d gets=%d", cacheFileCount(t, dir), origin.gets)
		}
	})

	t.Run("legacy ceiling still rejects", func(t *testing.T) {
		rt := objectstore.NewReadThrough(objectstore.NewFSStore(t.TempDir()), &staticOrigin{content: content})
		if rc, _, err := rt.GetObject(context.Background(), key); err == nil {
			_ = rc.Close()
			t.Fatal("24 MiB accepted without opting in")
		}
	})

	t.Run("cache that fails immediately needs no second fetch", func(t *testing.T) {
		blocked := filepath.Join(t.TempDir(), "blocked")
		if err := os.WriteFile(blocked, []byte("file"), 0o644); err != nil {
			t.Fatal(err)
		}
		origin := &staticOrigin{content: content}
		rt := objectstore.NewReadThrough(objectstore.NewFSStore(blocked), origin, objectstore.WithDigestVerification())
		rc, _, err := rt.GetObject(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		n, err := io.Copy(io.Discard, rc)
		_ = rc.Close()
		if err != nil || n != int64(len(content)) {
			t.Fatalf("n=%d err=%v", n, err)
		}
		if origin.gets != 1 {
			t.Fatalf("origin gets = %d, want 1", origin.gets)
		}
	})

	t.Run("cache that fails after consuming the body refetches", func(t *testing.T) {
		origin := &staticOrigin{content: content}
		rt := objectstore.NewReadThrough(failLateCache{objectstore.NewFSStore(t.TempDir())}, origin, objectstore.WithDigestVerification())
		rc, _, err := rt.GetObject(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		n, err := io.Copy(io.Discard, rc)
		_ = rc.Close()
		if err != nil || n != int64(len(content)) {
			t.Fatalf("n=%d err=%v", n, err)
		}
		if origin.gets != 2 {
			t.Fatalf("origin gets = %d, want 2", origin.gets)
		}
	})
}

// failLateCache drains the body it is given and then reports failure, like a
// disk that fills up on the last write.
type failLateCache struct{ *objectstore.FSStore }

func (failLateCache) PutObject(_ context.Context, _ string, body io.Reader, _ int64, _ objectstore.PutOptions) (*objectstore.Object, error) {
	if _, err := io.Copy(io.Discard, body); err != nil {
		return nil, err
	}
	return nil, errors.New("disk full")
}
