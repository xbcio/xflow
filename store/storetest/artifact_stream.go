package storetest

import (
	"bytes"
	"context"
	crand "crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"testing"

	"github.com/xbcio/xflow/store"
	"github.com/xbcio/xflow/store/objectstore"
)

// ArtifactStreamHarness is what ArtifactStreamContract needs from one backend.
type ArtifactStreamHarness struct {
	// Store is an authoritative ArtifactStore (objects + index) on the backend.
	Store *store.ArtifactStore
	// Objects is the backend's object store, used to simulate an interrupted
	// chunked write directly. It must be the same one Store writes to.
	Objects objectstore.ChunkedPutter
	// CorruptChunk changes the stored bytes of chunk seq of digest so they
	// still decode but no longer hash to the digest.
	CorruptChunk func(t *testing.T, digest string, seq int)
}

// GenData returns n deterministic pseudo-random bytes for seed.
func GenData(seed uint64, n int) []byte {
	b := make([]byte, n)
	_, _ = io.ReadFull(NewGenReader(seed, int64(n)), b)
	return b
}

// NewGenReader returns a reader of n deterministic pseudo-random bytes that
// holds no more than a few bytes of state, so tests can stream large objects.
func NewGenReader(seed uint64, n int64) io.Reader {
	return &genReader{rng: rand.NewPCG(seed, seed^0x9e3779b97f4a7c15), left: n}
}

type genReader struct {
	rng  *rand.PCG
	left int64
}

func (g *genReader) Read(p []byte) (int, error) {
	if g.left <= 0 {
		return 0, io.EOF
	}
	if int64(len(p)) > g.left {
		p = p[:g.left]
	}
	var w [8]byte
	for i := 0; i < len(p); i += 8 {
		binary.LittleEndian.PutUint64(w[:], g.rng.Uint64())
		copy(p[i:], w[:])
	}
	g.left -= int64(len(p))
	return len(p), nil
}

// RandomSeed returns a fresh seed so persistent backends never see the same
// content twice across runs.
func RandomSeed(t testing.TB) uint64 {
	t.Helper()
	var b [8]byte
	if _, err := crand.Read(b[:]); err != nil {
		t.Fatal(err)
	}
	return binary.LittleEndian.Uint64(b[:])
}

type forbiddenReader struct{ t *testing.T }

func (f forbiddenReader) Read([]byte) (int, error) {
	f.t.Helper()
	f.t.Error("reader was consumed but the request should have been rejected first")
	return 0, io.EOF
}

// cancelAfter yields data and cancels ctx once n bytes have been handed out.
type cancelAfter struct {
	r      io.Reader
	n      int
	cancel context.CancelFunc
	seen   int
}

func (c *cancelAfter) Read(p []byte) (int, error) {
	k, err := c.r.Read(p)
	c.seen += k
	if c.seen >= c.n {
		c.cancel()
	}
	return k, err
}

type failAfter struct {
	r io.Reader
	n int
}

func (f *failAfter) Read(p []byte) (int, error) {
	if f.n <= 0 {
		return 0, errors.New("simulated upload failure")
	}
	if len(p) > f.n {
		p = p[:f.n]
	}
	k, err := f.r.Read(p)
	f.n -= k
	return k, err
}

type failWriter struct{}

func (failWriter) Write([]byte) (int, error) { return 0, errors.New("disk full") }

// ArtifactStreamContract exercises PutStream and Fetch of store.ArtifactStore
// against one backend. Every case uses fresh random content so a persistent
// backend can hold rows from earlier runs.
func ArtifactStreamContract(t *testing.T, newHarness func(t *testing.T) ArtifactStreamHarness) {
	t.Helper()
	ctx := context.Background()
	const C = store.ArtifactChunkBytes
	ns := fmt.Sprintf("stream-contract-%x", RandomSeed(t))

	fetch := func(t *testing.T, s *store.ArtifactStore, digest string) ([]byte, store.ArtifactRef, error) {
		t.Helper()
		var buf bytes.Buffer
		ref, err := s.Fetch(ctx, digest, &buf)
		return buf.Bytes(), ref, err
	}

	t.Run("RoundTrip", func(t *testing.T) {
		h := newHarness(t)
		for _, size := range []int{0, 1, C - 1, C, C + 1, 3*C + 5} {
			t.Run(fmt.Sprintf("size=%d", size), func(t *testing.T) {
				data := GenData(RandomSeed(t), size)
				for _, declared := range []int64{int64(size), -1} {
					ref, err := h.Store.PutStream(ctx, bytes.NewReader(data), declared, store.ArtifactMeta{
						Filename: fmt.Sprintf("rt-%d-%d.bin", size, declared), Namespace: ns, Version: "v1",
					})
					if err != nil {
						t.Fatalf("PutStream(declared=%d) error = %v", declared, err)
					}
					if ref.Digest != store.ContentHash(data) || ref.Size != int64(size) {
						t.Fatalf("PutStream ref = %+v, want digest %s size %d", ref, store.ContentHash(data), size)
					}
					got, fref, err := fetch(t, h.Store, ref.Digest)
					if err != nil {
						t.Fatalf("Fetch error = %v", err)
					}
					if !bytes.Equal(got, data) || fref.Size != int64(size) {
						t.Fatalf("Fetch returned %d bytes (ref size %d), want %d identical bytes", len(got), fref.Size, size)
					}
				}
				ref, err := h.Store.Stat(ctx, store.ContentHash(data))
				if err != nil || ref.Size != int64(size) {
					t.Fatalf("Stat = (%+v, %v), want size %d", ref, err, size)
				}
				if ok, err := h.Store.HasReference(ctx, ns, store.ContentHash(data)); err != nil || !ok {
					t.Fatalf("HasReference = (%v, %v), want true", ok, err)
				}
			})
		}
	})

	t.Run("DedupAcrossPutAndPutStream", func(t *testing.T) {
		h := newHarness(t)
		data := GenData(RandomSeed(t), C+123)
		a, err := h.Store.PutStream(ctx, bytes.NewReader(data), int64(len(data)), store.ArtifactMeta{Filename: "dedup-a.bin", Namespace: ns})
		if err != nil {
			t.Fatalf("first PutStream: %v", err)
		}
		b, err := h.Store.PutStream(ctx, bytes.NewReader(data), -1, store.ArtifactMeta{Filename: "dedup-b.bin", Namespace: ns, Version: "v2"})
		if err != nil {
			t.Fatalf("second PutStream of identical content: %v", err)
		}
		if a.Digest != b.Digest {
			t.Fatalf("digests differ: %s vs %s", a.Digest, b.Digest)
		}
		small := GenData(RandomSeed(t), 1000)
		p, err := h.Store.Put(ctx, small, store.ArtifactMeta{Filename: "dedup-small.bin", Namespace: ns})
		if err != nil {
			t.Fatalf("Put: %v", err)
		}
		q, err := h.Store.PutStream(ctx, bytes.NewReader(small), 1000, store.ArtifactMeta{Filename: "dedup-small2.bin", Namespace: ns})
		if err != nil || q.Digest != p.Digest {
			t.Fatalf("PutStream over an inline Put = (%+v, %v), want dedup success", q, err)
		}
		if got, _, err := fetch(t, h.Store, p.Digest); err != nil || !bytes.Equal(got, small) {
			t.Fatalf("Fetch after dedup = (%d bytes, %v)", len(got), err)
		}
	})

	t.Run("VersionConflictAndIdempotentRebind", func(t *testing.T) {
		h := newHarness(t)
		a := GenData(RandomSeed(t), C+1)
		b := GenData(RandomSeed(t), C+2)
		meta := store.ArtifactMeta{Filename: "vc.bin", Namespace: ns, Version: "v1"}
		if _, err := h.Store.PutStream(ctx, bytes.NewReader(a), -1, meta); err != nil {
			t.Fatalf("first bind: %v", err)
		}
		if _, err := h.Store.PutStream(ctx, bytes.NewReader(a), -1, meta); err != nil {
			t.Fatalf("rebind of same content must succeed: %v", err)
		}
		if _, err := h.Store.PutStream(ctx, bytes.NewReader(b), -1, meta); !errors.Is(err, store.ErrVersionConflict) {
			t.Fatalf("rebind to other content error = %v, want ErrVersionConflict", err)
		}
	})

	t.Run("ValidationBeforeReading", func(t *testing.T) {
		h := newHarness(t)
		fr := forbiddenReader{t}
		if _, err := h.Store.PutStream(ctx, fr, -1, store.ArtifactMeta{Filename: "a/b.bin", Namespace: ns}); !errors.Is(err, store.ErrInvalidFilename) {
			t.Fatalf("bad filename error = %v", err)
		}
		if _, err := h.Store.PutStream(ctx, fr, -1, store.ArtifactMeta{Filename: "ok.bin", Version: "sha256-abc", Namespace: ns}); !errors.Is(err, store.ErrInvalidVersion) {
			t.Fatalf("bad version error = %v", err)
		}
		if _, err := h.Store.PutStream(ctx, fr, store.MaxLargeArtifactBytes+1, store.ArtifactMeta{Filename: "big.bin", Namespace: ns}); !errors.Is(err, store.ErrArtifactTooLarge) {
			t.Fatalf("declared oversize error = %v, want ErrArtifactTooLarge", err)
		}
	})

	t.Run("DeclaredSizeMismatchLeavesNothing", func(t *testing.T) {
		h := newHarness(t)
		data := GenData(RandomSeed(t), C+10)
		for _, declared := range []int64{int64(len(data)) - 1, int64(len(data)) + 1} {
			_, err := h.Store.PutStream(ctx, bytes.NewReader(data), declared, store.ArtifactMeta{Filename: "mm.bin", Namespace: ns})
			if !errors.Is(err, store.ErrArtifactSizeMismatch) {
				t.Fatalf("declared %d error = %v, want ErrArtifactSizeMismatch", declared, err)
			}
		}
		if _, err := h.Store.Stat(ctx, store.ContentHash(data)); !errors.Is(err, objectstore.ErrNotFound) {
			t.Fatalf("Stat after rejected upload = %v, want ErrNotFound", err)
		}
	})

	t.Run("CancelMidUploadLeavesNothingAndRetrySucceeds", func(t *testing.T) {
		h := newHarness(t)
		seed := RandomSeed(t)
		size := 3*C + 5
		data := GenData(seed, size)
		digest := store.ContentHash(data)
		meta := store.ArtifactMeta{Filename: "cancel.bin", Namespace: ns, Version: "v1"}

		cctx, cancel := context.WithCancel(ctx)
		_, err := h.Store.PutStream(cctx, &cancelAfter{r: bytes.NewReader(data), n: 2 * C, cancel: cancel}, int64(size), meta)
		cancel()
		if err == nil {
			t.Fatal("PutStream with a cancelled context succeeded")
		}
		if _, err := h.Store.Stat(ctx, digest); !errors.Is(err, objectstore.ErrNotFound) {
			t.Fatalf("Stat after cancelled upload = %v, want ErrNotFound", err)
		}
		if _, _, err := fetch(t, h.Store, digest); !errors.Is(err, objectstore.ErrNotFound) {
			t.Fatalf("Fetch after cancelled upload = %v, want ErrNotFound", err)
		}
		if ok, _ := h.Store.HasReference(ctx, ns, digest); ok {
			t.Fatal("cancelled upload left an identity row")
		}
		if _, err := h.Store.PutStream(ctx, bytes.NewReader(data), int64(size), meta); err != nil {
			t.Fatalf("retry PutStream: %v", err)
		}
		if got, _, err := fetch(t, h.Store, digest); err != nil || !bytes.Equal(got, data) {
			t.Fatalf("Fetch after retry = (%d bytes, %v)", len(got), err)
		}
	})

	t.Run("OrphanChunksFromFailedBackendWriteAreOverwritten", func(t *testing.T) {
		h := newHarness(t)
		if h.Objects == nil {
			t.Skip("backend has no ChunkedPutter handle")
		}
		data := GenData(RandomSeed(t), 3*C+7)
		digest := store.ContentHash(data)
		key := store.ObjectKeyForDigest(digest)

		// A failed attempt that wrote two chunks of WRONG bytes under this
		// digest's key before dying, as a crashed or corrupted uploader might.
		garbage := GenData(RandomSeed(t), 3*C+7)
		_, err := h.Objects.PutObjectChunked(ctx, key, &failAfter{r: bytes.NewReader(garbage), n: 2*C + 3}, int64(len(data)), C, objectstore.PutOptions{IfNoneMatch: true})
		if err == nil {
			t.Fatal("interrupted PutObjectChunked succeeded")
		}
		if _, err := h.Store.Stat(ctx, digest); !errors.Is(err, objectstore.ErrNotFound) {
			t.Fatalf("Stat after interrupted write = %v, want ErrNotFound (blob row is the commit point)", err)
		}
		if _, err := h.Store.PutStream(ctx, bytes.NewReader(data), int64(len(data)), store.ArtifactMeta{Filename: "orphan.bin", Namespace: ns}); err != nil {
			t.Fatalf("retry PutStream over orphans: %v", err)
		}
		if got, _, err := fetch(t, h.Store, digest); err != nil || !bytes.Equal(got, data) {
			t.Fatalf("Fetch after retry over orphans = (%d bytes, %v)", len(got), err)
		}
	})

	t.Run("FetchDetectsCorruptedChunk", func(t *testing.T) {
		h := newHarness(t)
		if h.CorruptChunk == nil {
			t.Skip("backend offers no corruption hook")
		}
		data := GenData(RandomSeed(t), 2*C+1)
		ref, err := h.Store.PutStream(ctx, bytes.NewReader(data), -1, store.ArtifactMeta{Filename: "rot.bin", Namespace: ns})
		if err != nil {
			t.Fatal(err)
		}
		h.CorruptChunk(t, ref.Digest, 1)
		if _, _, err := fetch(t, h.Store, ref.Digest); !errors.Is(err, store.ErrDigestMismatch) {
			t.Fatalf("Fetch of corrupted chunk error = %v, want ErrDigestMismatch", err)
		}
	})

	t.Run("FetchOfInlinePutArtifact", func(t *testing.T) {
		h := newHarness(t)
		data := GenData(RandomSeed(t), 5000)
		ref, err := h.Store.Put(ctx, data, store.ArtifactMeta{Filename: "inline.bin", Namespace: ns})
		if err != nil {
			t.Fatal(err)
		}
		got, fref, err := fetch(t, h.Store, ref.Digest)
		if err != nil || !bytes.Equal(got, data) || fref.Size != 5000 {
			t.Fatalf("Fetch of inline artifact = (%d bytes, %+v, %v)", len(got), fref, err)
		}
		// And Open still serves an inline artifact.
		rc, _, err := h.Store.Open(ctx, ref.Digest)
		if err != nil {
			t.Fatal(err)
		}
		_ = rc.Close()
	})

	t.Run("FetchErrors", func(t *testing.T) {
		h := newHarness(t)
		if _, _, err := fetch(t, h.Store, store.ContentHash([]byte("never stored "+ns))); !errors.Is(err, objectstore.ErrNotFound) {
			t.Fatalf("Fetch of unknown digest = %v, want ErrNotFound", err)
		}
		if _, err := h.Store.Fetch(ctx, "sha256:zz", io.Discard); err == nil {
			t.Fatal("Fetch accepted an invalid digest")
		}
		data := GenData(RandomSeed(t), C+1)
		ref, err := h.Store.PutStream(ctx, bytes.NewReader(data), -1, store.ArtifactMeta{Filename: "we.bin", Namespace: ns})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := h.Store.Fetch(ctx, ref.Digest, failWriter{}); err == nil {
			t.Fatal("Fetch ignored a failing writer")
		}
	})
}
