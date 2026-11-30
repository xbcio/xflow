package store_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"

	"github.com/xbcio/xflow/store"
	"github.com/xbcio/xflow/store/objectstore"
)

// objectstore cannot import store, so it carries its own copy of the 16 MiB
// default read ceiling. This pins the two together.
func TestObjectstoreDefaultCeilingMatchesMaxArtifactBytes(t *testing.T) {
	if objectstore.DefaultMaxObjectBytes != store.MaxArtifactBytes {
		t.Fatalf("objectstore.DefaultMaxObjectBytes = %d, store.MaxArtifactBytes = %d", objectstore.DefaultMaxObjectBytes, int64(store.MaxArtifactBytes))
	}
}

// bigOrigin serves one object from memory and reports its size, like an
// HTTPStore talking to a server that sets Content-Length.
type bigOrigin struct{ data []byte }

func (o bigOrigin) PutObject(context.Context, string, io.Reader, int64, objectstore.PutOptions) (*objectstore.Object, error) {
	return nil, errors.New("read-only")
}
func (o bigOrigin) GetObject(_ context.Context, key string) (io.ReadCloser, *objectstore.Object, error) {
	return io.NopCloser(bytes.NewReader(o.data)), &objectstore.Object{Key: key, Size: int64(len(o.data))}, nil
}
func (o bigOrigin) HeadObject(_ context.Context, key string) (*objectstore.Object, error) {
	return &objectstore.Object{Key: key, Size: int64(len(o.data))}, nil
}

// Fetch raises the read ceiling for its own call only: a 17 MiB object comes
// through Fetch, while Open (the wasm/script path) still refuses it.
func TestFetchRaisesCeilingOpenKeepsIt(t *testing.T) {
	data := bytes.Repeat([]byte("native"), (17<<20)/6+1)[:17<<20]
	digest := store.ContentHash(data)
	cache := objectstore.NewFSStore(t.TempDir())
	rt := objectstore.NewReadThrough(cache, bigOrigin{data}, objectstore.WithDigestVerification())
	as := store.NewArtifactStore(rt, nil)

	var buf bytes.Buffer
	ref, err := as.Fetch(context.Background(), digest, &buf)
	if err != nil || ref.Size != int64(len(data)) || !bytes.Equal(buf.Bytes(), data) {
		t.Fatalf("Fetch of 17 MiB: ref=%+v err=%v", ref, err)
	}

	// A fresh store and cache so the object is not already cached.
	rt2 := objectstore.NewReadThrough(objectstore.NewFSStore(t.TempDir()), bigOrigin{data})
	if rc, _, err := store.NewArtifactStore(rt2, nil).Open(context.Background(), digest); err == nil {
		_ = rc.Close()
		t.Fatal("Open accepted a 17 MiB artifact; the legacy 16 MiB ceiling must hold")
	}
}

// Fetch reports a body that does not hash to its digest as ErrDigestMismatch
// and the verifying cache keeps nothing.
func TestFetchThroughVerifyingCacheRejectsWrongBytes(t *testing.T) {
	good := bytes.Repeat([]byte("a"), 1<<20)
	digest := store.ContentHash(good)
	bad := bytes.Repeat([]byte("b"), 1<<20)
	cacheDir := t.TempDir()
	cache := objectstore.NewFSStore(cacheDir)
	rt := objectstore.NewReadThrough(cache, bigOrigin{bad}, objectstore.WithDigestVerification())
	as := store.NewArtifactStore(rt, nil)

	var buf bytes.Buffer
	_, err := as.Fetch(context.Background(), digest, &buf)
	if !errors.Is(err, store.ErrDigestMismatch) {
		t.Fatalf("err = %v, want store.ErrDigestMismatch", err)
	}
	if _, err := cache.HeadObject(context.Background(), store.ObjectKeyForDigest(digest)); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("the wrong bytes were cached: %v", err)
	}
}
