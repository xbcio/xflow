package store_test

import (
	"context"
	"errors"
	"io"
	"os"
	"testing"

	"github.com/xbcio/xflow/store"
	"github.com/xbcio/xflow/store/objectstore"
)

// zeroReader is an endless stream of zero bytes that counts what it served.
type zeroReader struct{ n int64 }

func (z *zeroReader) Read(p []byte) (int, error) {
	clear(p)
	z.n += int64(len(p))
	return len(p), nil
}

// An undeclared-size body is capped by the read limit, not by trust in the
// caller: PutStream stops one byte past the ceiling and stores nothing.
func TestPutStreamRejectsUndeclaredOversizeBody(t *testing.T) {
	objs := objectstore.NewMemStore()
	s := store.NewArtifactStore(objs, nil)
	z := &zeroReader{}
	_, err := s.PutStream(context.Background(), z, -1, store.ArtifactMeta{Filename: "huge.bin"})
	if !errors.Is(err, store.ErrArtifactTooLarge) {
		t.Fatalf("PutStream error = %v, want ErrArtifactTooLarge", err)
	}
	if z.n > store.MaxLargeArtifactBytes+1<<20 {
		t.Fatalf("read %d bytes, want it to stop at about %d", z.n, int64(store.MaxLargeArtifactBytes))
	}
}

func TestPutStreamRemovesItsSpoolFile(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("TMPDIR", dir)
	s := store.NewArtifactStore(objectstore.NewMemStore(), nil)
	for _, body := range []io.Reader{io.LimitReader(&zeroReader{}, 1000), io.MultiReader(io.LimitReader(&zeroReader{}, 10), errReader{})} {
		_, _ = s.PutStream(context.Background(), body, -1, store.ArtifactMeta{Filename: "x.bin"})
	}
	left, _ := os.ReadDir(dir)
	if len(left) != 0 {
		t.Fatalf("%d spool files left behind", len(left))
	}
}

type errReader struct{}

func (errReader) Read([]byte) (int, error) { return 0, errors.New("boom") }
