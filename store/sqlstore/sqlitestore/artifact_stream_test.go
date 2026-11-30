package sqlitestore

import (
	"strconv"
	"testing"

	"github.com/xbcio/xflow/store"
	"github.com/xbcio/xflow/store/objectstore"
	"github.com/xbcio/xflow/store/sqlstore"
	"github.com/xbcio/xflow/store/storetest"
)

func newArtifactHarness(t *testing.T) (storetest.ArtifactStreamHarness, *sqlstore.Provider) {
	t.Helper()
	p := newTestProvider(t)
	objs, ok := p.ArtifactObjects().(objectstore.ChunkedPutter)
	if !ok {
		t.Fatal("sqlstore artifact objects must implement objectstore.ChunkedPutter")
	}
	return storetest.ArtifactStreamHarness{
		Store:   store.NewArtifactStore(p.ArtifactObjects(), p.ArtifactIndex()),
		Objects: objs,
		CorruptChunk: func(t *testing.T, digest string, seq int) {
			t.Helper()
			var content string
			db := p.DB()
			if err := db.Raw("SELECT content FROM xflow_artifact_chunks WHERE content_hash = ? AND seq = ?", digest, seq).Scan(&content).Error; err != nil || content == "" {
				t.Fatalf("read chunk: %q %v", content, err)
			}
			flipped := "A"
			if content[0] == 'A' {
				flipped = "B"
			}
			if err := db.Exec("UPDATE xflow_artifact_chunks SET content = ? WHERE content_hash = ? AND seq = ?", flipped+content[1:], digest, seq).Error; err != nil {
				t.Fatal(err)
			}
		},
	}, p
}

func TestSQLiteArtifactStreamContract(t *testing.T) {
	storetest.ArtifactStreamContract(t, func(t *testing.T) storetest.ArtifactStreamHarness {
		h, _ := newArtifactHarness(t)
		return h
	})
}

// A row written before chunk_count existed (the column default, 0) must still
// be served by Fetch as an inline artifact.
func TestSQLiteFetchLegacyInlineRow(t *testing.T) {
	h, p := newArtifactHarness(t)
	data := storetest.GenData(storetest.RandomSeed(t), 3000)
	digest := store.ContentHash(data)
	// Insert without naming chunk_count, as the pre-chunking schema did.
	if err := p.DB().Exec("INSERT INTO xflow_artifact_blobs (content_hash, content, size_bytes, created_at) VALUES (?, ?, ?, CURRENT_TIMESTAMP)",
		digest, b64(data), len(data)).Error; err != nil {
		t.Fatal(err)
	}
	var buf sink
	if _, err := h.Store.Fetch(t.Context(), digest, &buf); err != nil {
		t.Fatalf("Fetch legacy row: %v", err)
	}
	if string(buf.b) != string(data) {
		t.Fatal("legacy row content mismatch")
	}
}

// TestSQLiteArtifactStreamMemory asserts the same chunk-unit heap bound at two
// object sizes; see artifactHeapBound in sqlstore/artifact_stream_test.go for
// the rationale (SQLite copies the value into its own memory, so it holds less
// than the MySQL driver does).
func TestSQLiteArtifactStreamMemory(t *testing.T) {
	h, _ := newArtifactHarness(t)
	for _, mb := range []int64{128, 256} {
		t.Run(strconv.FormatInt(mb, 10)+"MiB", func(t *testing.T) {
			storetest.ArtifactLargeRoundTrip(t, h.Store, "mem-ns", mb<<20, 10*store.ArtifactChunkBytes)
		})
	}
}

func TestSQLiteChunkRowsLayout(t *testing.T) {
	h, p := newArtifactHarness(t)
	size := 3*store.ArtifactChunkBytes + 5
	data := storetest.GenData(storetest.RandomSeed(t), size)
	ref, err := h.Store.PutStream(t.Context(), bytesReader(data), int64(size), store.ArtifactMeta{Filename: "layout.bin", Namespace: "ns"})
	if err != nil {
		t.Fatal(err)
	}
	var cc, rows int
	var content string
	db := p.DB()
	db.Raw("SELECT chunk_count FROM xflow_artifact_blobs WHERE content_hash = ?", ref.Digest).Scan(&cc)
	db.Raw("SELECT COUNT(*) FROM xflow_artifact_chunks WHERE content_hash = ?", ref.Digest).Scan(&rows)
	db.Raw("SELECT content FROM xflow_artifact_blobs WHERE content_hash = ?", ref.Digest).Scan(&content)
	if cc != 4 || rows != 4 || content != "" {
		t.Fatalf("chunk_count=%d chunk rows=%d inline content len=%d, want 4, 4, 0", cc, rows, len(content))
	}
}

func TestSQLiteArtifactAttrsContract(t *testing.T) {
	storetest.ArtifactAttrsContract(t, func(t *testing.T) *store.ArtifactStore {
		h, _ := newArtifactHarness(t)
		return h.Store
	})
}
