package sqlstore

import (
	"bytes"
	"os"
	"strconv"
	"testing"

	"gorm.io/gorm"

	"github.com/xbcio/xflow/store"
	"github.com/xbcio/xflow/store/storetest"
)

// These tests run against a real MySQL (see test/env/README.md) and skip with an
// explicit reason when none is reachable, like the other sqlstore tests that
// use newEnrollTestDB. SQLite coverage of the same contract lives in
// sqlitestore/artifact_stream_test.go and always runs.

func artifactHarnessOn(t *testing.T, db *gorm.DB) storetest.ArtifactStreamHarness {
	t.Helper()
	objs := &artifactBlobRepo{db: db}
	return storetest.ArtifactStreamHarness{
		Store:   store.NewArtifactStore(objs, &artifactIndexRepo{db: db}),
		Objects: objs,
		CorruptChunk: func(t *testing.T, digest string, seq int) {
			t.Helper()
			var content string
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
	}
}

func TestMySQLArtifactStreamContract(t *testing.T) {
	db := newEnrollTestDB(t)
	storetest.ArtifactStreamContract(t, func(t *testing.T) storetest.ArtifactStreamHarness {
		return artifactHarnessOn(t, db)
	})
}

func TestMySQLArtifactChunkRowsLayout(t *testing.T) {
	db := newEnrollTestDB(t)
	h := artifactHarnessOn(t, db)
	size := 3*store.ArtifactChunkBytes + 5
	data := storetest.GenData(storetest.RandomSeed(t), size)
	ref, err := h.Store.PutStream(t.Context(), bytes.NewReader(data), int64(size), store.ArtifactMeta{Filename: "layout.bin", Namespace: "ns"})
	if err != nil {
		t.Fatal(err)
	}
	var cc, rows int
	var content string
	db.Raw("SELECT chunk_count FROM xflow_artifact_blobs WHERE content_hash = ?", ref.Digest).Scan(&cc)
	db.Raw("SELECT COUNT(*) FROM xflow_artifact_chunks WHERE content_hash = ?", ref.Digest).Scan(&rows)
	db.Raw("SELECT content FROM xflow_artifact_blobs WHERE content_hash = ?", ref.Digest).Scan(&content)
	if cc != 4 || rows != 4 || content != "" {
		t.Fatalf("chunk_count=%d chunk rows=%d inline content len=%d, want 4, 4, 0", cc, rows, len(content))
	}
}

// A row inserted without naming chunk_count (what the pre-chunking schema and
// code produced) takes the column default 0 and must be served as inline.
func TestMySQLFetchLegacyInlineRow(t *testing.T) {
	db := newEnrollTestDB(t)
	h := artifactHarnessOn(t, db)
	data := storetest.GenData(storetest.RandomSeed(t), 3000)
	digest := store.ContentHash(data)
	if err := db.Exec("INSERT INTO xflow_artifact_blobs (content_hash, content, size_bytes, created_at) VALUES (?, ?, ?, NOW(3))",
		digest, b64Bytes(data), len(data)).Error; err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if _, err := h.Store.Fetch(t.Context(), digest, &buf); err != nil {
		t.Fatalf("Fetch legacy row: %v", err)
	}
	if !bytes.Equal(buf.Bytes(), data) {
		t.Fatal("legacy row content mismatch")
	}
}

// TestMySQLArtifactStreamMemory checks that the store's peak heap is a function
// of the chunk size, not of the object size: the same bound (artifactHeapBound)
// is asserted at two object sizes (128 and 256 MiB).
func TestMySQLArtifactStreamMemory(t *testing.T) {
	db := newEnrollTestDB(t)
	h := artifactHarnessOn(t, db)
	for _, mb := range []int64{128, 256} {
		t.Run(strconv.FormatInt(mb, 10)+"MiB", func(t *testing.T) {
			storetest.ArtifactLargeRoundTrip(t, h.Store, "mem-ns", mb<<20, artifactHeapBound)
		})
	}
}

// artifactHeapBound is 10 chunks. What the store legitimately holds at once is
// the raw chunk (1 chunk), its base64 text (1.4), the owned string copy handed
// to the driver (1.4), and the MySQL driver's per-statement packet buffer, which
// it allocates fresh for each ~5.6 MiB value and may grow once (1.4 to 2.8).
// That is 5.2 to 6.6 chunks; the worst cold-start reading is about 6.5. 10 gives
// ~1.5x headroom for scheduling noise yet is under half of the smallest tested
// object (128 MiB = 32 chunks), so any whole-object buffering fails at both sizes.
const artifactHeapBound = 10 * store.ArtifactChunkBytes

// TestMySQLArtifactLargeObject streams a very large object through real MySQL.
// It is opt-in because it moves hundreds of MiB: set
// XFLOW_TEST_LARGE_ARTIFACT_MB (512 is the product limit).
func TestMySQLArtifactLargeObject(t *testing.T) {
	mb, _ := strconv.Atoi(os.Getenv("XFLOW_TEST_LARGE_ARTIFACT_MB"))
	if mb <= 0 {
		t.Skip("set XFLOW_TEST_LARGE_ARTIFACT_MB (e.g. 512) to run")
	}
	db := newEnrollTestDB(t)
	h := artifactHarnessOn(t, db)
	storetest.ArtifactLargeRoundTrip(t, h.Store, "large-ns", int64(mb)<<20, artifactHeapBound)
}
