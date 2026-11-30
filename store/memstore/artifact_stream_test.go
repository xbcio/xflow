package memstore

import (
	"testing"

	"github.com/xbcio/xflow/store"
	"github.com/xbcio/xflow/store/objectstore"
	"github.com/xbcio/xflow/store/storetest"
)

func TestArtifactStreamContract(t *testing.T) {
	storetest.ArtifactStreamContract(t, func(t *testing.T) storetest.ArtifactStreamHarness {
		objs := objectstore.NewMemStore()
		return storetest.ArtifactStreamHarness{
			Store:   store.NewArtifactStore(objs, NewArtifactIndex()),
			Objects: objs,
			CorruptChunk: func(t *testing.T, digest string, seq int) {
				if !objs.CorruptForTest(store.ObjectKeyForDigest(digest), seq) {
					t.Fatalf("no chunk %d for %s", seq, digest)
				}
			},
		}
	})
}

func TestArtifactAttrsContract(t *testing.T) {
	storetest.ArtifactAttrsContract(t, func(t *testing.T) *store.ArtifactStore {
		return store.NewArtifactStore(objectstore.NewMemStore(), NewArtifactIndex())
	})
}
