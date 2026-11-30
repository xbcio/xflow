package memstore

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/xbcio/xflow/store"
)

// ArtifactIndex is an in-memory store.ArtifactIndex. Paired with
// objectstore.MemStore it gives store.NewArtifactStore a fully in-memory
// backend for tests.
type ArtifactIndex struct {
	mu   sync.Mutex
	rows []*store.ArtifactVersion
}

var (
	_ store.ArtifactIndex     = (*ArtifactIndex)(nil)
	_ store.ArtifactAttrIndex = (*ArtifactIndex)(nil)
)

// LookupAttrs implements store.ArtifactAttrIndex.
func (a *ArtifactIndex) LookupAttrs(_ context.Context, namespace, digest string) (store.ArtifactAttrs, bool, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	var out store.ArtifactAttrs
	found := false
	for _, r := range a.rows {
		if r.Namespace != namespace || r.Digest != digest {
			continue
		}
		if !found || (r.Kind != "" && out.Kind == "") {
			out = store.ArtifactAttrs{Kind: r.Kind, Arch: r.Arch}
		}
		found = true
	}
	return out, found, nil
}

// NewArtifactIndex returns an empty index.
func NewArtifactIndex() *ArtifactIndex { return &ArtifactIndex{} }

// Bind implements store.ArtifactIndex.
func (a *ArtifactIndex) Bind(_ context.Context, id store.ArtifactIdentity) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, r := range a.rows {
		if r.Namespace == id.Namespace && r.Filename == id.Filename && r.Version == id.Version {
			if r.Digest != id.Digest {
				return store.ErrVersionConflict
			}
			return nil
		}
	}
	a.rows = append(a.rows, &store.ArtifactVersion{ArtifactIdentity: id, CreatedAt: time.Now()})
	return nil
}

// HasReference implements store.ArtifactIndex.
func (a *ArtifactIndex) HasReference(_ context.Context, namespace, digest string) (bool, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, r := range a.rows {
		if r.Namespace == namespace && r.Digest == digest {
			return true, nil
		}
	}
	return false, nil
}

// CountReferences implements store.ArtifactIndex.
func (a *ArtifactIndex) CountReferences(_ context.Context, digest string) (int64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	var n int64
	for _, r := range a.rows {
		if r.Digest == digest {
			n++
		}
	}
	return n, nil
}

// ListLatestVersions implements store.ArtifactIndex.
func (a *ArtifactIndex) ListLatestVersions(_ context.Context, namespace string, opts store.ListOptions) ([]*store.ArtifactVersion, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	latest := map[string]*store.ArtifactVersion{}
	for _, r := range a.rows { // rows are in insertion order, so later wins
		if r.Namespace == namespace {
			c := *r
			latest[r.Filename] = &c
		}
	}
	out := make([]*store.ArtifactVersion, 0, len(latest))
	for _, v := range latest {
		out = append(out, v)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Filename < out[j].Filename })
	return paginate(out, opts), nil
}

// ListVersions implements store.ArtifactIndex.
func (a *ArtifactIndex) ListVersions(_ context.Context, namespace, filename string, opts store.ListOptions) ([]*store.ArtifactVersion, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	var out []*store.ArtifactVersion
	for i := len(a.rows) - 1; i >= 0; i-- { // newest first
		r := a.rows[i]
		if r.Namespace == namespace && r.Filename == filename {
			c := *r
			out = append(out, &c)
		}
	}
	return paginate(out, opts), nil
}
