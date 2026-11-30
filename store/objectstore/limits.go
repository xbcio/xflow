package objectstore

import "context"

// DefaultMaxObjectBytes is the ceiling every read path in this package applies
// unless the caller raises it with WithMaxObjectBytes. It equals
// store.MaxArtifactBytes (16 MiB); a test in package store pins the two
// together. It is defined here because store imports objectstore.
const DefaultMaxObjectBytes int64 = 16 << 20

type maxObjectBytesKey struct{}

// WithMaxObjectBytes returns a context that raises (or lowers) the per-object
// byte ceiling for reads made with it: HTTPStore refuses a longer response and
// ReadThrough refuses to cache one.
//
// The ceiling travels in the context rather than in the Store because the
// same HTTPStore and ReadThrough instances serve two callers with different
// limits: the legacy whole-buffer path (store.ArtifactStore.Open, 16 MiB, for
// wasm and script artifacts) and the streaming path (store.ArtifactStore.Fetch,
// up to store.MaxLargeArtifactBytes). Only the streaming caller opts in, so
// the legacy path keeps its limit without any change.
func WithMaxObjectBytes(ctx context.Context, n int64) context.Context {
	return context.WithValue(ctx, maxObjectBytesKey{}, n)
}

func maxObjectBytes(ctx context.Context) int64 {
	if n, ok := ctx.Value(maxObjectBytesKey{}).(int64); ok && n > 0 {
		return n
	}
	return DefaultMaxObjectBytes
}
