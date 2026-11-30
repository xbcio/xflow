package storetest

import (
	"bytes"
	"testing"

	"github.com/xbcio/xflow/store"
)

// ArtifactAttrsContract pins the kind/arch metadata of artifact identities: it
// is recorded at upload, read back per namespace, and a native binding wins
// over a plain one for the same bytes.
func ArtifactAttrsContract(t *testing.T, newStore func(t *testing.T) *store.ArtifactStore) {
	t.Helper()
	ctx := t.Context()
	as := newStore(t)

	native := []byte("native-bytes-amd64")
	ref, err := as.PutStream(ctx, bytes.NewReader(native), int64(len(native)),
		store.ArtifactMeta{Filename: "tool", Namespace: "ns1", Kind: "native", Arch: "amd64"})
	if err != nil {
		t.Fatal(err)
	}
	plain := []byte("plain script")
	pref, err := as.Put(ctx, plain, store.ArtifactMeta{Filename: "s.js", Namespace: "ns1"})
	if err != nil {
		t.Fatal(err)
	}

	got, found, supported, err := as.LookupAttrs(ctx, "ns1", ref.Digest)
	if err != nil || !supported || !found || got != (store.ArtifactAttrs{Kind: "native", Arch: "amd64"}) {
		t.Fatalf("native attrs = %+v found=%v supported=%v err=%v", got, found, supported, err)
	}
	got, found, _, err = as.LookupAttrs(ctx, "ns1", pref.Digest)
	if err != nil || !found || got != (store.ArtifactAttrs{}) {
		t.Fatalf("plain attrs = %+v found=%v err=%v, want empty kind", got, found, err)
	}
	// Another namespace has no row, so nothing is disclosed about the digest.
	if _, found, _, err = as.LookupAttrs(ctx, "ns2", ref.Digest); err != nil || found {
		t.Fatalf("foreign namespace found=%v err=%v", found, err)
	}

	// The same bytes bound first as plain, then as native: native wins.
	if _, err := as.Put(ctx, native, store.ArtifactMeta{Filename: "as-plain", Namespace: "ns3"}); err != nil {
		t.Fatal(err)
	}
	if _, err := as.Put(ctx, native, store.ArtifactMeta{Filename: "as-native", Namespace: "ns3", Kind: "native", Arch: "arm64"}); err != nil {
		t.Fatal(err)
	}
	got, found, _, err = as.LookupAttrs(ctx, "ns3", ref.Digest)
	if err != nil || !found || got != (store.ArtifactAttrs{Kind: "native", Arch: "arm64"}) {
		t.Fatalf("mixed bindings attrs = %+v found=%v err=%v, want the native row", got, found, err)
	}
}
