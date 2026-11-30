package nativeroute

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/xbcio/xflow/ext/native"
	"github.com/xbcio/xflow/store"
	"github.com/xbcio/xflow/store/memstore"
	"github.com/xbcio/xflow/store/objectstore"
	"github.com/xbcio/xflow/types"
)

func nativeNode(digest any) types.NodeDef {
	return types.NodeDef{Name: "n", Type: NodeType, Parameters: map[string]any{"artifact_digest": digest}}
}

func TestFeatures(t *testing.T) {
	ctx := t.Context()
	as := store.NewArtifactStore(objectstore.NewMemStore(), memstore.NewArtifactIndex())
	bin := []byte("binary")
	ref, err := as.PutStream(ctx, strings.NewReader(string(bin)), int64(len(bin)),
		store.ArtifactMeta{Filename: "b", Namespace: "ns", Kind: "native", Arch: "arm64"})
	if err != nil {
		t.Fatal(err)
	}
	script, err := as.Put(ctx, []byte("js"), store.ArtifactMeta{Filename: "s.js", Namespace: "ns"})
	if err != nil {
		t.Fatal(err)
	}
	legacy, err := as.Put(ctx, []byte("legacy native"), store.ArtifactMeta{Filename: "l", Namespace: "ns", Kind: "native"})
	if err != nil {
		t.Fatal(err)
	}

	got, err := Features(ctx, as, "ns", nativeNode(ref.Digest))
	if want := []string{FeatureSandbox, "arch.arm64"}; err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("Features = %v, %v; want %v", got, err, want)
	}
	if got, err := Features(ctx, as, "ns", types.NodeDef{Type: "xflow.http"}); got != nil || err != nil {
		t.Fatalf("other node type = %v, %v; want nil", got, err)
	}

	for name, c := range map[string]struct {
		as     *store.ArtifactStore
		ns     string
		digest any
	}{
		"expression":   {as, "ns", "{{ x }}"},
		"not a string": {as, "ns", 42},
		"unknown":      {as, "ns", "sha256:" + strings.Repeat("a", 64)},
		"other ns":     {as, "other", ref.Digest},
		"script":       {as, "ns", script.Digest},
		"no arch":      {as, "ns", legacy.Digest},
		"no store":     {nil, "ns", ref.Digest},
	} {
		if _, err := Features(ctx, c.as, c.ns, nativeNode(c.digest)); !errors.Is(err, ErrUnroutable) {
			t.Errorf("%s: err = %v, want ErrUnroutable", name, err)
		}
	}
}

// The literals here must equal what ext/native declares and what a runner
// advertises (sdk/xflow/runner_native.go), or routing silently never matches.
func TestConstantsMatchExtNative(t *testing.T) {
	if NodeType != native.NodeType || FeatureSandbox != native.CapabilitySandbox || ArchFeaturePrefix != "arch." {
		t.Fatalf("nativeroute constants drifted from ext/native: %q %q %q", NodeType, FeatureSandbox, ArchFeaturePrefix)
	}
}
