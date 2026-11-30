package native

import (
	"testing"

	"github.com/xbcio/xflow/node/registry"
	"github.com/xbcio/xflow/types"
)

func TestRegisterInto(t *testing.T) {
	var got []types.ActionHandler
	RegisterInto(func(h types.ActionHandler) { got = append(got, h) }, Options{CacheDir: "x"})
	if len(got) != 1 || got[0].Descriptor().Type != NodeType {
		t.Fatalf("registered %v", got)
	}
	if got[0].(*NativeNode).opts.CacheDir != "x" {
		t.Fatal("options not carried")
	}
	RegisterInto(nil, Options{}) // no-op
}

func TestRegisterGlobal(t *testing.T) {
	Register(Options{})
	h, ok := registry.Lookup(NodeType)
	if !ok || h.Descriptor().Type != NodeType {
		t.Fatalf("lookup = %v %v", h, ok)
	}
}

func TestDescriptor(t *testing.T) {
	ds := Descriptors()
	if len(ds) != 1 {
		t.Fatalf("len = %d", len(ds))
	}
	d := ds[0]
	if d.Type != "xflow.native" || d.Kind != types.NodeKindAction {
		t.Fatalf("descriptor %+v", d)
	}
	if len(d.Capabilities) != 1 || d.Capabilities[0] != "native.sandbox.v1" {
		t.Fatalf("capabilities %v", d.Capabilities)
	}
	if len(d.Outputs) != 2 || d.Outputs[0].Name != "main" || d.Outputs[1].Name != "error" {
		t.Fatalf("outputs %v", d.Outputs)
	}
	names := map[string]types.ParamSpec{}
	for _, p := range d.Params {
		names[p.Name] = p
	}
	for _, n := range []string{"artifact_digest", "mode", "args", "env", "credentials", "roots", "resources", "timeout", "max_output_bytes"} {
		if _, ok := names[n]; !ok {
			t.Errorf("missing param %s", n)
		}
	}
	if !names["artifact_digest"].Required || !names["mode"].Required {
		t.Error("artifact_digest and mode must be required")
	}
	// Fresh values: mutating one result must not leak into the next.
	d.Params[0].Name = "mutated"
	if Descriptors()[0].Params[0].Name == "mutated" {
		t.Fatal("Descriptors shares state")
	}
}

func TestBuilderRawParams(t *testing.T) {
	n := Native("sha256:x", "command").SetArgs("-v").SetCredentials("c").SetTimeout("5s")
	p := n.RawParams().(map[string]any)
	if p["artifact_digest"] != "sha256:x" || p["mode"] != "command" || p["timeout"] != "5s" || n.NodeType() != NodeType {
		t.Fatalf("params %v", p)
	}
}
