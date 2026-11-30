package graph

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/xbcio/xflow/types"
)

// nativeBodyHook reports sandbox+arch features for an xflow.native node, the
// arch taken from its artifact_digest parameter ("amd64" / "arm64"), and fails
// for the digest "bad".
func nativeBodyHook(nd types.NodeDef) ([]string, error) {
	if nd.Type != "xflow.native" {
		return nil, nil
	}
	arch, _ := nd.Parameters["artifact_digest"].(string)
	if arch == "bad" {
		return nil, errors.New("artifact bad is not uploaded")
	}
	return []string{"native.sandbox.v1", "arch." + arch}, nil
}

func nativeMember(name, arch string) map[string]any {
	return map[string]any{"name": name, "type": "xflow.native", "parameters": map[string]any{"artifact_digest": arch}}
}

func mapBodyDef(t *testing.T, members []any, groups []types.GroupDef) *types.WorkflowDef {
	m := mapNodeWithBody(t, members, nil)
	nodes := []types.NodeDef{{Name: "start", Type: "xflow.start"}, m}
	conns := types.Connections{
		"start": {"main": types.PortConnections{Targets: []types.Connection{{Node: "m", Input: "main"}}}},
	}
	return &types.WorkflowDef{Name: "wf", Nodes: nodes, Connections: conns, Groups: groups}
}

func featureReqs(reqs []Requirement) []Requirement {
	var out []Requirement
	for _, r := range reqs {
		if r.Feature != "" {
			out = append(out, r)
		}
	}
	return out
}

func TestBodyMemberFeaturesBecomePackageRequirements(t *testing.T) {
	def := mapBodyDef(t, []any{nativeMember("a", "amd64"), nativeMember("b", "arm64"), map[string]any{"name": "c", "type": "xflow.noop"}}, nil)
	// a, b, c are three roots: invalid body (needs a unique entry). Chain them.
	def.Nodes[1].Parameters["body"].(map[string]any)["parameters"].(map[string]any)["connections"] = map[string]any{
		"a": map[string]any{"main": map[string]any{"targets": []any{map[string]any{"node": "b", "input": "main"}}}},
		"b": map[string]any{"main": map[string]any{"targets": []any{map[string]any{"node": "c", "input": "main"}}}},
	}
	g, err := CompileWithOptions(def, CompileOptions{NodeFeatures: nativeBodyHook})
	if err != nil {
		t.Fatal(err)
	}
	body := nodeByName(t, g, "m").Body
	want := []Requirement{
		{NodeType: "xflow.native", Feature: "arch.amd64"},
		{NodeType: "xflow.native", Feature: "arch.arm64"},
		{NodeType: "xflow.native", Feature: "native.sandbox.v1"},
	}
	if got := featureReqs(body.Package.Requirements); !reflect.DeepEqual(got, want) {
		t.Fatalf("body feature requirements = %+v, want %+v", got, want)
	}
	if got := BodyFeatureRequirements(body); !reflect.DeepEqual(got, want) {
		t.Fatalf("BodyFeatureRequirements = %+v, want %+v", got, want)
	}

	// The requirements ride the snapshot.
	raw, err := json.Marshal(g)
	if err != nil {
		t.Fatal(err)
	}
	var back Graph
	if err := json.Unmarshal(raw, &back); err != nil {
		t.Fatal(err)
	}
	if got := featureReqs(nodeByName(t, &back, "m").Body.Package.Requirements); !reflect.DeepEqual(got, want) {
		t.Fatalf("after snapshot round trip = %+v, want %+v", got, want)
	}
	if nodeByName(t, &back, "m").Body.Hash != body.Hash {
		t.Fatal("body hash moved across the snapshot round trip")
	}
}

func TestBodyMemberFeatureErrorRejectsCompile(t *testing.T) {
	def := mapBodyDef(t, []any{nativeMember("a", "bad")}, nil)
	_, err := CompileWithOptions(def, CompileOptions{NodeFeatures: nativeBodyHook})
	if err == nil || !strings.Contains(err.Error(), `body member "a"`) || !strings.Contains(err.Error(), "not uploaded") {
		t.Fatalf("err = %v, want the hook error naming the body member", err)
	}
}

// A map body with no native node compiles to the same graph hash, body hash
// and snapshot bytes whether or not a NodeFeatures hook is installed, and its
// package carries no feature requirement.
func TestBodyWithoutFeaturesIsByteIdentical(t *testing.T) {
	mk := func() *types.WorkflowDef {
		return mapBodyDef(t, []any{map[string]any{"name": "step", "type": "test.echo"}}, nil)
	}
	plain, err := CompileWithOptions(mk(), CompileOptions{})
	if err != nil {
		t.Fatal(err)
	}
	hooked, err := CompileWithOptions(mk(), CompileOptions{NodeFeatures: nativeBodyHook})
	if err != nil {
		t.Fatal(err)
	}
	if plain.Hash() != hooked.Hash() {
		t.Fatal("a hook that reports nothing moved the graph hash of a map body")
	}
	if a, b := nodeByName(t, plain, "m").Body.Hash, nodeByName(t, hooked, "m").Body.Hash; a != b {
		t.Fatalf("body hash %s != %s", a, b)
	}
	rawPlain, err := json.Marshal(plain)
	if err != nil {
		t.Fatal(err)
	}
	rawHooked, err := json.Marshal(hooked)
	if err != nil {
		t.Fatal(err)
	}
	if string(rawPlain) != string(rawHooked) {
		t.Fatal("snapshot bytes differ when the hook reports nothing")
	}
	if strings.Contains(string(rawPlain), `"feature"`) || strings.Contains(string(rawPlain), `"Features"`) {
		t.Fatal("a body with no features serialized a feature field")
	}
	if BodyFeatureRequirements(nodeByName(t, hooked, "m").Body) != nil {
		t.Fatal("unexpected body feature requirements")
	}
}

// A map with a native body inside a co-location group: the group package (the
// unit that decides placement) must carry the body's features.
func TestGroupWithNativeMapBodyCarriesBodyFeatures(t *testing.T) {
	def := mapBodyDef(t, []any{nativeMember("a", "amd64")}, []types.GroupDef{{Name: "g", Members: []string{"m"}}})
	g, err := CompileWithOptions(def, CompileOptions{NodeFeatures: nativeBodyHook})
	if err != nil {
		t.Fatal(err)
	}
	pkg, _, err := ProjectGroupPackage(g, groupUnitOf(t, g))
	if err != nil {
		t.Fatal(err)
	}
	want := []Requirement{
		{NodeType: "xflow.native", Feature: "arch.amd64"},
		{NodeType: "xflow.native", Feature: "native.sandbox.v1"},
	}
	if got := featureReqs(pkg.Requirements); !reflect.DeepEqual(got, want) {
		t.Fatalf("group feature requirements = %+v, want %+v", got, want)
	}

	// No features: the group package is the one it always was.
	plain, err := CompileWithOptions(mapBodyDef(t, []any{map[string]any{"name": "a", "type": "xflow.noop"}}, []types.GroupDef{{Name: "g", Members: []string{"m"}}}), CompileOptions{})
	if err != nil {
		t.Fatal(err)
	}
	hooked, err := CompileWithOptions(mapBodyDef(t, []any{map[string]any{"name": "a", "type": "xflow.noop"}}, []types.GroupDef{{Name: "g", Members: []string{"m"}}}), CompileOptions{NodeFeatures: nativeBodyHook})
	if err != nil {
		t.Fatal(err)
	}
	_, h1, err := ProjectGroupPackage(plain, groupUnitOf(t, plain))
	if err != nil {
		t.Fatal(err)
	}
	_, h2, err := ProjectGroupPackage(hooked, groupUnitOf(t, hooked))
	if err != nil {
		t.Fatal(err)
	}
	if h1 != h2 || plain.Hash() != hooked.Hash() {
		t.Fatal("group package or graph hash moved with no features")
	}
}
