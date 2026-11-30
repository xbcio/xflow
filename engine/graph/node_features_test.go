package graph

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/xbcio/xflow/types"
)

func featuresDef() *types.WorkflowDef {
	return &types.WorkflowDef{
		Name: "features",
		Nodes: []types.NodeDef{
			{Name: "start", Type: "xflow.start"},
			{Name: "run", Type: "custom.thing"},
		},
		Connections: types.Connections{
			"start": {"main": types.PortConnections{Targets: []types.Connection{{Node: "run", Input: "main"}}}},
		},
	}
}

func nodeByName(t *testing.T, g *Graph, name string) NodeMeta {
	t.Helper()
	i, ok := g.index[name]
	if !ok {
		t.Fatalf("no node %q", name)
	}
	return g.NodeAt(i)
}

func TestNodeFeaturesRecordedSortedAndSurviveSnapshot(t *testing.T) {
	g, err := CompileWithOptions(featuresDef(), CompileOptions{
		NodeFeatures: func(nd types.NodeDef) ([]string, error) {
			if nd.Name != "run" {
				return nil, nil
			}
			return []string{"arch.arm64", "a.first", "arch.arm64", ""}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"a.first", "arch.arm64"}
	if got := nodeByName(t, g, "run").Features; !reflect.DeepEqual(got, want) {
		t.Fatalf("features = %v, want %v", got, want)
	}
	if got := nodeByName(t, g, "start").Features; got != nil {
		t.Fatalf("start features = %v, want none", got)
	}

	raw, err := json.Marshal(g)
	if err != nil {
		t.Fatal(err)
	}
	var back Graph
	if err := json.Unmarshal(raw, &back); err != nil {
		t.Fatal(err)
	}
	if got := nodeByName(t, &back, "run").Features; !reflect.DeepEqual(got, want) {
		t.Fatalf("features after snapshot round trip = %v, want %v", got, want)
	}
}

// A graph compiled without features hashes exactly as before this field
// existed: Features is omitempty in the hashed NodeMeta.
func TestNodeFeaturesAbsentLeavesGraphHashUnchanged(t *testing.T) {
	plain, err := CompileWithOptions(featuresDef(), CompileOptions{})
	if err != nil {
		t.Fatal(err)
	}
	empty, err := CompileWithOptions(featuresDef(), CompileOptions{
		NodeFeatures: func(types.NodeDef) ([]string, error) { return nil, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	if plain.Hash() != empty.Hash() {
		t.Fatal("a hook that reports no features changed the graph hash")
	}
	withFeature, err := CompileWithOptions(featuresDef(), CompileOptions{
		NodeFeatures: func(nd types.NodeDef) ([]string, error) {
			if nd.Name == "run" {
				return []string{"arch.amd64"}, nil
			}
			return nil, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if withFeature.Hash() == plain.Hash() {
		t.Fatal("a feature requirement must change the graph hash")
	}
}

func TestNodeFeaturesErrorFailsCompile(t *testing.T) {
	boom := errors.New("artifact is not native")
	_, err := CompileWithOptions(featuresDef(), CompileOptions{
		NodeFeatures: func(nd types.NodeDef) ([]string, error) {
			if nd.Name == "run" {
				return nil, boom
			}
			return nil, nil
		},
	})
	if !errors.Is(err, boom) || !strings.Contains(err.Error(), `node "run"`) {
		t.Fatalf("err = %v, want the hook error naming the node", err)
	}
}
