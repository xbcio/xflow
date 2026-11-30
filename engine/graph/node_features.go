package graph

import (
	"fmt"
	"sort"

	"github.com/xbcio/xflow/types"
)

// NodeFeaturesFunc is the CompileOptions.NodeFeatures hook: the extra runner
// features one node needs beyond its type.
type NodeFeaturesFunc func(nd types.NodeDef) ([]string, error)

// bodyMemberFeatures asks hook for each member of a node body, the same
// question assignNodeFeatures asks of top-level nodes. It returns member name
// to normalized features, omitting members with none; nil when no member has
// any (so callers see no difference from having no hook). A hook error is
// returned naming the map node and the member.
func bodyMemberFeatures(mapNodeName string, members []types.NodeDef, hook NodeFeaturesFunc) (map[string][]string, error) {
	if hook == nil {
		return nil, nil
	}
	var out map[string][]string
	for _, nd := range members {
		features, err := hook(nd)
		if err != nil {
			return nil, fmt.Errorf("node %q: body member %q: %w", mapNodeName, nd.Name, err)
		}
		if f := normalizeFeatures(features); f != nil {
			if out == nil {
				out = make(map[string][]string)
			}
			out[nd.Name] = f
		}
	}
	return out, nil
}

// assignNodeFeatures asks hook for each top-level node's extra runner features
// and records them on the compiled node. registerNodes appends g.nodes in
// def.Nodes order, so the two slices are index-aligned. The result is sorted
// and deduplicated so the graph hash does not depend on hook order.
func assignNodeFeatures(def *types.WorkflowDef, g *Graph, hook NodeFeaturesFunc) error {
	if hook == nil {
		return nil
	}
	for i, nd := range def.Nodes {
		features, err := hook(nd)
		if err != nil {
			return fmt.Errorf("node %q: %w", nd.Name, err)
		}
		g.nodes[i].Features = normalizeFeatures(features)
	}
	return nil
}

func normalizeFeatures(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(in))
	out := make([]string, 0, len(in))
	for _, f := range in {
		if f == "" || seen[f] {
			continue
		}
		seen[f] = true
		out = append(out, f)
	}
	sort.Strings(out)
	if len(out) == 0 {
		return nil
	}
	return out
}
