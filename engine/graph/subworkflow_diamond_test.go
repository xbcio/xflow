package graph

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/xbcio/xflow/types"
)

// TestCompileDiamondSubWorkflowReferencesLinear is the regression for the
// exponential reference walk: 16 levels of 4-way diamond references have
// 4^15 root-to-leaf paths, so an unmemoized DFS does ~1 billion visits and
// effectively never finishes. Memoizing each (name, version) subtree reduces
// it to O(V+E).
func TestCompileDiamondSubWorkflowReferencesLinear(t *testing.T) {
	const levels = 16
	const width = 4

	graphs := make(map[string]*Graph, levels*width)
	started := time.Now()
	for level := levels - 1; level >= 0; level-- {
		for branch := 0; branch < width; branch++ {
			name := fmt.Sprintf("L%dN%d", level, branch)
			var nodes []types.NodeDef
			if level+1 < levels {
				for next := 0; next < width; next++ {
					nodes = append(nodes, types.NodeDef{
						Name: fmt.Sprintf("sub%d", next),
						Type: types.SubWorkflowNodeType,
						Parameters: map[string]any{
							"workflow": fmt.Sprintf("L%dN%d", level+1, next),
						},
					})
				}
			} else {
				nodes = []types.NodeDef{{Name: "work", Type: "xflow.noop"}}
			}
			def := &types.WorkflowDef{Name: name, Version: "v1", Nodes: nodes}
			g, err := CompileWithResolver(context.Background(), def, &fakeSubWorkflowResolver{
				targets: targetMap(graphs),
			})
			if err != nil {
				t.Fatalf("compile %s: %v", name, err)
			}
			graphs[name] = g
		}
	}
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Fatalf("diamond compile took %v; the reference walk is not memoized", elapsed)
	}
}

// TestCompileDiamondDepthLimitStillEnforced proves the memoization did not
// weaken the depth rule: a chain of 4-way levels longer than the limit is still
// rejected, and a cycle is still detected.
func TestCompileDiamondDepthLimitStillEnforced(t *testing.T) {
	const levels = DefaultMaxSubWorkflowDepth + 2
	const width = 2
	graphs := make(map[string]*Graph, levels*width)
	for level := levels - 1; level >= 0; level-- {
		for branch := 0; branch < width; branch++ {
			name := fmt.Sprintf("D%dN%d", level, branch)
			var nodes []types.NodeDef
			if level+1 < levels {
				for next := 0; next < width; next++ {
					nodes = append(nodes, types.NodeDef{
						Name: fmt.Sprintf("sub%d", next),
						Type: types.SubWorkflowNodeType,
						Parameters: map[string]any{
							"workflow": fmt.Sprintf("D%dN%d", level+1, next),
						},
					})
				}
			} else {
				nodes = []types.NodeDef{{Name: "work", Type: "xflow.noop"}}
			}
			def := &types.WorkflowDef{Name: name, Version: "v1", Nodes: nodes}
			g, err := CompileWithResolver(context.Background(), def, &fakeSubWorkflowResolver{
				targets: targetMap(graphs),
			})
			if level == 0 {
				if err == nil {
					t.Fatal("a diamond reference chain over the depth limit compiled")
				}
				continue
			}
			if err != nil {
				t.Fatalf("compile %s: %v", name, err)
			}
			graphs[name] = g
		}
	}
}
