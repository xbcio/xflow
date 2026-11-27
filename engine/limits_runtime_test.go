package engine

import (
	"context"
	"strconv"
	"testing"

	"github.com/xbcio/xflow/engine/graph"
	"github.com/xbcio/xflow/types"
)

func TestMapBodyConcurrencyIsClampedByCompileLimits(t *testing.T) {
	g, err := graph.CompileWithOptions(&types.WorkflowDef{
		Name:    "map-limits",
		Version: "v1",
		Nodes: []types.NodeDef{{
			Name: "map",
			Type: "xflow.map",
			Parameters: map[string]any{
				"expression":       "1",
				"body_concurrency": float64(graph.MaxMapBodyConcurrency),
			},
		}},
	}, graph.CompileOptions{Limits: &graph.CompileLimits{}})
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	meta := g.NodeAt(0)
	// Simulate a graph decoded from an older snapshot whose DSL value predates
	// the compile-time check: the runtime ceiling must still clamp it.
	meta.Parameters["body_concurrency"] = float64(graph.MaxMapBodyConcurrency * 8)
	got := mapBodyConcurrency(meta, g)
	if got != graph.MaxMapBodyConcurrency {
		t.Fatalf("body_concurrency = %d, want the ceiling %d", got, graph.MaxMapBodyConcurrency)
	}
}

func TestMapItemCeilingIsEnforcedAtRuntime(t *testing.T) {
	limits := graph.CompileLimits{MaxMapItems: graph.MaxMapItemsLimit}
	if err := enforceMapItemCeiling(&limits, graph.MaxMapItemsLimit); err != nil {
		t.Fatalf("an expansion at the ceiling was rejected: %v", err)
	}
	if err := enforceMapItemCeiling(&limits, graph.MaxMapItemsLimit+1); err == nil {
		t.Fatal("an expansion over the item ceiling was accepted")
	}
	if err := enforceMapItemCeiling(&graph.CompileLimits{}, graph.MaxMapItemsLimit+1); err != nil {
		t.Fatalf("a zero MaxMapItems must not cap: %v", err)
	}
}

func TestDescendantBudgetCapsOneRootTree(t *testing.T) {
	state := newFakeState()
	state.executions["root"] = &ExecutionSnapshot{ID: "root"}
	state.executions["child"] = &ExecutionSnapshot{ID: "child", ParentID: "root", ParentNode: "sub"}
	e := New(state, nil)

	ctx := context.Background()
	if err := e.reserveDescendants(ctx, "root", 4000, 5000); err != nil {
		t.Fatalf("first reservation: %v", err)
	}
	if err := e.reserveDescendants(ctx, "child", 999, 5000); err != nil {
		t.Fatalf("child reservation within budget: %v", err)
	}
	if err := e.reserveDescendants(ctx, "child", 2, 5000); err == nil {
		t.Fatal("a reservation past the root budget succeeded")
	}
}

func TestDescendantTrackerDoesNotLeakRootOnChildEviction(t *testing.T) {
	state := newFakeState()
	state.executions["root"] = &ExecutionSnapshot{ID: "root"}
	state.executions["child"] = &ExecutionSnapshot{ID: "child", ParentID: "root", ParentNode: "sub"}
	e := New(state, nil)
	ctx := context.Background()
	if err := e.reserveDescendants(ctx, "root", 10, 100); err != nil {
		t.Fatalf("reserve: %v", err)
	}
	e.EvictExecution("child")
	// The root still has 10 spent; a fresh reservation must see that.
	if err := e.reserveDescendants(ctx, "root", 91, 100); err == nil {
		t.Fatal("evicting a child reset the root's spent budget")
	}
}

func TestNamespaceExecutionCeilingIsEnforcedAndReleased(t *testing.T) {
	state := newFakeState()
	e := New(state, nil, WithMaxActiveExecutionsPerNamespace(1))
	ctx := context.Background()

	first := &ExecutionSnapshot{ID: "e1", Namespace: "tenant-a"}
	if err := e.withExecutionLimits(ctx, first); err != nil {
		t.Fatalf("first admission: %v", err)
	}
	second := &ExecutionSnapshot{ID: "e2", Namespace: "tenant-a"}
	if err := e.withExecutionLimits(ctx, second); err == nil {
		t.Fatal("a second execution exceeded the namespace ceiling")
	}
	other := &ExecutionSnapshot{ID: "e3", Namespace: "tenant-b"}
	if err := e.withExecutionLimits(ctx, other); err != nil {
		t.Fatalf("another namespace was charged: %v", err)
	}

	e.EvictExecution("e1")
	if err := e.withExecutionLimits(ctx, second); err != nil {
		t.Fatalf("admission after release: %v", err)
	}
}

func TestZeroNamespaceCeilingIsDisabled(t *testing.T) {
	state := newFakeState()
	e := New(state, nil)
	ctx := context.Background()
	for i := 0; i < 100; i++ {
		if err := e.withExecutionLimits(ctx, &ExecutionSnapshot{ID: types.ExecutionID("e" + strconv.Itoa(i)), Namespace: "t"}); err != nil {
			t.Fatalf("disabled ceiling refused: %v", err)
		}
	}
}
