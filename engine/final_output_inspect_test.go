package engine

import (
	"context"
	"reflect"
	"testing"

	"github.com/xbcio/xflow/engine/graph"
	"github.com/xbcio/xflow/types"
)

func seedInspectExecutionStatus(
	t *testing.T,
	state *inspectTrackingState,
	id types.ExecutionID,
	g *graph.Graph,
	status types.ExecutionStatus,
) {
	t.Helper()
	if err := state.CreateExecution(context.Background(), &ExecutionSnapshot{
		ID:     id,
		Graph:  g,
		Status: status,
	}); err != nil {
		t.Fatalf("CreateExecution() error = %v", err)
	}
}

func compileInspectGraphWithEdges(
	t *testing.T,
	nodes []types.NodeDef,
	connections types.Connections,
) *graph.Graph {
	t.Helper()
	g, err := graph.Compile(&types.WorkflowDef{
		Name:        "inspect-final-output",
		Nodes:       nodes,
		Connections: connections,
	})
	if err != nil {
		t.Fatalf("Compile() error = %v", err)
	}
	return g
}

func linearInspectGraph(t *testing.T) *graph.Graph {
	t.Helper()
	return compileInspectGraphWithEdges(t,
		[]types.NodeDef{
			{Name: "start", Type: "xflow.start", Kind: types.NodeKindAction},
			{Name: "finish", Type: "xflow.end", Kind: types.NodeKindAction},
		},
		types.Connections{
			"start": {"main": types.PortConnections{Targets: []types.Connection{{Node: "finish"}}}},
		},
	)
}

func TestInspectFinalOutputSingleEnd(t *testing.T) {
	ctx := context.Background()
	state := newInspectTrackingState()
	eng := New(state, &fakeQueue{})
	id := types.ExecutionID("final-output-single-end")
	g := linearInspectGraph(t)
	seedInspectExecutionStatus(t, state, id, g, types.ExecutionStatusSuccess)
	seedInspectNode(t, state, id, "start", false, map[string]any{"order_id": "o-1"})
	seedInspectNode(t, state, id, "finish", false, map[string]any{"order_id": "o-1", "status": "paid"})

	detail, err := eng.Inspect(ctx, id)
	if err != nil {
		t.Fatalf("Inspect() error = %v", err)
	}
	want := map[string]any{"order_id": "o-1", "status": "paid"}
	if !reflect.DeepEqual(detail.Output, want) {
		t.Fatalf("Output = %#v, want %#v", detail.Output, want)
	}
	if detail.TerminalNode != "finish" {
		t.Fatalf("TerminalNode = %q, want finish", detail.TerminalNode)
	}
}

func TestInspectFinalOutputSinglePrivateEndFailsClosed(t *testing.T) {
	ctx := context.Background()
	state := newInspectTrackingState()
	eng := New(state, &fakeQueue{})
	id := types.ExecutionID("final-output-private-end")
	g := compileInspectGraph(t,
		types.NodeDef{
			Name:   "finish",
			Type:   "xflow.end",
			Kind:   types.NodeKindAction,
			Output: &types.NodeOutputPolicy{Private: true},
		},
		types.NodeDef{Name: "leaf", Type: "test.leaf", Kind: types.NodeKindAction},
	)
	seedInspectExecutionStatus(t, state, id, g, types.ExecutionStatusSuccess)
	seedInspectNode(t, state, id, "finish", false, map[string]any{"secret": "top-secret"})
	seedInspectNode(t, state, id, "leaf", false, map[string]any{"public": true})

	detail, err := eng.Inspect(ctx, id)
	if err != nil {
		t.Fatalf("Inspect() error = %v", err)
	}
	if detail.Output != nil || detail.TerminalNode != "" {
		t.Fatalf("Output/TerminalNode = %#v/%q, want nil/empty (private end never falls back to leaf)", detail.Output, detail.TerminalNode)
	}
}

func TestInspectFinalOutputAggregatesMultipleEnds(t *testing.T) {
	ctx := context.Background()
	state := newInspectTrackingState()
	eng := New(state, &fakeQueue{})
	id := types.ExecutionID("final-output-multi-end")
	g := compileInspectGraph(t,
		types.NodeDef{Name: "left", Type: "xflow.end", Kind: types.NodeKindAction},
		types.NodeDef{Name: "right", Type: "xflow.end", Kind: types.NodeKindAction},
	)
	seedInspectExecutionStatus(t, state, id, g, types.ExecutionStatusSuccess)
	seedInspectNode(t, state, id, "left", false, map[string]any{"branch": "left"})
	seedInspectNode(t, state, id, "right", false, map[string]any{"branch": "right"})

	detail, err := eng.Inspect(ctx, id)
	if err != nil {
		t.Fatalf("Inspect() error = %v", err)
	}
	want := map[string]any{
		"left":  map[string]any{"branch": "left"},
		"right": map[string]any{"branch": "right"},
	}
	if !reflect.DeepEqual(detail.Output, want) {
		t.Fatalf("Output = %#v, want %#v", detail.Output, want)
	}
	if detail.TerminalNode != "" {
		t.Fatalf("TerminalNode = %q, want empty for an aggregate", detail.TerminalNode)
	}
}

func TestInspectFinalOutputAggregateOmitsPrivateEnd(t *testing.T) {
	ctx := context.Background()
	state := newInspectTrackingState()
	eng := New(state, &fakeQueue{})
	id := types.ExecutionID("final-output-multi-private")
	g := compileInspectGraph(t,
		types.NodeDef{Name: "public", Type: "xflow.end", Kind: types.NodeKindAction},
		types.NodeDef{
			Name:   "private",
			Type:   "xflow.end",
			Kind:   types.NodeKindAction,
			Output: &types.NodeOutputPolicy{Private: true},
		},
	)
	seedInspectExecutionStatus(t, state, id, g, types.ExecutionStatusSuccess)
	seedInspectNode(t, state, id, "public", false, map[string]any{"branch": "public"})
	seedInspectNode(t, state, id, "private", false, map[string]any{"branch": "private"})

	detail, err := eng.Inspect(ctx, id)
	if err != nil {
		t.Fatalf("Inspect() error = %v", err)
	}
	want := map[string]any{"public": map[string]any{"branch": "public"}}
	if !reflect.DeepEqual(detail.Output, want) {
		t.Fatalf("Output = %#v, want %#v", detail.Output, want)
	}
}

func TestInspectFinalOutputOmittedForNonSuccessStatuses(t *testing.T) {
	for _, status := range []types.ExecutionStatus{
		types.ExecutionStatusFailed,
		types.ExecutionStatusCanceled,
		types.ExecutionStatusTimeout,
		types.ExecutionStatusRunning,
	} {
		t.Run(string(status), func(t *testing.T) {
			ctx := context.Background()
			state := newInspectTrackingState()
			eng := New(state, &fakeQueue{})
			id := types.ExecutionID("final-output-status-" + string(status))
			seedInspectExecutionStatus(t, state, id, linearInspectGraph(t), status)
			seedInspectNode(t, state, id, "start", false, map[string]any{"order_id": "o-1"})
			seedInspectNode(t, state, id, "finish", false, map[string]any{"status": "paid"})

			detail, err := eng.Inspect(ctx, id)
			if err != nil {
				t.Fatalf("Inspect() error = %v", err)
			}
			if detail.Output != nil || detail.TerminalNode != "" {
				t.Fatalf("Output/TerminalNode = %#v/%q, want nil/empty for %s", detail.Output, detail.TerminalNode, status)
			}
		})
	}
}

func TestInspectFinalOutputFallsBackToSingleLeaf(t *testing.T) {
	ctx := context.Background()
	state := newInspectTrackingState()
	eng := New(state, &fakeQueue{})
	id := types.ExecutionID("final-output-leaf")
	g := compileInspectGraph(t,
		types.NodeDef{Name: "first", Type: "test.first", Kind: types.NodeKindAction},
		types.NodeDef{Name: "leaf", Type: "test.leaf", Kind: types.NodeKindAction},
	)
	seedInspectExecutionStatus(t, state, id, g, types.ExecutionStatusSuccess)
	seedInspectNode(t, state, id, "first", false, map[string]any{"step": 1})
	seedInspectNode(t, state, id, "leaf", false, map[string]any{"result": "done"})

	detail, err := eng.Inspect(ctx, id)
	if err != nil {
		t.Fatalf("Inspect() error = %v", err)
	}
	// Both nodes are statically leaves without connections, so the fallback is
	// ambiguous and must be omitted.
	if detail.Output != nil || detail.TerminalNode != "" {
		t.Fatalf("Output/TerminalNode = %#v/%q, want nil/empty for two leaves", detail.Output, detail.TerminalNode)
	}

	// A graph with exactly one leaf projects it.
	id2 := types.ExecutionID("final-output-single-leaf")
	g2 := compileInspectGraphWithEdges(t,
		[]types.NodeDef{
			{Name: "first", Type: "test.first", Kind: types.NodeKindAction},
			{Name: "leaf", Type: "test.leaf", Kind: types.NodeKindAction},
		},
		types.Connections{
			"first": {"main": types.PortConnections{Targets: []types.Connection{{Node: "leaf"}}}},
		},
	)
	seedInspectExecutionStatus(t, state, id2, g2, types.ExecutionStatusSuccess)
	seedInspectNode(t, state, id2, "first", false, map[string]any{"step": 1})
	seedInspectNode(t, state, id2, "leaf", false, map[string]any{"result": "done"})

	detail, err = eng.Inspect(ctx, id2)
	if err != nil {
		t.Fatalf("Inspect() error = %v", err)
	}
	want := map[string]any{"result": "done"}
	if !reflect.DeepEqual(detail.Output, want) || detail.TerminalNode != "leaf" {
		t.Fatalf("Output/TerminalNode = %#v/%q, want %#v/leaf", detail.Output, detail.TerminalNode, want)
	}
}

func TestInspectFinalOutputSingleLeafPrivateFailsClosed(t *testing.T) {
	ctx := context.Background()
	state := newInspectTrackingState()
	eng := New(state, &fakeQueue{})
	id := types.ExecutionID("final-output-private-leaf")
	g := compileInspectGraph(t, types.NodeDef{
		Name:   "leaf",
		Type:   "test.leaf",
		Kind:   types.NodeKindAction,
		Output: &types.NodeOutputPolicy{Private: true},
	})
	seedInspectExecutionStatus(t, state, id, g, types.ExecutionStatusSuccess)
	seedInspectNode(t, state, id, "leaf", false, map[string]any{"secret": "top-secret"})

	detail, err := eng.Inspect(ctx, id)
	if err != nil {
		t.Fatalf("Inspect() error = %v", err)
	}
	if detail.Output != nil || detail.TerminalNode != "" {
		t.Fatalf("Output/TerminalNode = %#v/%q, want nil/empty", detail.Output, detail.TerminalNode)
	}
}

func TestInspectFinalOutputMissingOutputFailsClosed(t *testing.T) {
	ctx := context.Background()
	state := newInspectTrackingState()
	eng := New(state, &fakeQueue{})
	id := types.ExecutionID("final-output-missing")
	g := compileInspectGraph(t, types.NodeDef{Name: "finish", Type: "xflow.end", Kind: types.NodeKindAction})
	seedInspectExecutionStatus(t, state, id, g, types.ExecutionStatusSuccess)
	seedInspectNode(t, state, id, "finish", false, nil)

	detail, err := eng.Inspect(ctx, id)
	if err != nil {
		t.Fatalf("Inspect() error = %v", err)
	}
	if detail.Output != nil || detail.TerminalNode != "" {
		t.Fatalf("Output/TerminalNode = %#v/%q, want nil/empty for a missing output", detail.Output, detail.TerminalNode)
	}
}

// TestInspectFinalOutputIgnoresNodeSelection proves the projection is part of
// the execution contract, not an artifact of which node rows were requested.
func TestInspectFinalOutputIgnoresNodeSelection(t *testing.T) {
	ctx := context.Background()
	state := newInspectTrackingState()
	eng := New(state, &fakeQueue{})
	id := types.ExecutionID("final-output-filtered")
	g := linearInspectGraph(t)
	seedInspectExecutionStatus(t, state, id, g, types.ExecutionStatusSuccess)
	seedInspectNode(t, state, id, "start", false, map[string]any{"order_id": "o-1"})
	seedInspectNode(t, state, id, "finish", false, map[string]any{"status": "paid"})

	detail, err := eng.Inspect(ctx, id, "start")
	if err != nil {
		t.Fatalf("Inspect() error = %v", err)
	}
	if len(detail.Nodes) != 1 || detail.Nodes[0].Name != "start" {
		t.Fatalf("Nodes = %#v, want only start", detail.Nodes)
	}
	want := map[string]any{"status": "paid"}
	if !reflect.DeepEqual(detail.Output, want) || detail.TerminalNode != "finish" {
		t.Fatalf("Output/TerminalNode = %#v/%q, want %#v/finish", detail.Output, detail.TerminalNode, want)
	}
}

func TestInspectFinalOutputWithoutGraphIsEmpty(t *testing.T) {
	ctx := context.Background()
	state := newInspectTrackingState()
	eng := New(state, &fakeQueue{})
	id := types.ExecutionID("final-output-no-graph")
	seedInspectExecutionStatus(t, state, id, nil, types.ExecutionStatusSuccess)

	detail, err := eng.Inspect(ctx, id)
	if err != nil {
		t.Fatalf("Inspect() error = %v", err)
	}
	if detail.Output != nil || detail.TerminalNode != "" {
		t.Fatalf("Output/TerminalNode = %#v/%q, want nil/empty without a graph", detail.Output, detail.TerminalNode)
	}
}
