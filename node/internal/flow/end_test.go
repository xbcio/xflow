package flow

import (
	"context"
	"testing"

	"github.com/xbcio/xflow/types"
)

func TestEndNodeDescriptor(t *testing.T) {
	n := End()

	if n.NodeType() != "xflow.end" {
		t.Fatalf("NodeType() = %q, want xflow.end", n.NodeType())
	}
	desc := n.Descriptor()
	if desc.Type != "xflow.end" {
		t.Fatalf("Descriptor().Type = %q, want xflow.end", desc.Type)
	}
	if len(desc.Inputs) != 1 || desc.Inputs[0].Name != "main" {
		t.Fatalf("inputs = %+v, want [main]", desc.Inputs)
	}
	if len(desc.Outputs) != 0 {
		t.Fatalf("outputs = %+v, want none", desc.Outputs)
	}
}

func TestEndNodeReturnsInputData(t *testing.T) {
	n := End()
	input := &types.Input{Data: map[string]any{"ticket_id": "vuln-1"}}

	out, err := n.Execute(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if out == nil || out.Data["ticket_id"] != "vuln-1" {
		t.Fatalf("output = %+v, want input data", out)
	}
	if out.Port != "" {
		t.Fatalf("Port = %q, want empty", out.Port)
	}
}

func TestEndNodeReturnsEmptyDataForNilInput(t *testing.T) {
	n := End()

	out, err := n.Execute(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if out == nil || len(out.Data) != 0 {
		t.Fatalf("output = %+v, want empty data", out)
	}
}

func TestEndNodeOutputParameterProjectsFinalValue(t *testing.T) {
	n := End()
	input := &types.Input{
		Data:   map[string]any{"ticket_id": "vuln-1", "internal": "drop-me"},
		Params: map[string]any{"output": map[string]any{"id": "vuln-1"}},
	}

	out, err := n.Execute(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if out == nil || len(out.Data) != 1 || out.Data["id"] != "vuln-1" {
		t.Fatalf("output = %+v, want only the projected object", out)
	}
	if _, ok := out.Data["ticket_id"]; ok {
		t.Fatalf("output = %+v, want no pass-through fields when output is set", out)
	}
}

func TestEndNodeNilOutputParameterFallsBackToPassThrough(t *testing.T) {
	n := End()
	input := &types.Input{
		Data:   map[string]any{"ticket_id": "vuln-1"},
		Params: map[string]any{"output": nil},
	}

	out, err := n.Execute(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if out == nil || out.Data["ticket_id"] != "vuln-1" {
		t.Fatalf("output = %+v, want the upstream data", out)
	}
}

func TestEndNodeRejectsNonObjectOutput(t *testing.T) {
	n := End()
	input := &types.Input{
		Data:   map[string]any{"ticket_id": "vuln-1"},
		Params: map[string]any{"output": "not-an-object"},
	}

	if _, err := n.Execute(context.Background(), input); err == nil {
		t.Fatal("Execute() error = nil, want a non-object output rejection")
	}
}

func TestEndNodeDescriptorDeclaresOutputCardSummary(t *testing.T) {
	desc := End().Descriptor()
	if len(desc.Params) != 1 || desc.Params[0].Name != "output" {
		t.Fatalf("params = %+v, want the optional output param", desc.Params)
	}
	if len(desc.CardSummary) == 0 {
		t.Fatal("card_summary is empty, want the output row")
	}
	if desc.CardSummary[0] != "output" {
		t.Fatalf("card_summary = %v, want output", desc.CardSummary)
	}
}
