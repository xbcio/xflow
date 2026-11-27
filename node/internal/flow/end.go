package flow

import (
	"fmt"

	"github.com/xbcio/xflow/types"

	"context"

	nodeinternal "github.com/xbcio/xflow/node/internal"
	"github.com/xbcio/xflow/node/registry"
)

// EndNode implements xflow.end, an explicit workflow terminal node.
//
// The engine still treats any leaf node as a completion checkpoint; xflow.end
// exists to make workflow terminals explicit in DSLs and UI-authored graphs.
type EndNode struct {
	nodeinternal.BaseNode
}

// End returns the built-in xflow.end node builder.
func End() *EndNode {
	return &EndNode{}
}

func (n *EndNode) Descriptor() types.Descriptor {
	return types.Descriptor{
		Type:        "xflow.end",
		DisplayName: "End",
		Description: "工作流出口，结束当前执行并汇总最终输出。",
		Category:    "control",
		Examples: []types.DescriptorExample{
			{Name: "无参数", Params: map[string]any{}},
			{Name: "投影最终输出", Params: map[string]any{
				"output": map[string]any{
					"order_id": "{{ $input.order_id }}",
					"status":   "{{ $input.status }}",
				},
			}},
		},
		CardSummary: []string{"output"},
		Kind:        "action",
		Inputs:      []types.PortSpec{{Name: "main", DisplayName: "Main"}},
		Outputs:     []types.PortSpec{},
		Params: []types.ParamSpec{
			{Name: "output", DisplayName: "Output", Type: types.ParamObject, Required: false,
				Description: "Final output object. Template-evaluable; when omitted the upstream $input is passed through."},
		},
		Docs: "Marks the workflow's terminal and publishes its final output. With `output` " +
			"set, the evaluated object is the node output; without it, the upstream data " +
			"passes through unchanged. An execution's reported final output is taken from " +
			"its completed xflow.end node (or nodes).",
		OutputSchema: map[string]any{
			"type":                 "object",
			"additionalProperties": true,
			"description":          "The evaluated output object, or the upstream data when output is omitted.",
		},
	}
}

func (n *EndNode) NodeType() string { return "xflow.end" }
func (n *EndNode) OnError(s types.OnError) types.Builder {
	n.SetOnError(s)
	return n
}
func (n *EndNode) RawParams() any { return nil }

func (n *EndNode) Execute(_ context.Context, input *types.Input) (*types.Output, error) {
	if input == nil {
		return &types.Output{Data: map[string]any{}}, nil
	}
	// An explicit output parameter is the deterministic projection the caller
	// asked for; without one the node keeps its original pass-through shape.
	if raw, ok := input.Params["output"]; ok && raw != nil {
		output, ok := raw.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("xflow.end: output must be an object, got %T", raw)
		}
		return &types.Output{Data: output}, nil
	}
	return &types.Output{Data: input.Data}, nil
}

func init() { registry.Register(&EndNode{}) }
