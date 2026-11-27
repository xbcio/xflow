package flow

import (
	"context"
	"fmt"

	"github.com/spf13/cast"

	"github.com/xbcio/xflow/types"

	"github.com/xbcio/xflow/exprx"
	nodeinternal "github.com/xbcio/xflow/node/internal"
	"github.com/xbcio/xflow/node/registry"
)

// IfNode implements xflow.if — conditional branch node.
type IfNode struct {
	nodeinternal.BaseNode
	Condition string
}

// IF creates a conditional branch node.
//
//	node.IF("age > 18")
func IF(condition string) *IfNode {
	return &IfNode{Condition: condition}
}

func (n *IfNode) Descriptor() types.Descriptor {
	return types.Descriptor{
		Type:        "xflow.if",
		DisplayName: "IF Condition",
		Description: "按布尔表达式分流，条件成立走 true 端口，否则走 false 端口。",
		Category:    "control",
		Examples: []types.DescriptorExample{{
			Name:   "金额判断",
			Params: map[string]any{"condition": "$input.amount >= 100"},
		}},
		CardSummary: []string{"condition"},
		Params: []types.ParamSpec{
			{Name: "condition", DisplayName: "Condition", Type: types.ParamString, Required: true, Description: "Boolean expression to evaluate",
				Widget: nodeinternal.WidgetExpression, Constraints: nodeinternal.Format(nodeinternal.FormatExpression)},
		},
		Inputs:  []types.PortSpec{{Name: "main", DisplayName: "Main"}},
		Outputs: []types.PortSpec{{Name: "true", DisplayName: "True"}, {Name: "false", DisplayName: "False"}},
		Docs: "Evaluates a boolean expression and routes on `true` or `false`. The node " +
			"does not transform data: each port passes the upstream data through unchanged, " +
			"so its output shape is the upstream shape.",
		OutputSchema: map[string]any{
			"type":                 "object",
			"additionalProperties": true,
			"description":          "The upstream data, passed through unchanged.",
		},
	}
}

func (n *IfNode) NodeType() string { return "xflow.if" }
func (n *IfNode) RawParams() any   { return map[string]any{"condition": n.Condition} }
func (n *IfNode) OnError(s types.OnError) types.Builder {
	n.SetOnError(s)
	return n
}

func (n *IfNode) Execute(ctx context.Context, input *types.Input) (*types.Output, error) {
	condStr, _ := input.Params["condition"].(string)
	if condStr == "" {
		return nil, fmt.Errorf("xflow.if: condition parameter is required")
	}

	env := exprx.BuildExprEnv(input, nil)
	result, err := exprx.EvalExpr(condStr, env, true)
	if err != nil {
		return nil, fmt.Errorf("xflow.if: %w", err)
	}

	// Use cast.ToBool for parity with xflow.switch rules mode. AsBool=true at
	// compile time already forces expr to return a bool, so this is a robustness
	// measure: if the expression engine ever yields a truthy non-bool (e.g. an
	// integer 1), both flow nodes coerce consistently instead of one erroring.
	boolResult := cast.ToBool(result)

	if boolResult {
		return &types.Output{Data: input.Data, Port: "true"}, nil
	}
	return &types.Output{Data: input.Data, Port: "false"}, nil
}

func init() { registry.Register(&IfNode{}) }
