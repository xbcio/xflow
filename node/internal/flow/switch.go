package flow

import (
	"context"
	"fmt"

	"github.com/xbcio/xflow/types"

	"github.com/spf13/cast"
	"github.com/xbcio/xflow/exprx"
	nodeinternal "github.com/xbcio/xflow/node/internal"
	"github.com/xbcio/xflow/node/registry"
)

// SwitchRule defines a single routing rule for SwitchNode.
type SwitchRule struct {
	Condition string
	Output    string
}

// SwitchNode implements xflow.switch — multi-branch routing node.
type SwitchNode struct {
	nodeinternal.BaseNode
	Mode          string // "rules" or "expression"
	Rules         []SwitchRule
	Expression    string
	DefaultOutput string
}

// Switch creates a multi-branch routing node in rules mode.
//
//	node.Switch([]node.SwitchRule{
//	    {Condition: "status == \"active\"", Output: "active"},
//	}, "default")
func Switch(rules []SwitchRule, defaultOutput string) *SwitchNode {
	return &SwitchNode{Mode: "rules", Rules: rules, DefaultOutput: defaultOutput}
}

// SwitchExpr creates a multi-branch routing node in expression mode.
//
//	node.SwitchExpr("category", "other")
func SwitchExpr(expression string, defaultOutput string) *SwitchNode {
	return &SwitchNode{Mode: "expression", Expression: expression, DefaultOutput: defaultOutput}
}

func (n *SwitchNode) Descriptor() types.Descriptor {
	return types.Descriptor{
		Type:        "xflow.switch",
		DisplayName: "Switch",
		Description: "按规则或表达式结果选择输出端口，未命中时走默认端口。",
		Category:    "control",
		Examples: []types.DescriptorExample{{
			Name: "按金额分流",
			Params: map[string]any{
				"mode":           "rules",
				"outputs":        []string{"high", "low"},
				"default_output": "low",
				"rules": []any{
					map[string]any{"condition": "$input.amount >= 100", "output": "high"},
				},
			},
		}},
		CardSummary: []string{"rules", "expression"},
		Params: []types.ParamSpec{
			{Name: "mode", DisplayName: "Mode", Type: types.ParamString, Required: true, Description: "Routing mode: \"rules\" or \"expression\"",
				Group: "routing",
				Enum: []types.EnumOption{
					{Value: "rules", DisplayName: "Rules", Description: "First rule whose condition holds picks the output"},
					{Value: "expression", DisplayName: "Expression", Description: "Expression result is the output port name"},
				}},
			// Not Required: node.Switch never emits outputs and neither the
			// handler nor the compiler reads it (a pre-existing gap), so a
			// Required flag would make the param validator reject every
			// switch built by the SDK's own factory under enforce. Required is
			// not part of any workflow hash, and no Default is involved, so
			// relaxing it changes no registered workflow.
			{Name: "outputs", DisplayName: "Outputs", Type: types.ParamArray, Required: false, Description: "List of output port names (dynamic)",
				Group: "routing", Item: nodeinternal.StringItem()},
			// Execute treats an empty mode as rules, hence the nil.
			{Name: "rules", DisplayName: "Rules", Type: types.ParamArray, Required: false, Description: "Rule list for rules mode",
				Group:       "routing",
				VisibleWhen: nodeinternal.CondIn("mode", "rules", nil),
				Item: &types.ParamSpec{Type: types.ParamObject, Fields: []types.ParamSpec{
					{Name: "condition", DisplayName: "Condition", Type: types.ParamString, Description: "Boolean expression; a rule with an empty condition is skipped",
						Widget: nodeinternal.WidgetExpression, Constraints: nodeinternal.Format(nodeinternal.FormatExpression)},
					{Name: "output", DisplayName: "Output", Type: types.ParamString, Description: "Output port taken when condition holds; a rule with an empty output is skipped",
						Widget: nodeinternal.WidgetPortSelect},
				}}},
			{Name: "expression", DisplayName: "Expression", Type: types.ParamString, Required: false, Description: "Expression for expression mode",
				Group: "routing", Widget: nodeinternal.WidgetExpression, Constraints: nodeinternal.Format(nodeinternal.FormatExpression),
				VisibleWhen: nodeinternal.CondEq("mode", "expression"), RequiredWhen: nodeinternal.CondEq("mode", "expression")},
			{Name: "default_output", DisplayName: "Default Output", Type: types.ParamString, Required: false, Description: "Port name used when no rule matches",
				Group: "routing", Widget: nodeinternal.WidgetPortSelect},
		},
		Groups: []types.GroupSpec{
			{Key: "routing", DisplayName: "Routing"},
		},
		Inputs:             []types.PortSpec{{Name: "main", DisplayName: "Main"}},
		Outputs:            []types.PortSpec{},
		DynamicOutputsFrom: "outputs",
		Docs: "Routes to one of the ports named by `outputs`: the first matching rule in " +
			"rules mode, or the expression's string result in expression mode, falling " +
			"back to `default_output`. The selected port passes the upstream data through " +
			"unchanged, so its output shape is the upstream shape.",
		OutputSchema: map[string]any{
			"type":                 "object",
			"additionalProperties": true,
			"description":          "The upstream data, passed through unchanged.",
		},
	}
}

func (n *SwitchNode) NodeType() string { return "xflow.switch" }
func (n *SwitchNode) OnError(s types.OnError) types.Builder {
	n.SetOnError(s)
	return n
}

func (n *SwitchNode) RawParams() any {
	params := map[string]any{
		"mode":           n.Mode,
		"default_output": n.DefaultOutput,
	}
	if n.Mode == "rules" {
		rawRules := make([]any, len(n.Rules))
		for i, r := range n.Rules {
			rawRules[i] = map[string]any{"condition": r.Condition, "output": r.Output}
		}
		params["rules"] = rawRules
	} else {
		params["expression"] = n.Expression
	}
	return params
}

func (n *SwitchNode) Execute(ctx context.Context, input *types.Input) (*types.Output, error) {
	mode := cast.ToString(input.Params["mode"])
	if mode == "" {
		mode = "rules"
	}

	switch mode {
	case "rules":
		return n.executeRules(input)
	case "expression":
		return n.executeExpression(input)
	default:
		return nil, fmt.Errorf("xflow.switch: unknown mode %q", mode)
	}
}

func (n *SwitchNode) executeRules(input *types.Input) (*types.Output, error) {
	rules, _ := input.Params["rules"].([]any)
	env := exprx.BuildExprEnv(input, nil)

	for _, r := range rules {
		rule, ok := r.(map[string]any)
		if !ok {
			continue
		}
		condStr := cast.ToString(rule["condition"])
		if condStr == "" {
			continue
		}
		output := cast.ToString(rule["output"])
		if output == "" {
			continue
		}

		result, err := exprx.EvalExpr(condStr, env, true)
		if err != nil {
			return nil, fmt.Errorf("xflow.switch: rule condition %q: %w", condStr, err)
		}
		if matched := cast.ToBool(result); matched {
			return &types.Output{Data: input.Data, Port: output}, nil
		}
	}

	defaultOutput := cast.ToString(input.Params["default_output"])
	if defaultOutput == "" {
		defaultOutput = "default"
	}
	return &types.Output{Data: input.Data, Port: defaultOutput}, nil
}

func (n *SwitchNode) executeExpression(input *types.Input) (*types.Output, error) {
	exprStr := cast.ToString(input.Params["expression"])
	if exprStr == "" {
		return nil, fmt.Errorf("xflow.switch: expression parameter is required in expression mode")
	}

	env := exprx.BuildExprEnv(input, nil)
	result, err := exprx.EvalExpr(exprStr, env, false)
	if err != nil {
		return nil, fmt.Errorf("xflow.switch: %w", err)
	}

	port := cast.ToString(result)
	if port == "" {
		defaultOutput := cast.ToString(input.Params["default_output"])
		if defaultOutput == "" {
			defaultOutput = "default"
		}
		port = defaultOutput
	}
	return &types.Output{Data: input.Data, Port: port}, nil
}

func init() { registry.Register(&SwitchNode{}) }
