package graph

import (
	"strings"
	"testing"

	"github.com/xbcio/xflow/internal/netguard"
	"github.com/xbcio/xflow/types"
)

func agentSafeDef(nodeType string) *types.WorkflowDef {
	return &types.WorkflowDef{
		Name: "agent-safe",
		Nodes: []types.NodeDef{
			{Name: "egress", Type: nodeType},
		},
	}
}

func TestCompile_AgentSafeRejectsHighRiskNodeTypes(t *testing.T) {
	for _, nodeType := range netguard.DefaultAgentSafeDeniedNodeTypes {
		t.Run(nodeType, func(t *testing.T) {
			_, err := CompileWithOptions(agentSafeDef(nodeType), CompileOptions{
				NodeTypePolicy: &NodeTypePolicy{AgentSafe: true},
			})
			if err == nil {
				t.Fatalf("AgentSafe compiled high-risk node type %q", nodeType)
			}
			if !strings.Contains(err.Error(), nodeType) {
				t.Fatalf("error %q does not name the forbidden node type", err)
			}
		})
	}
}

func TestCompile_AgentSafeAllowlistPermitsNodeType(t *testing.T) {
	_, err := CompileWithOptions(agentSafeDef("xflow.trigger.redis"), CompileOptions{
		NodeTypePolicy: &NodeTypePolicy{
			AgentSafe:        true,
			AllowedNodeTypes: []string{"xflow.trigger.redis"},
		},
	})
	if err != nil {
		t.Fatalf("explicit allowlist did not permit the node type: %v", err)
	}
}

func TestCompile_AgentSafePermitsOrdinaryNodeTypes(t *testing.T) {
	if _, err := CompileWithOptions(agentSafeDef("xflow.http"), CompileOptions{
		NodeTypePolicy: &NodeTypePolicy{AgentSafe: true},
	}); err != nil {
		t.Fatalf("AgentSafe rejected xflow.http: %v", err)
	}
}

func TestCompile_AgentSafeDirectOptionForm(t *testing.T) {
	if _, err := CompileWithOptions(agentSafeDef("xflow.browser.cdp"), CompileOptions{AgentSafe: true}); err == nil {
		t.Fatal("CompileOptions.AgentSafe did not gate the node type")
	}
	if _, err := CompileWithOptions(agentSafeDef("xflow.browser.cdp"), CompileOptions{
		AgentSafe:        true,
		AllowedNodeTypes: []string{"xflow.browser.cdp"},
	}); err != nil {
		t.Fatalf("CompileOptions.AllowedNodeTypes did not permit the type: %v", err)
	}
}

func TestCompile_ProcessAgentSafeAppliesToPlainCompile(t *testing.T) {
	netguard.SetAgentSafeConfig(netguard.AgentSafeConfig{Enabled: true})
	t.Cleanup(func() { netguard.SetAgentSafeConfig(netguard.AgentSafeConfig{}) })

	if _, err := Compile(agentSafeDef("xflow.trigger.kafka")); err == nil {
		t.Fatal("process-wide AgentSafe did not gate Compile")
	}
}

func TestCompile_UnconditionalDenyList(t *testing.T) {
	_, err := CompileWithOptions(agentSafeDef("xflow.http"), CompileOptions{
		NodeTypePolicy: &NodeTypePolicy{DeniedNodeTypes: []string{"xflow.http"}},
	})
	if err == nil {
		t.Fatal("unconditional deny list did not reject the node type")
	}
}

func TestCompile_AgentSafeRejectsNestedBodyNodeType(t *testing.T) {
	def := &types.WorkflowDef{
		Name: "nested",
		Nodes: []types.NodeDef{{
			Name: "loop",
			Type: "xflow.map",
			Parameters: map[string]any{
				"body": map[string]any{
					"type": "xflow.subgraph",
					"parameters": map[string]any{
						"nodes": []any{
							map[string]any{"name": "hidden", "type": "xflow.trigger.redis"},
						},
					},
				},
			},
		}},
	}
	_, err := CompileWithOptions(def, CompileOptions{
		NodeTypePolicy: &NodeTypePolicy{AgentSafe: true},
	})
	if err == nil {
		t.Fatal("AgentSafe did not inspect a nested body")
	}
	if !strings.Contains(err.Error(), "xflow.trigger.redis") {
		t.Fatalf("error %q does not name the nested high-risk type", err)
	}
}
