package script

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/xbcio/xflow/internal/netguard"
	"github.com/xbcio/xflow/types"
)

func resetScriptPolicy(t *testing.T) {
	t.Helper()
	origPolicy, origConfigured := CurrentPolicy()
	t.Cleanup(func() {
		policyMu.Lock()
		configuredPolicy = origPolicy
		policyConfigured = origConfigured
		policyMu.Unlock()
		netguard.SetAgentSafeConfig(netguard.AgentSafeConfig{})
	})
}

func TestAgentSafeScriptPolicyDefaults(t *testing.T) {
	resetScriptPolicy(t)
	netguard.SetAgentSafeConfig(netguard.AgentSafeConfig{Enabled: true})

	policy, active, agentSafe := effectivePolicy()
	if !active || !agentSafe {
		t.Fatalf("effectivePolicy active=%t agentSafe=%t, want true/true", active, agentSafe)
	}
	if policy.AllowInlineCode {
		t.Fatal("AgentSafe default allows inline code")
	}
	if policy.MaxTimeout != agentSafeMaxScriptTimeout {
		t.Fatalf("MaxTimeout = %s, want %s", policy.MaxTimeout, agentSafeMaxScriptTimeout)
	}
	if policy.MaxBatchMessages != agentSafeMaxBatchMessages {
		t.Fatalf("MaxBatchMessages = %d, want %d", policy.MaxBatchMessages, agentSafeMaxBatchMessages)
	}
	if runtimeAllowed(policy, "js", "goja", true) {
		t.Fatal("AgentSafe permitted js/goja")
	}
	for _, pair := range [][2]string{{"js", "qjs"}, {"wasm", "wazero"}, {"wasm", "wazero-reactor"}} {
		if !runtimeAllowed(policy, pair[0], pair[1], true) {
			t.Fatalf("AgentSafe rejected %s/%s", pair[0], pair[1])
		}
	}
}

func TestClampScriptTimeout(t *testing.T) {
	if got := clampScriptTimeout(types.ScriptPolicy{MaxTimeout: time.Minute}, 10*time.Minute); got != time.Minute {
		t.Fatalf("clamp = %s, want 1m", got)
	}
	if got := clampScriptTimeout(types.ScriptPolicy{MaxTimeout: time.Minute}, 5*time.Second); got != 5*time.Second {
		t.Fatalf("clamp = %s, want requested 5s", got)
	}
	if got := clampScriptTimeout(types.ScriptPolicy{}, 10*time.Minute); got != 10*time.Minute {
		t.Fatalf("unconfigured policy clamped to %s", got)
	}
}

func TestAgentSafeScriptRejectsInlineAndGoja(t *testing.T) {
	resetScriptPolicy(t)
	netguard.SetAgentSafeConfig(netguard.AgentSafeConfig{Enabled: true})

	node := &ScriptNode{}
	params := func(code, runtime, language string) *types.Input {
		return &types.Input{Params: map[string]any{
			"code":     code,
			"runtime":  runtime,
			"language": language,
		}}
	}
	if _, err := node.Execute(context.Background(), params("return 1", "qjs", "js")); err == nil ||
		!strings.Contains(err.Error(), "inline code is disabled") {
		t.Fatalf("inline code error = %v", err)
	}
	if _, err := node.Execute(context.Background(), params("", "goja", "js")); err == nil ||
		!strings.Contains(err.Error(), "not allowed") {
		t.Fatalf("goja error = %v", err)
	}
}

func TestAgentSafeScriptRejectsCredentialInjection(t *testing.T) {
	resetScriptPolicy(t)
	netguard.SetAgentSafeConfig(netguard.AgentSafeConfig{Enabled: true})

	// Custom policy explicitly allows inline qjs so the credential gate, not the
	// inline-code gate, is the failure under test.
	SetPolicy(types.ScriptPolicy{
		AllowInlineCode:  true,
		AllowedRuntimes:  []string{"js/qjs"},
		MaxTimeout:       time.Minute,
		MaxBatchMessages: 16,
	})
	node := &ScriptNode{}
	input := &types.Input{Params: map[string]any{
		"code":        "return 1",
		"runtime":     "qjs",
		"language":    "js",
		"credentials": []any{"db"},
	}}
	_, err := node.Execute(context.Background(), input)
	if err == nil || !strings.Contains(err.Error(), "credential injection is disabled") {
		t.Fatalf("credential error = %v", err)
	}
}

func TestAgentSafeScriptBatchCeiling(t *testing.T) {
	resetScriptPolicy(t)
	netguard.SetAgentSafeConfig(netguard.AgentSafeConfig{Enabled: true})
	SetPolicy(types.ScriptPolicy{
		AllowInlineCode:  true,
		AllowedRuntimes:  []string{"js/qjs"},
		MaxTimeout:       time.Minute,
		MaxBatchMessages: 2,
	})
	node := &ScriptNode{}
	input := &types.Input{
		Params: map[string]any{"code": "return 1", "runtime": "qjs", "language": "js"},
		Data:   map[string]any{"messages": []any{1, 2, 3}},
	}
	_, err := node.Execute(context.Background(), input)
	if err == nil || !strings.Contains(err.Error(), "policy ceiling") {
		t.Fatalf("batch ceiling error = %v", err)
	}
}
