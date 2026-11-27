package script

import (
	"sync"
	"time"

	"github.com/xbcio/xflow/internal/netguard"
	"github.com/xbcio/xflow/types"
)

// AgentSafe script ceilings. They are deliberately constants, not knobs a DSL
// author can raise: the script node is the one place a workflow can run
// arbitrary code, and a limit that a definition can override is not a limit.
const (
	agentSafeMaxScriptTimeout    = 60 * time.Second
	agentSafeMaxBatchMessages    = 256
	agentSafeDefaultNoInlineCode = false
	agentSafeForbiddenJSRuntime  = "goja"
	agentSafeForbiddenJSLanguage = "js"
)

var agentSafeAllowedRuntimes = []string{
	"js/qjs",
	"wasm/wazero",
	"wasm/wazero-reactor",
}

var (
	policyMu         sync.RWMutex
	policyConfigured bool
	configuredPolicy types.ScriptPolicy
)

// SetPolicy installs the process-wide script policy. A zero-valued policy
// explicitly allows inline code and imposes no ceiling outside AgentSafe; inside
// AgentSafe the secure defaults still apply to unset fields.
func SetPolicy(p types.ScriptPolicy) {
	policyMu.Lock()
	configuredPolicy = p
	policyConfigured = true
	policyMu.Unlock()
}

// CurrentPolicy returns the configured policy and whether one was installed.
func CurrentPolicy() (types.ScriptPolicy, bool) {
	policyMu.RLock()
	defer policyMu.RUnlock()
	return configuredPolicy, policyConfigured
}

// effectivePolicy resolves the configured policy with the AgentSafe defaults.
// active reports whether any restriction should be enforced.
func effectivePolicy() (types.ScriptPolicy, bool, bool) {
	p, configured := CurrentPolicy()
	agentSafe := netguard.AgentSafeEnabled()
	if !agentSafe {
		return p, configured, false
	}

	// AgentSafe: ban js/goja regardless of an operator list, default the
	// runtime list to the sandboxed engines, require vetted artifacts unless
	// inline code was explicitly enabled, and clamp the two ceilings.
	if len(p.AllowedRuntimes) == 0 {
		p.AllowedRuntimes = append([]string(nil), agentSafeAllowedRuntimes...)
	}
	if !configured {
		p.AllowInlineCode = agentSafeDefaultNoInlineCode
	}
	if p.MaxTimeout <= 0 || p.MaxTimeout > agentSafeMaxScriptTimeout {
		p.MaxTimeout = agentSafeMaxScriptTimeout
	}
	if p.MaxBatchMessages <= 0 || p.MaxBatchMessages > agentSafeMaxBatchMessages {
		p.MaxBatchMessages = agentSafeMaxBatchMessages
	}
	return p, true, true
}

func runtimeAllowed(p types.ScriptPolicy, language, runtime string, agentSafe bool) bool {
	if agentSafe && language == agentSafeForbiddenJSLanguage && runtime == agentSafeForbiddenJSRuntime {
		return false
	}
	if len(p.AllowedRuntimes) == 0 {
		return true
	}
	want := language + "/" + runtime
	for _, allowed := range p.AllowedRuntimes {
		if allowed == want {
			return true
		}
	}
	return false
}

func clampScriptTimeout(p types.ScriptPolicy, requested time.Duration) time.Duration {
	if p.MaxTimeout <= 0 {
		return requested
	}
	if requested <= 0 || requested > p.MaxTimeout {
		return p.MaxTimeout
	}
	return requested
}
