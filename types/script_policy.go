package types

import "time"

// ScriptPolicy bounds what an xflow.script node may execute.
//
// The zero value preserves the pre-policy behavior outside AgentSafe. Under
// AgentSafe the script node supplies secure defaults (no js/goja, no inline
// code, a 60s timeout ceiling and a 256-record batch ceiling) unless the
// operator explicitly configures this policy through node.SetScriptPolicy.
type ScriptPolicy struct {
	// AllowedRuntimes lists the permitted "<language>/<runtime>" pairs, for
	// example "js/qjs" or "wasm/wazero". Empty means no runtime restriction
	// outside AgentSafe; under AgentSafe the default is every runtime except
	// js/goja.
	AllowedRuntimes []string `json:"allowed_runtimes,omitempty"`
	// AllowInlineCode permits a script supplied inline in the definition. When
	// false a script node must use a vetted artifact_digest. Outside AgentSafe
	// the default is true; under AgentSafe it is false.
	AllowInlineCode bool `json:"allow_inline_code,omitempty"`
	// MaxTimeout caps one script execution. Zero means no policy cap outside
	// AgentSafe; under AgentSafe it defaults to 60s.
	MaxTimeout time.Duration `json:"max_timeout,omitempty"`
	// MaxBatchMessages caps the "messages" array of a batch trigger input.
	// Zero means no policy cap outside AgentSafe; under AgentSafe it defaults
	// to 256.
	MaxBatchMessages int `json:"max_batch_messages,omitempty"`
}
