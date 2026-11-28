// Package agent is the standalone, opt-in Agent-Native extension module for
// XFlow. It provides two action nodes:
//
//   - xflow.llm: an OpenAI-compatible Chat Completions call with structured
//     JSON output validation and token/cost budget ceilings.
//   - xflow.mcp.tool: a single MCP Streamable HTTP tools/call invocation with
//     JSON and single-event SSE response parsing.
//
// The module is intentionally independent of engine/ and of the default node
// builtins: importing it has no registration side effect. A host opts in by
// calling Register (the global node registry) or RegisterInto (a custom
// registrar). Its production imports are limited to the Go standard library,
// github.com/xbcio/xflow/types, github.com/xbcio/xflow/internal/netguard and
// github.com/xbcio/xflow/node/registry, so engine/ never gains an AI
// dependency.
package agent

import (
	"github.com/xbcio/xflow/node/registry"
	"github.com/xbcio/xflow/types"
)

const (
	// LLMNodeType is the node type registered by LLMNode.
	LLMNodeType = "xflow.llm"
	// MCPToolNodeType is the node type registered by MCPToolNode.
	MCPToolNodeType = "xflow.mcp.tool"
)

// Register registers xflow.llm and xflow.mcp.tool in the process-global node
// registry. It is the explicit opt-in; importing this package alone does not
// register anything.
//
// Register is safe to call more than once: the registry keeps the latest
// version of each type.
func Register() {
	RegisterInto(registry.Register)
}

// RegisterInto registers the agent-native handlers through the supplied
// registrar. A nil registrar is a no-op, which lets a host conditionally wire
// the extension without a nil check at the call site.
func RegisterInto(register func(types.ActionHandler)) {
	if register == nil {
		return
	}
	register(&LLMNode{})
	register(&MCPToolNode{})
}

// Descriptors returns the descriptors of the agent-native node types. They are
// freshly built values, so a caller may mutate the result without affecting the
// registry or later calls.
func Descriptors() []types.Descriptor {
	return []types.Descriptor{
		(&LLMNode{}).Descriptor(),
		(&MCPToolNode{}).Descriptor(),
	}
}
