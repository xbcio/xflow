package agent

import (
	"testing"

	"github.com/xbcio/xflow/node/registry"
	"github.com/xbcio/xflow/types"
)

func TestRegisterRegistersAgentNodes(t *testing.T) {
	Register()
	for _, nodeType := range []string{LLMNodeType, MCPToolNodeType} {
		handler, ok := registry.Lookup(nodeType)
		if !ok {
			t.Fatalf("registry.Lookup(%q) = false", nodeType)
		}
		if got := handler.Descriptor().Type; got != nodeType {
			t.Fatalf("registered descriptor type = %q, want %q", got, nodeType)
		}
	}
}

func TestRegisterInto(t *testing.T) {
	var got []string
	RegisterInto(func(handler types.ActionHandler) {
		got = append(got, handler.Descriptor().Type)
	})
	if len(got) != 2 || got[0] != LLMNodeType || got[1] != MCPToolNodeType {
		t.Fatalf("RegisterInto registered %v, want [%s %s]", got, LLMNodeType, MCPToolNodeType)
	}

	// A nil registrar is a documented no-op.
	RegisterInto(nil)
}

func TestDescriptors(t *testing.T) {
	descriptors := Descriptors()
	if len(descriptors) != 2 {
		t.Fatalf("Descriptors() length = %d, want 2", len(descriptors))
	}
	byType := make(map[string]types.Descriptor, len(descriptors))
	for _, descriptor := range descriptors {
		byType[descriptor.Type] = descriptor
	}

	llm, ok := byType[LLMNodeType]
	if !ok {
		t.Fatalf("missing %s descriptor", LLMNodeType)
	}
	if llm.Kind != types.NodeKindAction {
		t.Fatalf("llm kind = %q", llm.Kind)
	}
	if len(llm.Params) == 0 || len(llm.OutputSchema) == 0 || llm.Docs == "" || len(llm.Examples) == 0 {
		t.Fatalf("llm descriptor is incomplete: %#v", llm)
	}
	assertParamNames(t, llm, "endpoint", "model", "credential", "system_prompt", "prompt", "messages", "temperature", "max_tokens", "response_schema", "budget")
	assertExampleParams(t, llm, "endpoint", "model", "prompt")

	mcp, ok := byType[MCPToolNodeType]
	if !ok {
		t.Fatalf("missing %s descriptor", MCPToolNodeType)
	}
	if mcp.Kind != types.NodeKindAction {
		t.Fatalf("mcp kind = %q", mcp.Kind)
	}
	if len(mcp.Params) == 0 || len(mcp.OutputSchema) == 0 || mcp.Docs == "" || len(mcp.Examples) == 0 {
		t.Fatalf("mcp descriptor is incomplete: %#v", mcp)
	}
	assertParamNames(t, mcp, "server_url", "tool", "arguments", "credential", "max_response_bytes")
	assertExampleParams(t, mcp, "server_url", "tool")

	// Descriptors are freshly built, not a shared mutable value.
	descriptors[0].Params[0].Name = "mutated"
	if again := Descriptors(); again[0].Params[0].Name == "mutated" {
		t.Fatal("Descriptors() returned a shared descriptor")
	}
}

func TestBuilders(t *testing.T) {
	t.Run("llm", func(t *testing.T) {
		node := LLM("https://api.example.com/v1", "gpt-test").
			SetCredential("openai").
			SetSystemPrompt("system").
			SetPrompt("user").
			SetTemperature(0.5).
			SetMaxTokens(64).
			SetResponseSchema(map[string]any{"type": "object"}).
			SetBudget(map[string]any{"max_tokens": 100})
		if node.NodeType() != LLMNodeType {
			t.Fatalf("NodeType = %q", node.NodeType())
		}
		if node.Handler() != node {
			t.Fatal("Handler() did not return the node")
		}
		if node.OnError(types.OnErrorOutput) != node || node.OnErrorStrategy() != types.OnErrorOutput {
			t.Fatal("OnError did not set the strategy")
		}
		params := node.RawParams().(map[string]any)
		if params["endpoint"] != "https://api.example.com/v1" || params["model"] != "gpt-test" {
			t.Fatalf("RawParams = %#v", params)
		}
		if params["credential"] != "openai" || params["temperature"] != 0.5 || params["max_tokens"] != 64 {
			t.Fatalf("RawParams = %#v", params)
		}
	})

	t.Run("mcp tool", func(t *testing.T) {
		node := MCPTool("https://mcp.example.com/mcp", "search").
			SetArguments(map[string]any{"query": "xflow"}).
			SetCredential("mcp").
			SetMaxResponseBytes(128)
		if node.NodeType() != MCPToolNodeType {
			t.Fatalf("NodeType = %q", node.NodeType())
		}
		if node.Handler() != node {
			t.Fatal("Handler() did not return the node")
		}
		if node.OnError(types.OnErrorContinue) != node || node.OnErrorStrategy() != types.OnErrorContinue {
			t.Fatal("OnError did not set the strategy")
		}
		params := node.RawParams().(map[string]any)
		if params["server_url"] != "https://mcp.example.com/mcp" || params["tool"] != "search" {
			t.Fatalf("RawParams = %#v", params)
		}
		if params["credential"] != "mcp" || params["max_response_bytes"] != int64(128) {
			t.Fatalf("RawParams = %#v", params)
		}
	})
}

func assertParamNames(t *testing.T, descriptor types.Descriptor, want ...string) {
	t.Helper()
	got := make(map[string]bool, len(descriptor.Params))
	for _, param := range descriptor.Params {
		got[param.Name] = true
	}
	for _, name := range want {
		if !got[name] {
			t.Fatalf("%s descriptor is missing param %q", descriptor.Type, name)
		}
	}
}

func assertExampleParams(t *testing.T, descriptor types.Descriptor, want ...string) {
	t.Helper()
	params := descriptor.Examples[0].Params
	for _, name := range want {
		if _, ok := params[name]; !ok {
			t.Fatalf("%s example is missing param %q", descriptor.Type, name)
		}
	}
}
