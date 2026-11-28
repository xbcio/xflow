package agent

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strings"

	"github.com/xbcio/xflow/internal/netguard"
	"github.com/xbcio/xflow/types"
)

// MCPToolNode implements xflow.mcp.tool: a single MCP Streamable HTTP
// tools/call invocation. It accepts both a JSON response and a single-event
// text/event-stream response.
type MCPToolNode struct {
	baseNode

	ServerURL        string
	Tool             string
	Arguments        map[string]any
	Credential       string
	MaxResponseBytes int64

	egress *netguard.DialPolicy
}

// MCPTool creates a builder for an xflow.mcp.tool node.
//
//	node := agent.MCPTool("https://mcp.example.com/mcp", "search").
//		SetArguments(map[string]any{"query": "xflow"})
func MCPTool(serverURL, tool string) *MCPToolNode {
	return &MCPToolNode{ServerURL: serverURL, Tool: tool}
}

// SetEgressPolicy installs a per-node egress policy. A process-wide policy
// still wins.
func (n *MCPToolNode) SetEgressPolicy(policy *netguard.DialPolicy) *MCPToolNode {
	if policy == nil {
		n.egress = nil
		return n
	}
	copyPolicy := cloneDialPolicy(*policy)
	n.egress = &copyPolicy
	return n
}

// SetArguments sets the MCP tool arguments object.
func (n *MCPToolNode) SetArguments(arguments map[string]any) *MCPToolNode {
	n.Arguments = arguments
	return n
}

// SetCredential sets the credential name whose value becomes the Bearer token.
func (n *MCPToolNode) SetCredential(name string) *MCPToolNode {
	n.Credential = name
	return n
}

// SetMaxResponseBytes sets the response cap. Values above MaxMCPResponseBytes
// are clamped by the handler.
func (n *MCPToolNode) SetMaxResponseBytes(maxBytes int64) *MCPToolNode {
	n.MaxResponseBytes = maxBytes
	return n
}

func (n *MCPToolNode) NodeType() string { return "xflow.mcp.tool" }

func (n *MCPToolNode) OnError(strategy types.OnError) types.Builder {
	n.setOnError(strategy)
	return n
}

func (n *MCPToolNode) Handler() types.ActionHandler { return n }

func (n *MCPToolNode) RawParams() any {
	params := map[string]any{
		"server_url": n.ServerURL,
		"tool":       n.Tool,
	}
	if n.Arguments != nil {
		params["arguments"] = n.Arguments
	}
	if n.Credential != "" {
		params["credential"] = n.Credential
	}
	if n.MaxResponseBytes > 0 {
		params["max_response_bytes"] = n.MaxResponseBytes
	}
	return params
}

func (n *MCPToolNode) Descriptor() types.Descriptor {
	return types.Descriptor{
		Type:        "xflow.mcp.tool",
		Kind:        types.NodeKindAction,
		DisplayName: "MCP Tool",
		Description: "通过 MCP Streamable HTTP 调用一个 tools/call 工具，支持 JSON 与单事件 SSE 响应。",
		Category:    "action",
		CardSummary: []string{"tool+server_url", "credential"},
		Params: []types.ParamSpec{
			{
				Name:        "server_url",
				DisplayName: "Server URL",
				Type:        types.ParamString,
				Required:    true,
				Description: "MCP Streamable HTTP endpoint URL.",
				Constraints: &types.Constraints{Format: "url"},
			},
			{
				Name:        "tool",
				DisplayName: "Tool",
				Type:        types.ParamString,
				Required:    true,
				Description: "MCP tool name passed to tools/call.",
			},
			{
				Name:        "arguments",
				DisplayName: "Arguments",
				Type:        types.ParamObject,
				Required:    false,
				Description: "Arguments object passed to the MCP tool.",
			},
			{
				Name:        "credential",
				DisplayName: "Credential",
				Type:        types.ParamString,
				Required:    false,
				Description: "Optional credential name; its value is sent as Authorization: Bearer.",
			},
			{
				Name:        "max_response_bytes",
				DisplayName: "Max Response Bytes",
				Type:        types.ParamNumber,
				Required:    false,
				Default:     DefaultMCPMaxResponseBytes,
				Description: "Response cap in bytes. Defaults to 64 KiB; the hard ceiling is 1 MiB.",
				Constraints: &types.Constraints{Min: floatPtr(1), Max: floatPtr(float64(MaxMCPResponseBytes))},
			},
		},
		Groups: []types.GroupSpec{
			{Key: "request", DisplayName: "Request"},
			{Key: "advanced", DisplayName: "Advanced", Collapsed: true},
		},
		Inputs:  []types.PortSpec{{Name: "main", DisplayName: "Main"}},
		Outputs: []types.PortSpec{{Name: "main", DisplayName: "Main"}, {Name: "error", DisplayName: "Error"}},
		Examples: []types.DescriptorExample{{
			Name:        "Search",
			Description: "Call a search tool exposed by an MCP server.",
			Params: map[string]any{
				"server_url": "https://mcp.example.com/mcp",
				"tool":       "search",
				"arguments":  map[string]any{"query": "xflow"},
			},
		}},
		Docs: "Sends a JSON-RPC 2.0 `tools/call` request to an MCP Streamable HTTP endpoint:\n\n" +
			"`{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":tool,\"arguments\":args}}`\n\n" +
			"The request advertises `Accept: application/json, text/event-stream`. A single JSON response and a " +
			"single-event SSE response (one or more `data:` lines) are both accepted. The response body is capped " +
			"strictly: exceeding `max_response_bytes` fails permanently with `mcp_response_too_large`.\n\n" +
			"A JSON-RPC `error` maps to `mcp_rpc_error`; `result.isError == true` maps to `mcp_tool_error`. Neither " +
			"diagnostic ever includes the resolved Bearer token.\n\n" +
			"Egress is always guarded by `internal/netguard`: private, loopback, link-local and special-purpose " +
			"addresses are blocked by default, and redirects are refused. An embedder may supply an explicit " +
			"allowlist via a node-level policy or `$runtime.vars.egress`.",
		OutputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"content":            map[string]any{"type": "array", "items": map[string]any{"type": "object", "additionalProperties": true}, "description": "MCP content blocks returned by the tool."},
				"structured_content": map[string]any{"description": "MCP structuredContent, when the server provides it."},
				"text":               map[string]any{"type": "string", "description": "Concatenated text content blocks."},
				"is_error":           map[string]any{"type": "boolean", "description": "False on the main port; an isError result is surfaced as a permanent node error."},
			},
			"required":             []any{"content", "text", "is_error"},
			"additionalProperties": false,
		},
	}
}

// Execute implements types.ActionHandler.
func (n *MCPToolNode) Execute(ctx context.Context, input *types.Input) (*types.Output, error) {
	ctx, cancel := applyInputTimeout(ctx, input)
	defer cancel()

	params := inputParams(input)
	serverURL := scalarString(params["server_url"])
	if serverURL == "" {
		return nil, permanent("mcp_server_url_required", "server_url parameter is required")
	}
	tool := scalarString(params["tool"])
	if tool == "" {
		return nil, permanent("mcp_tool_required", "tool parameter is required")
	}
	target, err := prepareURL(serverURL, "", "mcp")
	if err != nil {
		return nil, err
	}

	arguments := map[string]any{}
	if raw, ok := params["arguments"]; ok && raw != nil {
		obj, ok := raw.(map[string]any)
		if !ok {
			return nil, permanent("mcp_arguments_invalid", "arguments must be an object")
		}
		arguments = obj
	}

	maxResponseBytes, err := mcpMaxResponseBytes(params["max_response_bytes"])
	if err != nil {
		return nil, err
	}

	credentialName := scalarString(params["credential"])
	token, err := credentialToken(input, credentialName, "mcp")
	if err != nil {
		return nil, err
	}
	if input != nil && credentialName != "" {
		if policy := input.CredentialPolicy(credentialName); policy != nil {
			if !policy.AllowsNodeType(n.NodeType()) {
				return nil, permanent("mcp_credential_not_allowed",
					fmt.Sprintf("credential policy does not allow node type %q", n.NodeType()))
			}
			if err := policy.CheckURL(target); err != nil {
				return nil, permanent("mcp_credential_host_not_allowed",
					fmt.Sprintf("credential policy does not allow host %q", target.Hostname()))
			}
		}
	}

	egress := resolveEgressPolicy(input, n.egress)
	if err := checkEgressURL(egress, target, "mcp"); err != nil {
		return nil, err
	}

	payload, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      tool,
			"arguments": arguments,
		},
	})
	if err != nil {
		return nil, permanent("mcp_invalid_request", "could not encode the JSON-RPC request")
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(), bytes.NewReader(payload))
	if err != nil {
		return nil, permanent("mcp_invalid_request", "could not create the HTTP request")
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}

	client := newGuardedClient(egress, "mcp")
	resp, err := client.Do(req)
	if err != nil {
		return nil, classifyTransportError(err, target, token, "mcp")
	}
	defer func() { _ = resp.Body.Close() }()

	body, truncated, err := readCappedBody(resp.Body, maxResponseBytes)
	if err != nil {
		return nil, transient("mcp_read_response", "could not read the MCP response")
	}
	if truncated {
		return nil, permanent("mcp_response_too_large",
			fmt.Sprintf("MCP response exceeds max_response_bytes %d", maxResponseBytes))
	}

	rpc, parseErr := parseMCPResponse(resp.Header.Get("Content-Type"), body)
	if parseErr != nil {
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return nil, mcpStatusError(resp.StatusCode, body, token)
		}
		return nil, permanent("mcp_invalid_response", "MCP response is neither valid JSON nor a single-event SSE message")
	}
	return handleMCPResponse(rpc, token)
}

type mcpRPCResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      any             `json:"id"`
	Result  json.RawMessage `json:"result"`
	Error   *mcpRPCError    `json:"error"`
}

type mcpRPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data"`
}

func parseMCPResponse(contentType string, body []byte) (*mcpRPCResponse, error) {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return nil, errors.New("empty MCP response")
	}
	lowerType := strings.ToLower(contentType)
	if strings.Contains(lowerType, "text/event-stream") ||
		bytes.HasPrefix(trimmed, []byte("event:")) ||
		bytes.HasPrefix(trimmed, []byte("data:")) {
		if rpc := parseSSEResponse(trimmed); rpc != nil {
			return rpc, nil
		}
		// A server may mislabel a plain JSON body as an event stream. The
		// body is already capped, so the fallback is cheap and safe.
		if rpc, err := decodeMCPResponse(trimmed); err == nil {
			return rpc, nil
		}
		return nil, errors.New("no JSON-RPC response in the event stream")
	}
	if rpc, err := decodeMCPResponse(trimmed); err == nil {
		return rpc, nil
	}
	if rpc := parseSSEResponse(trimmed); rpc != nil {
		return rpc, nil
	}
	return nil, errors.New("invalid MCP response")
}

func decodeMCPResponse(body []byte) (*mcpRPCResponse, error) {
	var rpc mcpRPCResponse
	if err := json.Unmarshal(body, &rpc); err != nil {
		return nil, err
	}
	if rpc.JSONRPC == "" && rpc.Result == nil && rpc.Error == nil {
		return nil, errors.New("not a JSON-RPC response")
	}
	if rpc.Result == nil && rpc.Error == nil {
		return nil, errors.New("JSON-RPC response has neither result nor error")
	}
	return &rpc, nil
}

func parseSSEResponse(body []byte) *mcpRPCResponse {
	scanner := bufio.NewScanner(bytes.NewReader(body))
	scanner.Buffer(make([]byte, 0, 4096), len(body)+1)
	var data []string
	flush := func() *mcpRPCResponse {
		if len(data) == 0 {
			return nil
		}
		joined := strings.Join(data, "\n")
		data = data[:0]
		rpc, err := decodeMCPResponse([]byte(joined))
		if err != nil {
			return nil
		}
		return rpc
	}
	for scanner.Scan() {
		line := strings.TrimSuffix(scanner.Text(), "\r")
		if line == "" {
			if rpc := flush(); rpc != nil {
				return rpc
			}
			continue
		}
		if strings.HasPrefix(line, "data:") {
			value := strings.TrimPrefix(line, "data:")
			value = strings.TrimPrefix(value, " ")
			data = append(data, value)
		}
	}
	return flush()
}

func handleMCPResponse(rpc *mcpRPCResponse, token string) (*types.Output, error) {
	if rpc.Error != nil {
		message := redactSecret(truncateForMessage(rpc.Error.Message, 512), token)
		if message == "" {
			message = "MCP server returned a JSON-RPC error"
		}
		return nil, permanentDetails("mcp_rpc_error", message, map[string]any{"code": rpc.Error.Code})
	}
	if len(rpc.Result) == 0 {
		return nil, permanent("mcp_invalid_response", "MCP response has no result")
	}
	var result map[string]any
	if err := json.Unmarshal(rpc.Result, &result); err != nil || result == nil {
		return nil, permanent("mcp_invalid_response", "MCP result is not an object")
	}

	content := []any{}
	if raw, ok := result["content"]; ok && raw != nil {
		if items, ok := raw.([]any); ok {
			content = items
		}
	}
	isError, _ := result["isError"].(bool)
	structured := result["structuredContent"]
	if structured == nil {
		structured = result["structured_content"]
	}
	text := mcpContentText(content)

	safeContent := redactValue(content, token)
	safeStructured := redactValue(structured, token)
	safeText := redactSecret(text, token)

	if isError {
		message := safeText
		if message == "" {
			message = "MCP tool reported an error"
		}
		return nil, permanentDetails("mcp_tool_error", message, map[string]any{"content": safeContent})
	}

	return &types.Output{
		Data: map[string]any{
			"content":            safeContent,
			"structured_content": safeStructured,
			"text":               safeText,
			"is_error":           false,
		},
		Port: "main",
	}, nil
}

func mcpContentText(content []any) string {
	var builder strings.Builder
	for _, item := range content {
		if block, ok := item.(map[string]any); ok {
			if text, ok := block["text"].(string); ok {
				builder.WriteString(text)
			}
		}
	}
	return builder.String()
}

func mcpMaxResponseBytes(raw any) (int64, error) {
	if raw == nil {
		return DefaultMCPMaxResponseBytes, nil
	}
	value, ok := numberValue(raw)
	if !ok || value <= 0 || value != math.Trunc(value) {
		return 0, permanent("mcp_invalid_max_response_bytes", "max_response_bytes must be a positive integer")
	}
	if value > float64(MaxMCPResponseBytes) {
		return MaxMCPResponseBytes, nil
	}
	return int64(value), nil
}

func mcpStatusError(status int, body []byte, secret string) error {
	snippet := redactSecret(truncateForMessage(strings.TrimSpace(string(body)), 512), secret)
	message := fmt.Sprintf("MCP server returned HTTP %d", status)
	if snippet != "" {
		message += ": " + snippet
	}
	switch {
	case status == http.StatusTooManyRequests:
		return transient("mcp_rate_limited", message)
	case status == http.StatusRequestTimeout:
		return transient("mcp_server_timeout", message)
	case status >= 500:
		return transient("mcp_server_unavailable", message)
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		return permanent("mcp_unauthorized", message)
	default:
		return permanent("mcp_request_rejected", message)
	}
}
