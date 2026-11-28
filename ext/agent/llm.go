package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"strings"

	"github.com/xbcio/xflow/internal/netguard"
	"github.com/xbcio/xflow/types"
)

// LLMNode implements xflow.llm: an OpenAI-compatible Chat Completions call
// with optional structured-output validation and token/cost budgeting.
//
// The node never carries a secret in a parameter. credential names a credential
// resolved through input.Credential, and the resolved value is only ever placed
// in the Authorization header.
type LLMNode struct {
	baseNode

	Endpoint       string
	Model          string
	Credential     string
	SystemPrompt   string
	Prompt         string
	Messages       any
	Temperature    *float64
	MaxTokens      int
	ResponseSchema map[string]any
	Budget         map[string]any

	// egress is an optional per-node dial policy. A process-wide policy
	// (AgentSafe or node.SetDialPolicy) still wins.
	egress *netguard.DialPolicy
}

// LLM creates a builder for an xflow.llm node.
//
//	node := agent.LLM("https://api.openai.com/v1", "gpt-4o-mini").
//		SetCredential("openai").SetPrompt("Summarize: $input.text")
func LLM(endpoint, model string) *LLMNode {
	return &LLMNode{Endpoint: endpoint, Model: model}
}

// SetEgressPolicy installs a per-node egress policy. It exists for embedded
// hosts and tests that need an explicit allowlist (for example a loopback mock)
// without changing the process-wide policy.
func (n *LLMNode) SetEgressPolicy(policy *netguard.DialPolicy) *LLMNode {
	if policy == nil {
		n.egress = nil
		return n
	}
	copyPolicy := cloneDialPolicy(*policy)
	n.egress = &copyPolicy
	return n
}

// SetCredential sets the credential name resolved from input.Credential.
func (n *LLMNode) SetCredential(name string) *LLMNode { n.Credential = name; return n }

// SetSystemPrompt sets the system message prepended to the conversation.
func (n *LLMNode) SetSystemPrompt(prompt string) *LLMNode { n.SystemPrompt = prompt; return n }

// SetPrompt sets a user message.
func (n *LLMNode) SetPrompt(prompt string) *LLMNode { n.Prompt = prompt; return n }

// SetMessages sets the raw chat messages array.
func (n *LLMNode) SetMessages(messages any) *LLMNode { n.Messages = messages; return n }

// SetTemperature sets the sampling temperature.
func (n *LLMNode) SetTemperature(temperature float64) *LLMNode {
	n.Temperature = &temperature
	return n
}

// SetMaxTokens sets the response token limit.
func (n *LLMNode) SetMaxTokens(maxTokens int) *LLMNode { n.MaxTokens = maxTokens; return n }

// SetResponseSchema sets the JSON Schema response_schema must satisfy.
func (n *LLMNode) SetResponseSchema(schema map[string]any) *LLMNode {
	n.ResponseSchema = schema
	return n
}

// SetBudget sets the token/cost budget object.
func (n *LLMNode) SetBudget(budget map[string]any) *LLMNode { n.Budget = budget; return n }

func (n *LLMNode) NodeType() string { return "xflow.llm" }

func (n *LLMNode) OnError(strategy types.OnError) types.Builder {
	n.setOnError(strategy)
	return n
}

func (n *LLMNode) Handler() types.ActionHandler { return n }

func (n *LLMNode) RawParams() any {
	params := map[string]any{
		"endpoint": n.Endpoint,
		"model":    n.Model,
	}
	if n.Credential != "" {
		params["credential"] = n.Credential
	}
	if n.SystemPrompt != "" {
		params["system_prompt"] = n.SystemPrompt
	}
	if n.Prompt != "" {
		params["prompt"] = n.Prompt
	}
	if n.Messages != nil {
		params["messages"] = n.Messages
	}
	if n.Temperature != nil {
		params["temperature"] = *n.Temperature
	}
	if n.MaxTokens > 0 {
		params["max_tokens"] = n.MaxTokens
	}
	if n.ResponseSchema != nil {
		params["response_schema"] = n.ResponseSchema
	}
	if n.Budget != nil {
		params["budget"] = n.Budget
	}
	return params
}

func (n *LLMNode) Descriptor() types.Descriptor {
	return types.Descriptor{
		Type:        "xflow.llm",
		Kind:        types.NodeKindAction,
		DisplayName: "LLM Chat",
		Description: "调用 OpenAI 兼容的 Chat Completions 接口，支持结构化 JSON 输出、Token 与成本预算熔断。",
		Category:    "action",
		CardSummary: []string{"model+endpoint", "credential"},
		Params: []types.ParamSpec{
			{
				Name:        "endpoint",
				DisplayName: "Endpoint",
				Type:        types.ParamString,
				Required:    true,
				Description: "OpenAI-compatible base URL (https://host/v1) or a full /chat/completions URL.",
				Constraints: &types.Constraints{Format: "url"},
			},
			{
				Name:        "model",
				DisplayName: "Model",
				Type:        types.ParamString,
				Required:    true,
				Description: "Provider model name, for example gpt-4o-mini.",
			},
			{
				Name:        "credential",
				DisplayName: "Credential",
				Type:        types.ParamString,
				Required:    false,
				Description: "Name of the credential resolved from input.Credentials. The secret itself is never a parameter value.",
			},
			{
				Name:        "system_prompt",
				DisplayName: "System Prompt",
				Type:        types.ParamString,
				Required:    false,
				Description: "Optional system message prepended to the conversation.",
			},
			{
				Name:        "prompt",
				DisplayName: "Prompt",
				Type:        types.ParamString,
				Required:    false,
				Description: "Optional user message. At least one of prompt or messages is required.",
			},
			{
				Name:        "messages",
				DisplayName: "Messages",
				Type:        types.ParamArray,
				Required:    false,
				Description: "Optional OpenAI-style chat messages array.",
				Item:        &types.ParamSpec{Type: types.ParamObject, Description: "A chat message object with role and content."},
			},
			{
				Name:        "temperature",
				DisplayName: "Temperature",
				Type:        types.ParamNumber,
				Required:    false,
				Description: "Sampling temperature, 0 to 2.",
				Constraints: &types.Constraints{Min: floatPtr(0), Max: floatPtr(2)},
			},
			{
				Name:        "max_tokens",
				DisplayName: "Max Tokens",
				Type:        types.ParamNumber,
				Required:    false,
				Description: "Maximum completion tokens requested from the provider.",
				Constraints: &types.Constraints{Min: floatPtr(1)},
			},
			{
				Name:        "response_schema",
				DisplayName: "Response Schema",
				Type:        types.ParamObject,
				Required:    false,
				Description: "Optional JSON Schema subset (type, properties, required, enum, items, additionalProperties). When set, content must parse as JSON and satisfy the schema.",
			},
			{
				Name:        "budget",
				DisplayName: "Budget",
				Type:        types.ParamObject,
				Required:    false,
				Description: "Optional token and cost ceilings. Exceeding a ceiling fails the node with llm_budget_exceeded.",
				Fields: []types.ParamSpec{
					{Name: "max_tokens", DisplayName: "Max Total Tokens", Type: types.ParamNumber, Description: "Total prompt+completion token ceiling."},
					{Name: "max_cost_usd", DisplayName: "Max Cost (USD)", Type: types.ParamNumber, Description: "Estimated total cost ceiling in USD."},
					{Name: "input_cost_per_1k", DisplayName: "Input Cost / 1K", Type: types.ParamNumber, Description: "Prompt token price per 1000 tokens, in USD."},
					{Name: "output_cost_per_1k", DisplayName: "Output Cost / 1K", Type: types.ParamNumber, Description: "Completion token price per 1000 tokens, in USD."},
				},
			},
		},
		Groups: []types.GroupSpec{
			{Key: "request", DisplayName: "Request"},
			{Key: "advanced", DisplayName: "Advanced", Collapsed: true},
		},
		OneOf: []types.OneOfGroup{
			{Params: []string{"prompt", "messages"}, Mode: types.OneOfAtLeast},
		},
		Inputs:  []types.PortSpec{{Name: "main", DisplayName: "Main"}},
		Outputs: []types.PortSpec{{Name: "main", DisplayName: "Main"}, {Name: "error", DisplayName: "Error"}},
		Examples: []types.DescriptorExample{{
			Name:        "Summarize",
			Description: "Summarize upstream text with a structured JSON answer.",
			Params: map[string]any{
				"endpoint":   "https://api.openai.com/v1",
				"model":      "gpt-4o-mini",
				"credential": "openai",
				"prompt":     "Summarize the following text: $input.text",
			},
		}},
		Docs: "Calls an OpenAI-compatible `POST /chat/completions` endpoint. The endpoint may be a " +
			"base URL (`https://host/v1`) or the full `/chat/completions` URL. The credential must name " +
			"an entry in `input.Credentials`; the resolved value is only placed in the `Authorization: Bearer` " +
			"header and is never written to an error or output.\n\n" +
			"Egress is always guarded by `internal/netguard`: private, loopback, link-local and special-purpose " +
			"addresses are blocked by default, redirects are refused, and the validated address is the one dialed. " +
			"An embedder may supply an explicit allowlist via a node-level policy or `$runtime.vars.egress`.\n\n" +
			"When `response_schema` is set the assistant content must be JSON and satisfy the supported schema " +
			"subset. Invalid JSON or a schema mismatch fails permanently with `llm_schema_violation`.\n\n" +
			"When `budget` is set, a request whose `max_tokens` already exceeds `budget.max_tokens` is refused " +
			"before dispatch. Otherwise provider-reported usage is checked after the call; exceeding a token or " +
			"cost ceiling fails permanently with `llm_budget_exceeded`. The response cap is 1 MiB.",
		OutputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"content":       map[string]any{"type": "string", "description": "Assistant message content."},
				"json":          map[string]any{"description": "The parsed JSON value when response_schema is set."},
				"model":         map[string]any{"type": "string", "description": "Provider-reported model, falling back to the requested model."},
				"finish_reason": map[string]any{"type": "string", "description": "Provider finish reason, for example stop or length."},
				"usage": map[string]any{
					"type": "object",
					"properties": map[string]any{
						"prompt_tokens":      map[string]any{"type": "integer"},
						"completion_tokens":  map[string]any{"type": "integer"},
						"total_tokens":       map[string]any{"type": "integer"},
						"estimated_cost_usd": map[string]any{"type": "number", "description": "Estimated cost using budget.input_cost_per_1k and budget.output_cost_per_1k."},
					},
					"required":             []any{"prompt_tokens", "completion_tokens", "total_tokens", "estimated_cost_usd"},
					"additionalProperties": false,
				},
			},
			"required":             []any{"content", "model", "finish_reason", "usage"},
			"additionalProperties": false,
		},
	}
}

// Execute implements types.ActionHandler.
func (n *LLMNode) Execute(ctx context.Context, input *types.Input) (*types.Output, error) {
	ctx, cancel := applyInputTimeout(ctx, input)
	defer cancel()

	params := inputParams(input)
	endpoint := scalarString(params["endpoint"])
	if endpoint == "" {
		return nil, permanent("llm_endpoint_required", "endpoint parameter is required")
	}
	model := scalarString(params["model"])
	if model == "" {
		return nil, permanent("llm_model_required", "model parameter is required")
	}
	target, err := prepareURL(endpoint, "/chat/completions", "llm")
	if err != nil {
		return nil, err
	}

	messages, substantive, err := buildChatMessages(params)
	if err != nil {
		return nil, err
	}
	if !substantive {
		return nil, permanent("llm_prompt_required", "one of prompt or messages is required")
	}

	var temperature *float64
	if raw, ok := params["temperature"]; ok && raw != nil {
		value, ok := numberValue(raw)
		if !ok {
			return nil, permanent("llm_invalid_temperature", "temperature must be a number")
		}
		if value < 0 || value > 2 {
			return nil, permanent("llm_invalid_temperature", "temperature must be between 0 and 2")
		}
		temperature = &value
	}

	maxTokens := 0
	if raw, ok := params["max_tokens"]; ok && raw != nil {
		value, ok := intValue(raw)
		if !ok || value < 1 {
			return nil, permanent("llm_invalid_max_tokens", "max_tokens must be a positive integer")
		}
		maxTokens = value
	}

	budget, err := parseLLMBudget(params["budget"])
	if err != nil {
		return nil, err
	}
	if budget.maxTokens > 0 && maxTokens > budget.maxTokens {
		return nil, permanentDetails("llm_budget_exceeded",
			fmt.Sprintf("requested max_tokens %d exceeds budget.max_tokens %d", maxTokens, budget.maxTokens),
			map[string]any{"requested_max_tokens": maxTokens, "budget_max_tokens": budget.maxTokens})
	}

	schema, err := llmResponseSchema(params["response_schema"])
	if err != nil {
		return nil, err
	}

	credentialName := scalarString(params["credential"])
	apiKey, err := credentialToken(input, credentialName, "llm")
	if err != nil {
		return nil, err
	}
	if input != nil && credentialName != "" {
		if policy := input.CredentialPolicy(credentialName); policy != nil {
			if !policy.AllowsNodeType(n.NodeType()) {
				return nil, permanent("llm_credential_not_allowed",
					fmt.Sprintf("credential policy does not allow node type %q", n.NodeType()))
			}
			if err := policy.CheckURL(target); err != nil {
				return nil, permanent("llm_credential_host_not_allowed",
					fmt.Sprintf("credential policy does not allow host %q", target.Hostname()))
			}
		}
	}

	egress := resolveEgressPolicy(input, n.egress)
	if err := checkEgressURL(egress, target, "llm"); err != nil {
		return nil, err
	}

	requestBody := map[string]any{
		"model":    model,
		"messages": messages,
	}
	if temperature != nil {
		requestBody["temperature"] = *temperature
	}
	if maxTokens > 0 {
		requestBody["max_tokens"] = maxTokens
	}
	if schema != nil {
		requestBody["response_format"] = map[string]any{
			"type": "json_schema",
			"json_schema": map[string]any{
				"name":   "response",
				"strict": true,
				"schema": schema,
			},
		}
	}
	payload, err := json.Marshal(requestBody)
	if err != nil {
		return nil, permanent("llm_invalid_request", "could not encode the request body")
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(), bytes.NewReader(payload))
	if err != nil {
		return nil, permanent("llm_invalid_request", "could not create the HTTP request")
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	if apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}

	client := newGuardedClient(egress, "llm")
	resp, err := client.Do(req)
	if err != nil {
		return nil, classifyTransportError(err, target, apiKey, "llm")
	}
	defer func() { _ = resp.Body.Close() }()

	body, truncated, err := readCappedBody(resp.Body, MaxHTTPResponseBytes)
	if err != nil {
		return nil, transient("llm_read_response", "could not read the provider response")
	}
	if truncated {
		return nil, permanent("llm_response_too_large",
			fmt.Sprintf("provider response exceeds %d bytes", MaxHTTPResponseBytes))
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, llmStatusError(resp.StatusCode, body, apiKey)
	}

	var parsed llmChatResponse
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, permanent("llm_invalid_response", "provider response is not valid JSON")
	}
	if parsed.Error != nil {
		return nil, permanent("llm_provider_error", redactSecret(truncateForMessage(parsed.Error.Message, 512), apiKey))
	}
	if len(parsed.Choices) == 0 {
		return nil, permanent("llm_invalid_response", "provider response has no choices")
	}
	choice := parsed.Choices[0]
	content := extractMessageContent(choice.Message.Content)

	promptTokens, completionTokens, totalTokens := parsed.usage()
	if budget.maxTokens > 0 && totalTokens > budget.maxTokens {
		return nil, permanentDetails("llm_budget_exceeded",
			fmt.Sprintf("provider reported %d total tokens, exceeding budget.max_tokens %d", totalTokens, budget.maxTokens),
			map[string]any{
				"prompt_tokens":     promptTokens,
				"completion_tokens": completionTokens,
				"total_tokens":      totalTokens,
				"budget_max_tokens": budget.maxTokens,
			})
	}
	cost := budget.estimateCost(promptTokens, completionTokens)
	if budget.maxCostUSD > 0 && cost > budget.maxCostUSD {
		return nil, permanentDetails("llm_budget_exceeded",
			fmt.Sprintf("estimated cost $%.6f exceeds budget.max_cost_usd $%.6f", cost, budget.maxCostUSD),
			map[string]any{
				"estimated_cost_usd":  cost,
				"budget_max_cost_usd": budget.maxCostUSD,
			})
	}

	responseModel := parsed.Model
	if responseModel == "" {
		responseModel = model
	}
	result := map[string]any{
		"content":       redactSecret(content, apiKey),
		"model":         responseModel,
		"finish_reason": choice.FinishReason,
		"usage": map[string]any{
			"prompt_tokens":      promptTokens,
			"completion_tokens":  completionTokens,
			"total_tokens":       totalTokens,
			"estimated_cost_usd": cost,
		},
	}

	if schema != nil {
		var jsonValue any
		if err := json.Unmarshal([]byte(content), &jsonValue); err != nil {
			return nil, permanent("llm_schema_violation", "assistant content is not valid JSON")
		}
		if err := validateJSONSchema(schema, jsonValue, "$"); err != nil {
			return nil, permanentDetails("llm_schema_violation",
				redactSecret(err.Error(), apiKey),
				map[string]any{"path": redactSecret(err.path, apiKey)})
		}
		result["json"] = redactValue(jsonValue, apiKey)
	}

	return &types.Output{Data: result, Port: "main"}, nil
}

type llmChatResponse struct {
	Model   string `json:"model"`
	Choices []struct {
		Message struct {
			Content any `json:"content"`
		} `json:"message"`
		FinishReason string `json:"finish_reason"`
	} `json:"choices"`
	Usage struct {
		PromptTokens     int `json:"prompt_tokens"`
		CompletionTokens int `json:"completion_tokens"`
		TotalTokens      int `json:"total_tokens"`
	} `json:"usage"`
	Error *struct {
		Message string `json:"message"`
		Type    string `json:"type"`
	} `json:"error"`
}

func (r llmChatResponse) usage() (prompt, completion, total int) {
	prompt = r.Usage.PromptTokens
	completion = r.Usage.CompletionTokens
	total = r.Usage.TotalTokens
	if total == 0 {
		total = prompt + completion
	}
	return prompt, completion, total
}

func llmStatusError(status int, body []byte, secret string) error {
	snippet := redactSecret(truncateForMessage(strings.TrimSpace(string(body)), 512), secret)
	message := fmt.Sprintf("provider returned HTTP %d", status)
	if snippet != "" {
		message += ": " + snippet
	}
	switch {
	case status == http.StatusTooManyRequests:
		return transient("llm_rate_limited", message)
	case status == http.StatusRequestTimeout:
		return transient("llm_provider_timeout", message)
	case status >= 500:
		return transient("llm_provider_unavailable", message)
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		return permanent("llm_unauthorized", message)
	default:
		return permanent("llm_request_rejected", message)
	}
}

// buildChatMessages assembles the wire messages. substantive reports whether a
// caller supplied at least one message beyond the system prompt: a system
// prompt alone is not a conversation, and the param contract requires one of
// prompt or messages.
func buildChatMessages(params map[string]any) (messages []any, substantive bool, err error) {
	if systemPrompt := scalarString(params["system_prompt"]); systemPrompt != "" {
		messages = append(messages, map[string]any{"role": "system", "content": systemPrompt})
	}
	raw, ok := params["messages"]
	if ok && raw != nil {
		items, err := messageList(raw)
		if err != nil {
			return nil, false, err
		}
		if len(items) > 0 {
			substantive = true
		}
		messages = append(messages, items...)
	}
	if prompt := scalarString(params["prompt"]); prompt != "" {
		substantive = true
		messages = append(messages, map[string]any{"role": "user", "content": prompt})
	}
	return messages, substantive, nil
}

func messageList(raw any) ([]any, error) {
	switch v := raw.(type) {
	case []any:
		for _, item := range v {
			if _, ok := item.(map[string]any); !ok {
				return nil, permanent("llm_messages_invalid", "messages items must be objects")
			}
		}
		return v, nil
	case []map[string]any:
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = item
		}
		return out, nil
	default:
		return nil, permanent("llm_messages_invalid", "messages must be an array")
	}
}

func extractMessageContent(content any) string {
	switch v := content.(type) {
	case string:
		return v
	case []any:
		var builder strings.Builder
		for _, item := range v {
			switch part := item.(type) {
			case string:
				builder.WriteString(part)
			case map[string]any:
				if text, ok := part["text"].(string); ok {
					builder.WriteString(text)
				}
			}
		}
		return builder.String()
	case map[string]any:
		if text, ok := v["text"].(string); ok {
			return text
		}
		return ""
	default:
		return ""
	}
}

func llmResponseSchema(raw any) (map[string]any, error) {
	if raw == nil {
		return nil, nil
	}
	schema, ok := raw.(map[string]any)
	if !ok {
		return nil, permanent("llm_invalid_schema", "response_schema must be an object")
	}
	if len(schema) == 0 {
		return nil, nil
	}
	return schema, nil
}

type llmBudget struct {
	maxTokens       int
	maxCostUSD      float64
	inputCostPer1K  float64
	outputCostPer1K float64
}

func parseLLMBudget(raw any) (llmBudget, error) {
	if raw == nil {
		return llmBudget{}, nil
	}
	obj, ok := raw.(map[string]any)
	if !ok {
		return llmBudget{}, permanent("llm_invalid_budget", "budget must be an object")
	}
	var budget llmBudget
	if value, ok := obj["max_tokens"]; ok && value != nil {
		n, ok := intValue(value)
		if !ok || n < 0 {
			return llmBudget{}, permanent("llm_invalid_budget", "budget.max_tokens must be a non-negative integer")
		}
		budget.maxTokens = n
	}
	for key, target := range map[string]*float64{
		"max_cost_usd":       &budget.maxCostUSD,
		"input_cost_per_1k":  &budget.inputCostPer1K,
		"output_cost_per_1k": &budget.outputCostPer1K,
	} {
		value, ok := obj[key]
		if !ok || value == nil {
			continue
		}
		n, ok := numberValue(value)
		if !ok || n < 0 {
			return llmBudget{}, permanent("llm_invalid_budget", "budget costs must be non-negative numbers")
		}
		*target = n
	}
	return budget, nil
}

func (b llmBudget) estimateCost(promptTokens, completionTokens int) float64 {
	cost := float64(promptTokens)/1000*b.inputCostPer1K +
		float64(completionTokens)/1000*b.outputCostPer1K
	if math.IsNaN(cost) || math.IsInf(cost, 0) {
		return 0
	}
	return cost
}

func floatPtr(value float64) *float64 { return &value }
