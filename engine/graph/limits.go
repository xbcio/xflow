package graph

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/xbcio/xflow/types"
)

// Compile-time resource ceilings. These are the values the conservative
// AgentSafe profile applies; an explicit CompileOptions.Limits may lower any of
// them (and a higher value is itself clamped by the hard maxima below in
// validateCompileLimits).
const (
	DefaultMaxCompileNodes    = 200
	DefaultMaxCompileEdges    = 500
	DefaultMaxExpandedBytes   = int64(4 << 20) // 4 MiB
	MaxAutoDepthCeiling       = 500
	MaxNodeTimeoutCeiling     = 30 * time.Minute
	MaxScriptTimeoutCeiling   = 60 * time.Second
	MaxHTTPResponseBytesLimit = int64(10 << 20) // 10 MiB
	MaxWebhookBodyBytesLimit  = int64(4 << 20)  // 4 MiB
	MaxMapItemsLimit          = 1000
	MaxMapBodyConcurrency     = 8
	MaxDescendantExecutions   = 5000
	DefaultAgentExecutionTTL  = time.Hour
	MaxExecutionTimeout       = 24 * time.Hour
)

// CompileLimits are the server-enforced resource ceilings applied to one
// compilation. A zero field means "use the default for that field", so an
// explicit limits struct only has to name what it wants to lower.
//
// The limits are enforced BEFORE ExpandNodeTemplates and sub-graph body
// projection, so a definition cannot make the compiler allocate the very
// expansion the ceiling exists to bound. A graph records the limits that
// compiled it (Graph.Limits), which is what lets the engine apply the runtime
// half of the same contract (map fan-out, descendant executions) without the
// DSL being able to opt out.
type CompileLimits struct {
	MaxTotalNodes           int           `json:"max_total_nodes,omitempty"`
	MaxTotalEdges           int           `json:"max_total_edges,omitempty"`
	MaxExpandedBytes        int64         `json:"max_expanded_bytes,omitempty"`
	MaxAutoDepth            int           `json:"max_auto_depth,omitempty"`
	MaxNodeTimeout          time.Duration `json:"max_node_timeout,omitempty"`
	MaxScriptTimeout        time.Duration `json:"max_script_timeout,omitempty"`
	MaxHTTPResponseBytes    int64         `json:"max_http_response_bytes,omitempty"`
	MaxWebhookBodyBytes     int64         `json:"max_webhook_body_bytes,omitempty"`
	MaxMapItems             int           `json:"max_map_items,omitempty"`
	MaxMapBodyConcurrency   int           `json:"max_map_body_concurrency,omitempty"`
	MaxDescendantExecutions int           `json:"max_descendant_executions,omitempty"`
	// DefaultExecutionTimeout is applied to a definition that declares no
	// settings.timeout. It exists for the AgentSafe profile, where an omitted
	// budget must not mean "unbounded". Explicit limits can set it to zero to
	// leave the DSL's omission alone.
	DefaultExecutionTimeout time.Duration `json:"default_execution_timeout,omitempty"`
	MaxExecutionTimeout     time.Duration `json:"max_execution_timeout,omitempty"`
}

// DefaultCompileLimits returns the conservative profile AgentSafe applies.
func DefaultCompileLimits() CompileLimits {
	return CompileLimits{
		MaxTotalNodes:           DefaultMaxCompileNodes,
		MaxTotalEdges:           DefaultMaxCompileEdges,
		MaxExpandedBytes:        DefaultMaxExpandedBytes,
		MaxAutoDepth:            MaxAutoDepthCeiling,
		MaxNodeTimeout:          MaxNodeTimeoutCeiling,
		MaxScriptTimeout:        MaxScriptTimeoutCeiling,
		MaxHTTPResponseBytes:    MaxHTTPResponseBytesLimit,
		MaxWebhookBodyBytes:     MaxWebhookBodyBytesLimit,
		MaxMapItems:             MaxMapItemsLimit,
		MaxMapBodyConcurrency:   MaxMapBodyConcurrency,
		MaxDescendantExecutions: MaxDescendantExecutions,
		DefaultExecutionTimeout: DefaultAgentExecutionTTL,
		MaxExecutionTimeout:     MaxExecutionTimeout,
	}
}

// withDefaults fills every zero field with its default. The receiver is not
// mutated.
func (l CompileLimits) withDefaults() CompileLimits {
	def := DefaultCompileLimits()
	if l.MaxTotalNodes <= 0 {
		l.MaxTotalNodes = def.MaxTotalNodes
	}
	if l.MaxTotalEdges <= 0 {
		l.MaxTotalEdges = def.MaxTotalEdges
	}
	if l.MaxExpandedBytes <= 0 {
		l.MaxExpandedBytes = def.MaxExpandedBytes
	}
	if l.MaxAutoDepth <= 0 {
		l.MaxAutoDepth = def.MaxAutoDepth
	}
	if l.MaxNodeTimeout <= 0 {
		l.MaxNodeTimeout = def.MaxNodeTimeout
	}
	if l.MaxScriptTimeout <= 0 {
		l.MaxScriptTimeout = def.MaxScriptTimeout
	}
	if l.MaxHTTPResponseBytes <= 0 {
		l.MaxHTTPResponseBytes = def.MaxHTTPResponseBytes
	}
	if l.MaxWebhookBodyBytes <= 0 {
		l.MaxWebhookBodyBytes = def.MaxWebhookBodyBytes
	}
	if l.MaxMapItems <= 0 {
		l.MaxMapItems = def.MaxMapItems
	}
	if l.MaxMapBodyConcurrency <= 0 {
		l.MaxMapBodyConcurrency = def.MaxMapBodyConcurrency
	}
	if l.MaxDescendantExecutions <= 0 {
		l.MaxDescendantExecutions = def.MaxDescendantExecutions
	}
	if l.MaxExecutionTimeout <= 0 {
		l.MaxExecutionTimeout = def.MaxExecutionTimeout
	}
	return l
}

// effectiveCompileLimits returns the limits that apply to one compilation. The
// zero-value CompileOptions keeps its historical behaviour: no ceilings unless
// an explicit Limits block is supplied or AgentSafe is active (explicitly or
// through the process-wide netguard preset).
func effectiveCompileLimits(options CompileOptions) (*CompileLimits, bool) {
	if options.Limits != nil {
		l := options.Limits.withDefaults()
		l.clampToHardMaxima()
		return &l, true
	}
	policy, active := effectiveNodeTypePolicy(options)
	if !active || !policy.AgentSafe {
		return nil, false
	}
	l := DefaultCompileLimits()
	return &l, true
}

// clampToHardMaxima keeps an explicit Limits block from raising a ceiling the
// process treats as absolute. A DSL author never reaches this function; it
// bounds operator configuration, not workflow content.
func (l *CompileLimits) clampToHardMaxima() {
	if l.MaxAutoDepth > MaxAutoDepthCeiling {
		l.MaxAutoDepth = MaxAutoDepthCeiling
	}
	if l.MaxNodeTimeout > MaxNodeTimeoutCeiling {
		l.MaxNodeTimeout = MaxNodeTimeoutCeiling
	}
	if l.MaxScriptTimeout > MaxScriptTimeoutCeiling {
		l.MaxScriptTimeout = MaxScriptTimeoutCeiling
	}
	if l.MaxHTTPResponseBytes > MaxHTTPResponseBytesLimit {
		l.MaxHTTPResponseBytes = MaxHTTPResponseBytesLimit
	}
	if l.MaxWebhookBodyBytes > MaxWebhookBodyBytesLimit {
		l.MaxWebhookBodyBytes = MaxWebhookBodyBytesLimit
	}
	if l.MaxMapItems > MaxMapItemsLimit {
		l.MaxMapItems = MaxMapItemsLimit
	}
	if l.MaxMapBodyConcurrency > MaxMapBodyConcurrency {
		l.MaxMapBodyConcurrency = MaxMapBodyConcurrency
	}
	if l.MaxExecutionTimeout > MaxExecutionTimeout {
		l.MaxExecutionTimeout = MaxExecutionTimeout
	}
}

// Limits returns the ceilings the graph was compiled under, or nil when the
// compilation ran with none. The engine reads this to enforce the runtime half
// of the same contract; the DSL cannot raise them because they are not read
// from node parameters.
func (g *Graph) Limits() *CompileLimits {
	if g == nil {
		return nil
	}
	return g.limits
}

// defStats is the pre-expansion accounting the budget checks use.
type defStats struct {
	nodes int
	edges int
}

// measureDefinition counts nodes and edges for def, including every sub-graph
// body recursively. Depth is bounded because an untrusted definition could
// carry bodies nested arbitrarily deeply, and the budget check must terminate
// before validation gets a chance to reject the shape.
func measureDefinition(def *types.WorkflowDef, depth int) defStats {
	if def == nil || depth > 8 {
		return defStats{}
	}
	stats := defStats{nodes: len(def.Nodes)}
	for _, ports := range def.Connections {
		for _, pc := range ports {
			stats.edges += len(pc.Targets)
		}
	}
	stats.edges += len(def.DependencyEdges)
	for _, nd := range def.Nodes {
		if !declaresSubgraphBody(nd.Parameters) {
			continue
		}
		body, err := decodeSubgraphBody(nd.Parameters["body"])
		if err != nil {
			continue
		}
		members, conns, err := decodeSubgraphMembers(body.Parameters)
		if err != nil {
			continue
		}
		bodyStats := defStats{nodes: len(members)}
		for _, ports := range conns {
			for _, pc := range ports {
				bodyStats.edges += len(pc.Targets)
			}
		}
		for _, member := range members {
			if member.Type == subgraphNodeType || !declaresSubgraphBody(member.Parameters) {
				continue
			}
			nested, err := decodeSubgraphBody(member.Parameters["body"])
			if err != nil {
				continue
			}
			nestedMembers, nestedConns, err := decodeSubgraphMembers(nested.Parameters)
			if err != nil {
				continue
			}
			bodyStats.nodes += len(nestedMembers)
			for _, ports := range nestedConns {
				for _, pc := range ports {
					bodyStats.edges += len(pc.Targets)
				}
			}
		}
		stats.nodes += bodyStats.nodes
		stats.edges += bodyStats.edges
	}
	return stats
}

// enforceDefinitionBudget applies the node/edge/byte ceilings and the
// per-node type ceilings to def. It is called before and after template
// expansion: before so the allocation the expansion would perform is bounded,
// after so a template cannot smuggle a larger parameter block past the first
// check.
func enforceDefinitionBudget(def *types.WorkflowDef, limits *CompileLimits, stage string) error {
	if def == nil || limits == nil {
		return nil
	}
	stats := measureDefinition(def, 0)
	if limits.MaxTotalNodes > 0 && stats.nodes > limits.MaxTotalNodes {
		return fmt.Errorf("compile limit (%s): definition expands to %d nodes, exceeding the %d-node ceiling",
			stage, stats.nodes, limits.MaxTotalNodes)
	}
	if limits.MaxTotalEdges > 0 && stats.edges > limits.MaxTotalEdges {
		return fmt.Errorf("compile limit (%s): definition contains %d edges, exceeding the %d-edge ceiling",
			stage, stats.edges, limits.MaxTotalEdges)
	}
	if limits.MaxExpandedBytes > 0 {
		raw, err := json.Marshal(def)
		if err != nil {
			return fmt.Errorf("compile limit (%s): encode definition: %w", stage, err)
		}
		if int64(len(raw)) > limits.MaxExpandedBytes {
			return fmt.Errorf("compile limit (%s): expanded definition is %d bytes, exceeding the %d-byte ceiling",
				stage, len(raw), limits.MaxExpandedBytes)
		}
	}
	if def.Options != nil {
		if limits.MaxAutoDepth > 0 && def.Options.MaxAutoDepth > limits.MaxAutoDepth {
			return fmt.Errorf("compile limit: options.max_auto_depth %d exceeds the ceiling %d",
				def.Options.MaxAutoDepth, limits.MaxAutoDepth)
		}
	}
	if def.Settings != nil {
		if limits.MaxExecutionTimeout > 0 && def.Settings.Timeout > limits.MaxExecutionTimeout {
			return fmt.Errorf("compile limit: settings.timeout %s exceeds the ceiling %s",
				def.Settings.Timeout, limits.MaxExecutionTimeout)
		}
	}
	return enforceNodeLimits(def.Nodes, limits, 0)
}

// enforceNodeLimits walks every node (including body members) and applies the
// per-node ceilings that are decidable from parameters alone.
func enforceNodeLimits(nodes []types.NodeDef, limits *CompileLimits, depth int) error {
	if depth > 8 {
		return nil
	}
	for _, nd := range nodes {
		if nd.Timeout < 0 {
			return fmt.Errorf("node %q: an unlimited (-1) node timeout is forbidden when compile limits are active", nd.Name)
		}
		if limits.MaxNodeTimeout > 0 && nd.Timeout > limits.MaxNodeTimeout {
			return fmt.Errorf("node %q: timeout %s exceeds the ceiling %s", nd.Name, nd.Timeout, limits.MaxNodeTimeout)
		}
		switch nd.Type {
		case "xflow.script":
			if limits.MaxScriptTimeout > 0 {
				if d, ok := paramDuration(nd.Parameters["timeout"]); ok && d > limits.MaxScriptTimeout {
					return fmt.Errorf("node %q: script timeout %s exceeds the ceiling %s", nd.Name, d, limits.MaxScriptTimeout)
				}
			}
		case "xflow.http":
			if limits.MaxHTTPResponseBytes > 0 {
				if options, ok := nd.Parameters["options"].(map[string]any); ok {
					if n, ok := paramInt64(options["max_response_bytes"]); ok && n > limits.MaxHTTPResponseBytes {
						return fmt.Errorf("node %q: options.max_response_bytes %d exceeds the ceiling %d",
							nd.Name, n, limits.MaxHTTPResponseBytes)
					}
				}
			}
		case "xflow.trigger.webhook":
			if limits.MaxWebhookBodyBytes > 0 {
				if n, ok := paramInt64(nd.Parameters["max_body_bytes"]); ok && n > limits.MaxWebhookBodyBytes {
					return fmt.Errorf("node %q: max_body_bytes %d exceeds the ceiling %d",
						nd.Name, n, limits.MaxWebhookBodyBytes)
				}
			}
		case "xflow.map":
			if limits.MaxMapBodyConcurrency > 0 {
				if n, ok := paramInt64(nd.Parameters["body_concurrency"]); ok && n > int64(limits.MaxMapBodyConcurrency) {
					return fmt.Errorf("node %q: body_concurrency %d exceeds the ceiling %d",
						nd.Name, n, limits.MaxMapBodyConcurrency)
				}
			}
			if limits.MaxMapItems > 0 {
				if items, ok := nd.Parameters["items"].([]any); ok && len(items) > limits.MaxMapItems {
					return fmt.Errorf("node %q: map item array has %d items, exceeding the ceiling %d",
						nd.Name, len(items), limits.MaxMapItems)
				}
			}
		}
		if !declaresSubgraphBody(nd.Parameters) {
			continue
		}
		body, err := decodeSubgraphBody(nd.Parameters["body"])
		if err != nil {
			continue
		}
		members, _, err := decodeSubgraphMembers(body.Parameters)
		if err != nil {
			continue
		}
		if err := enforceNodeLimits(members, limits, depth+1); err != nil {
			return err
		}
	}
	return nil
}

// paramInt64 coerces a parameter that may be an int, int64, float64 or numeric
// string, the shapes a definition takes before and after a JSON round-trip.
func paramInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case int:
		return int64(n), true
	case int32:
		return int64(n), true
	case int64:
		return n, true
	case float64:
		return int64(n), true
	case float32:
		return int64(n), true
	case json.Number:
		i, err := n.Int64()
		return i, err == nil
	case string:
		var parsed int64
		if _, err := fmt.Sscanf(strings.TrimSpace(n), "%d", &parsed); err == nil {
			return parsed, true
		}
	}
	return 0, false
}

// paramDuration parses the two duration shapes a script node accepts: a number
// of seconds or a Go duration string.
func paramDuration(v any) (time.Duration, bool) {
	switch d := v.(type) {
	case string:
		parsed, err := time.ParseDuration(strings.TrimSpace(d))
		if err != nil {
			return 0, false
		}
		return parsed, true
	}
	if n, ok := paramInt64(v); ok {
		return time.Duration(n) * time.Second, true
	}
	return 0, false
}
