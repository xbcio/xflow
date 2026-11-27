package graph

import (
	"encoding/json"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/xbcio/xflow/types"
)

func limitTestDef(nodeCount int) *types.WorkflowDef {
	nodes := make([]types.NodeDef, nodeCount)
	for i := range nodes {
		nodes[i] = types.NodeDef{Name: "n" + strconv.Itoa(i), Type: "xflow.function"}
	}
	return &types.WorkflowDef{Name: "limit-test", Version: "v1", Nodes: nodes}
}

func TestCompileLimitsRejectNodeCountBeforeExpansion(t *testing.T) {
	def := limitTestDef(DefaultMaxCompileNodes + 1)
	_, err := CompileWithOptions(def, CompileOptions{Limits: &CompileLimits{}})
	if err == nil {
		t.Fatal("a definition over the node ceiling compiled")
	}
	if !strings.Contains(err.Error(), "node ceiling") {
		t.Fatalf("error = %v, want a node-ceiling error", err)
	}
}

func TestCompileLimitsCountBodyNodes(t *testing.T) {
	members := make([]types.NodeDef, 120)
	for i := range members {
		members[i] = types.NodeDef{Name: "m" + strconv.Itoa(i), Type: "xflow.function"}
	}
	body := types.NodeDef{
		Type:       subgraphNodeType,
		Parameters: map[string]any{"nodes": members},
	}
	def := limitTestDef(1)
	def.Nodes[0] = types.NodeDef{
		Name:       "map",
		Type:       "xflow.map",
		Parameters: map[string]any{"body": body},
	}
	// 1 top-level + 120 body members is under 200; add enough top-level nodes
	// to push the total over the ceiling and prove the body is counted.
	def.Nodes = append(def.Nodes, limitTestDef(DefaultMaxCompileNodes-20).Nodes...)
	for i := 1; i < len(def.Nodes); i++ {
		def.Nodes[i].Name = "top" + strconv.Itoa(i)
	}
	_, err := CompileWithOptions(def, CompileOptions{Limits: &CompileLimits{}})
	if err == nil {
		t.Fatal("body members were not counted toward the node ceiling")
	}
	if !strings.Contains(err.Error(), "node ceiling") {
		t.Fatalf("error = %v, want a node-ceiling error", err)
	}
}

func TestCompileLimitsRejectEdgeCount(t *testing.T) {
	def := limitTestDef(2)
	targets := make([]types.Connection, DefaultMaxCompileEdges+1)
	for i := range targets {
		targets[i] = types.Connection{Node: "n1", Input: "in"}
	}
	def.Connections = types.Connections{
		"n0": {"out": types.PortConnections{Targets: targets}},
	}
	_, err := CompileWithOptions(def, CompileOptions{Limits: &CompileLimits{}})
	if err == nil {
		t.Fatal("a definition over the edge ceiling compiled")
	}
	if !strings.Contains(err.Error(), "edge ceiling") {
		t.Fatalf("error = %v, want an edge-ceiling error", err)
	}
}

func TestCompileLimitsRejectExpandedBytes(t *testing.T) {
	def := limitTestDef(1)
	def.Nodes[0].Parameters = map[string]any{
		"expression": strings.Repeat("x", 2048),
	}
	_, err := CompileWithOptions(def, CompileOptions{Limits: &CompileLimits{MaxExpandedBytes: 512}})
	if err == nil {
		t.Fatal("a definition over the expanded-byte ceiling compiled")
	}
	if !strings.Contains(err.Error(), "byte ceiling") {
		t.Fatalf("error = %v, want a byte-ceiling error", err)
	}
}

func TestCompileLimitsRejectUnboundedAndOversizedNodeTimeouts(t *testing.T) {
	limits := &CompileLimits{}
	def := limitTestDef(1)
	def.Nodes[0].Timeout = -1
	if _, err := CompileWithOptions(def, CompileOptions{Limits: limits}); err == nil {
		t.Fatal("an unlimited (-1) node timeout compiled under limits")
	}
	def.Nodes[0].Timeout = MaxNodeTimeoutCeiling + time.Second
	if _, err := CompileWithOptions(def, CompileOptions{Limits: limits}); err == nil {
		t.Fatal("a node timeout over the ceiling compiled")
	}
}

func TestCompileLimitsAreInactiveByDefault(t *testing.T) {
	def := limitTestDef(1)
	def.Nodes[0].Timeout = MaxNodeTimeoutCeiling + time.Minute
	if _, err := Compile(def); err != nil {
		t.Fatalf("a non-AgentSafe compile without Limits was gated: %v", err)
	}
}

func TestCompileLimitsRejectScriptAndHTTPSettings(t *testing.T) {
	limits := &CompileLimits{}
	script := &types.WorkflowDef{Name: "s", Version: "v1", Nodes: []types.NodeDef{{
		Name: "script", Type: "xflow.script", Parameters: map[string]any{"timeout": "90s"},
	}}}
	if _, err := CompileWithOptions(script, CompileOptions{Limits: limits}); err == nil {
		t.Fatal("a script timeout over the ceiling compiled")
	}

	httpDef := &types.WorkflowDef{Name: "h", Version: "v1", Nodes: []types.NodeDef{{
		Name: "http", Type: "xflow.http",
		Parameters: map[string]any{"options": map[string]any{"max_response_bytes": int64(MaxHTTPResponseBytesLimit + 1)}},
	}}}
	if _, err := CompileWithOptions(httpDef, CompileOptions{Limits: limits}); err == nil {
		t.Fatal("an http max_response_bytes over the ceiling compiled")
	}

	webhook := &types.WorkflowDef{Name: "w", Version: "v1", Nodes: []types.NodeDef{{
		Name: "hook", Type: "xflow.trigger.webhook",
		Parameters: map[string]any{"max_body_bytes": int64(MaxWebhookBodyBytesLimit + 1)},
	}}}
	if _, err := CompileWithOptions(webhook, CompileOptions{Limits: limits}); err == nil {
		t.Fatal("a webhook max_body_bytes over the ceiling compiled")
	}

	mapDef := &types.WorkflowDef{Name: "m", Version: "v1", Nodes: []types.NodeDef{{
		Name: "map", Type: "xflow.map",
		Parameters: map[string]any{"expression": "1", "body_concurrency": int64(MaxMapBodyConcurrency + 1)},
	}}}
	if _, err := CompileWithOptions(mapDef, CompileOptions{Limits: limits}); err == nil {
		t.Fatal("an xflow.map body_concurrency over the ceiling compiled")
	}
}

func TestCompileLimitsRejectAutoDepthCeiling(t *testing.T) {
	def := limitTestDef(1)
	def.Options = &types.WorkflowOptions{MaxAutoDepth: MaxAutoDepthCeiling + 1}
	if _, err := CompileWithOptions(def, CompileOptions{Limits: &CompileLimits{}}); err == nil {
		t.Fatal("max_auto_depth over the ceiling compiled")
	}
}

func TestAgentSafeAppliesDefaultExecutionTimeout(t *testing.T) {
	g, err := CompileWithOptions(limitTestDef(1), CompileOptions{AgentSafe: true})
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	if got := g.Timeout(); got != DefaultAgentExecutionTTL {
		t.Fatalf("AgentSafe timeout = %v, want the %v default", got, DefaultAgentExecutionTTL)
	}
	if g.Limits() == nil {
		t.Fatal("AgentSafe graph carries no limits")
	}
}

func TestCompileLimitsRoundTripThroughSnapshot(t *testing.T) {
	g, err := CompileWithOptions(limitTestDef(1), CompileOptions{Limits: &CompileLimits{MaxTotalNodes: 123}})
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	data, err := json.Marshal(g)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded Graph
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded.Limits() == nil || decoded.Limits().MaxTotalNodes != 123 {
		t.Fatalf("decoded limits = %+v, want MaxTotalNodes 123", decoded.Limits())
	}
}

func TestEffectiveLimitsClampExplicitMaxima(t *testing.T) {
	l, active := effectiveCompileLimits(CompileOptions{Limits: &CompileLimits{
		MaxAutoDepth:        MaxAutoDepthCeiling + 1000,
		MaxNodeTimeout:      24 * time.Hour,
		MaxMapItems:         1_000_000,
		MaxExecutionTimeout: 1000 * time.Hour,
	}})
	if !active {
		t.Fatal("explicit limits were ignored")
	}
	if l.MaxAutoDepth != MaxAutoDepthCeiling {
		t.Fatalf("MaxAutoDepth = %d, want the hard ceiling %d", l.MaxAutoDepth, MaxAutoDepthCeiling)
	}
	if l.MaxNodeTimeout != MaxNodeTimeoutCeiling {
		t.Fatalf("MaxNodeTimeout = %v, want the hard ceiling %v", l.MaxNodeTimeout, MaxNodeTimeoutCeiling)
	}
	if l.MaxMapItems != MaxMapItemsLimit {
		t.Fatalf("MaxMapItems = %d, want the hard ceiling %d", l.MaxMapItems, MaxMapItemsLimit)
	}
	if l.MaxExecutionTimeout != MaxExecutionTimeout {
		t.Fatalf("MaxExecutionTimeout = %v, want the hard ceiling %v", l.MaxExecutionTimeout, MaxExecutionTimeout)
	}
}
