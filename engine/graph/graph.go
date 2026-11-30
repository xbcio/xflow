package graph

import (
	"time"

	"github.com/xbcio/xflow/types"
)

// DefaultMaxAutoDepth is used for cyclic workflows when max_auto_depth is not
// set or is non-positive.
const DefaultMaxAutoDepth = 100

// Graph is the immutable compiled representation of a workflow definition.
// It is built once via Compile and shared across concurrent executions.
// All fields are private; use the accessor methods for read-only access.
type Graph struct {
	name string
	// graphHash identifies the exact compiled graph snapshot.
	graphHash string
	// workflowVersion is the WorkflowDef version captured at compilation.
	workflowVersion string
	// compilerVersion identifies the graph compiler format used to create this snapshot.
	compilerVersion string
	nodes           []NodeMeta
	index           map[string]int // node name → slice index
	// entryIndexes contains explicit execution entry nodes such as xflow.start
	// and trigger nodes.
	entryIndexes map[string]int
	outEdges     [][]Edge
	inEdges      [][]Edge
	inDegree     []int
	vars         map[string]any
	config       map[string]any
	// allowCycles switches the compiled graph from DAG scheduling to cyclic
	// active-port scheduling. False preserves DAG in-degree behavior.
	allowCycles bool
	// startIdx is the index of the required xflow.start node in cyclic mode.
	startIdx int
	// maxAutoDepth limits one uninterrupted automatic scheduling chain.
	maxAutoDepth int

	// faf opts a workflow into true zero-persistence fire-and-forget execution.
	faf bool

	// transient opts a single workflow into fire-and-forget execution mode.
	// When true, executions of this workflow skip SQL audit and use TTL-bounded
	// Redis state, regardless of the engine-wide transient setting.
	transient              bool
	transientTTL           time.Duration
	transientCompletionTTL time.Duration

	// pinDataMode is the normalized settings.pin_data_mode ("test_only" or
	// "always") of a graph that has at least one NodeMeta.PinOutput, and empty
	// for every other graph -- which keeps it out of the hash payload and the
	// snapshot of every graph without pins.
	pinDataMode string

	// timezone is the validated settings.timezone (IANA name), or empty when
	// the workflow declares none. Triggers that evaluate wall-clock schedules
	// (xflow.trigger.cron) fall back to it when their own timezone is unset.
	timezone string
	// concurrency is the normalized settings.concurrency block. Nil for a graph
	// that sets no limit, which keeps it out of the hash payload and the
	// snapshot of every unlimited graph. It is resolved at compile time so the
	// admission path never re-validates a mode string, and it is keyed by
	// namespace+workflow NAME rather than version (see ConcurrencyKey), so a
	// version bump does not orphan the slots its predecessor's executions hold.
	concurrency *types.ConcurrencySettings
	// timeout is the validated settings.timeout: the whole-execution budget
	// counted from admission. Zero means no budget, which keeps it out of the
	// hash payload and the snapshot of every graph that sets none.
	timeout time.Duration

	// hasDisabled reports whether any node carries NodeMeta.Disabled. It is a
	// derived cache -- true iff at least one node has the flag -- and is
	// deliberately neither serialized nor hashed: NodeMeta.Disabled already
	// travels inside Nodes and already moves the hash for the graphs that use
	// it, so a second copy could only ever disagree with it. UnmarshalJSON
	// re-derives the cache from the decoded nodes, the same way supplyIndexes
	// is re-derived from node kinds.
	hasDisabled bool

	// Two-layer IR: durable scheduling topology (P0-2). When no groups are
	// defined the unit graph mirrors the node graph 1:1.
	groups       []GroupMeta
	units        []UnitMeta
	unitOutEdges [][]UnitEdge
	unitInEdges  [][]UnitEdge
	unitInDegree []int
	nodeUnit     []int // nodeIdx → unitIdx mapping

	// warnings holds non-fatal compile diagnostics. It is deliberately NOT part of
	// MarshalJSON: a warning is a property of one compilation, not of the graph, and
	// putting it on the wire would shift every persisted graph's hash.
	warnings []string

	// supplyIndexes maps a supply node's name to its index in g.nodes. Supply
	// nodes live in the node layer only — never in g.units.
	supplyIndexes map[string]int
	// supplyRefs maps a consumer node index to the sorted names of the supply
	// nodes it declares a dependency on. Absent key means no dependency. This
	// one is genuinely graph-level: it comes from WorkflowDef.DependencyEdges
	// and describes a relation BETWEEN nodes, not a property of any one of
	// them. Contrast NodeMeta.Body, which is a node's own compiled artifact.
	supplyRefs map[int][]string

	// nodesRefs maps a node index to the sorted, deduplicated names of other
	// nodes it references via $nodes['name'] in its parameters. Unlike
	// supplyRefs (which comes from explicitly declared DependencyEdges),
	// nodesRefs is DERIVED from parameter text during compilation. It must
	// still be persisted on the graph and enter the hash because buildInput
	// (in another process / another load) uses it to prefetch $nodes outputs,
	// and re-extracting from parameters would be maintaining a second
	// implementation of the extraction logic.
	nodesRefs map[int][]string

	// params is the workflow's top-level params schema (WorkflowDef.Params),
	// enforced at Submit/Invoke by ApplyParams. It travels in the snapshot so
	// a decoded graph enforces the same schema, but stays out of the hash
	// payload so graphs without params keep their existing hash.
	params map[string]types.ParamDef

	// expandedDef is the definition Compile actually compiled: the caller's
	// def after node_templates expansion. Like warnings it belongs to one
	// compilation, so it is neither serialized nor hashed.
	expandedDef *types.WorkflowDef

	// limits records the resource ceilings this graph was compiled under, or
	// nil when the compilation ran unbounded. It travels with the graph so a
	// replica that decodes the snapshot enforces the same runtime ceilings.
	// Nil is omitted from the wire format and the hash, keeping every
	// pre-existing graph byte-identical.
	limits *CompileLimits
}

// BodyAt returns the projected body package for the node at nodeIdx, or nil
// when that node declares no body.
func (g *Graph) BodyAt(nodeIdx int) *NodeBodyPackage {
	if nodeIdx < 0 || nodeIdx >= len(g.nodes) {
		return nil
	}
	return g.nodes[nodeIdx].Body
}

// Name returns the workflow name.
func (g *Graph) Name() string { return g.name }

// Hash returns the compiled graph snapshot hash (e.g. "sha256:...").
func (g *Graph) Hash() string { return g.graphHash }

// WorkflowVersion returns the WorkflowDef version captured at compilation.
func (g *Graph) WorkflowVersion() string { return g.workflowVersion }

// CompilerVersion returns the graph compiler format identifier.
func (g *Graph) CompilerVersion() string { return g.compilerVersion }

// NodeCount returns the number of nodes in the graph.
func (g *Graph) NodeCount() int { return len(g.nodes) }

// NodeName returns the name of the node at position i without copying the rest
// of the node's mutable fields. It is the hot-path accessor for code that only
// needs the (immutable, string) name — e.g. resolving upstream node names in
// fan-in scheduling — so it pays no defensive-copy cost.
func (g *Graph) NodeName(i int) string { return g.nodes[i].Name }

// NodeAt returns a defensive deep copy of the NodeMeta at position i. Every
// mutable reference field (Parameters, PortOuts, RunnerSelector, Retry, Output) is
// recursively cloned so the caller cannot mutate the Graph's internal state
// through the returned value. Callers that only need the node name should use
// NodeName to avoid the copy.
func (g *Graph) NodeAt(i int) NodeMeta {
	n := g.nodes[i] // struct value copy; strings and value fields are isolated
	n.Parameters = cloneStringAnyMap(n.Parameters)
	n.PortOuts = cloneStringSlice(n.PortOuts)
	n.RunnerSelector = cloneRunnerSelector(n.RunnerSelector)
	n.Retry = cloneRetry(n.Retry)
	n.Output = cloneNodeOutputPolicy(n.Output)
	n.PinOutput = cloneStringAnyMap(n.PinOutput)
	n.SubWorkflow = cloneSubWorkflowBinding(n.SubWorkflow)
	return n
}

// NodeIndex looks up a node by name and returns its slice index.
func (g *Graph) NodeIndex(name string) (int, bool) {
	idx, ok := g.index[name]
	return idx, ok
}

// EntryIndex looks up an entry node by name and returns its slice index.
func (g *Graph) EntryIndex(name string) (int, bool) {
	idx, ok := g.entryIndexes[name]
	return idx, ok
}

// NodeOutEdges returns a defensive copy of the outgoing edges for nodeIdx.
func (g *Graph) NodeOutEdges(nodeIdx int) []Edge {
	src := g.outEdges[nodeIdx]
	out := make([]Edge, len(src))
	copy(out, src)
	return out
}

// NodeOutEdgeCount returns the number of outgoing edges for nodeIdx.
func (g *Graph) NodeOutEdgeCount(nodeIdx int) int { return len(g.outEdges[nodeIdx]) }

// NodeInEdges returns a defensive copy of the incoming edges for nodeIdx.
func (g *Graph) NodeInEdges(nodeIdx int) []Edge {
	src := g.inEdges[nodeIdx]
	out := make([]Edge, len(src))
	copy(out, src)
	return out
}

// InDegreeAt returns the static in-degree for nodeIdx.
func (g *Graph) InDegreeAt(nodeIdx int) int { return g.inDegree[nodeIdx] }

// Vars returns a defensive deep copy of the workflow-level variable map.
// Nested maps and slices are recursively cloned so the caller cannot mutate
// the Graph's internal state through the returned map.
func (g *Graph) Vars() map[string]any {
	return cloneStringAnyMap(g.vars)
}

// Config returns a defensive deep copy of the workflow-level config map.
// Nested maps and slices are recursively cloned so the caller cannot mutate
// the Graph's internal state through the returned map.
func (g *Graph) Config() map[string]any {
	return cloneStringAnyMap(g.config)
}

// AllowCycles reports whether this graph uses cyclic active-port scheduling.
func (g *Graph) AllowCycles() bool { return g.allowCycles }

// StartIndex returns the index of the xflow.start node in cyclic mode (-1 for DAG).
func (g *Graph) StartIndex() int { return g.startIdx }

// MaxAutoDepth returns the maximum uninterrupted automatic scheduling depth.
func (g *Graph) MaxAutoDepth() int { return g.maxAutoDepth }

// FAF reports whether this graph opts into zero-persistence fire-and-forget mode.
func (g *Graph) FAF() bool { return g.faf }

// Transient reports whether this graph opts into per-workflow transient mode.
func (g *Graph) Transient() bool { return g.transient }

// PinDataMode returns the effective pin_data_mode of a graph that carries at
// least one pinned node (PinDataModeTestOnly or PinDataModeAlways), and "" for
// a graph with none.
func (g *Graph) PinDataMode() string { return g.pinDataMode }

// Timezone returns the workflow-level settings.timezone, or "" when unset.
func (g *Graph) Timezone() string { return g.timezone }

// Timeout returns the workflow-level settings.timeout, or 0 when unset (no
// execution budget).
func (g *Graph) Timeout() time.Duration { return g.timeout }

// Concurrency returns a copy of the graph's normalized settings.concurrency
// block, or nil when the graph declares no limit. A copy rather than the
// pointer so a caller cannot mutate the immutable Graph through it.
func (g *Graph) Concurrency() *types.ConcurrencySettings {
	if g.concurrency == nil {
		return nil
	}
	cp := *g.concurrency
	return &cp
}

// PinnedOutput returns a deep copy of the mock output pinned on node i and
// whether the node is pinned at all. It does not decide whether the pin applies
// to a given execution; that is PinDataMode against the execution's test flag.
func (g *Graph) PinnedOutput(i int) (map[string]any, bool) {
	if i < 0 || i >= len(g.nodes) || g.nodes[i].PinOutput == nil {
		return nil, false
	}
	return cloneStringAnyMap(g.nodes[i].PinOutput), true
}

// HasDisabledNodes reports whether any node of this graph carries the
// definition's disabled flag. The engine's disabled-node hook short-circuits
// on this before any per-task work, so a graph without disabled nodes pays one
// bool read per exec task.
func (g *Graph) HasDisabledNodes() bool { return g.hasDisabled }

// NodeDisabled reports whether the node at position i is disabled. An
// out-of-range index reports false so callers can use it as a plain predicate.
func (g *Graph) NodeDisabled(i int) bool {
	if i < 0 || i >= len(g.nodes) {
		return false
	}
	return g.nodes[i].Disabled
}

// SubWorkflowNodeIndexes returns the indexes of the nodes that name a child
// execution to run (xflow.subworkflow), in declaration order, or nil when the
// graph has none.
//
// It exists so the admission gate can ask whether this graph needs
// sub-workflow support without walking NodeAt: NodeAt deep-copies the
// node-attached compiled artifacts (Body, SubWorkflow), so a full scan would
// allocate a copy of every node in order to find the few that matter.
func (g *Graph) SubWorkflowNodeIndexes() []int {
	var out []int
	for i := range g.nodes {
		if g.nodes[i].Type == types.SubWorkflowNodeType {
			out = append(out, i)
		}
	}
	return out
}

// TransientTTL returns the per-workflow transient active TTL override.
// Zero means use the engine-wide default.
func (g *Graph) TransientTTL() time.Duration { return g.transientTTL }

// TransientCompletionTTL returns the per-workflow transient completion TTL override.
// Zero means use the engine-wide default.
func (g *Graph) TransientCompletionTTL() time.Duration { return g.transientCompletionTTL }

// UnitCount returns the number of scheduling units in the two-layer IR.
func (g *Graph) UnitCount() int { return len(g.units) }

// UnitAt returns the UnitMeta at position i.
func (g *Graph) UnitAt(i int) UnitMeta { return g.units[i] }

// Units returns a defensive copy of all UnitMeta entries.
func (g *Graph) Units() []UnitMeta {
	out := make([]UnitMeta, len(g.units))
	copy(out, g.units)
	return out
}

// Groups returns a defensive copy of all GroupMeta entries.
func (g *Graph) Groups() []GroupMeta {
	out := make([]GroupMeta, len(g.groups))
	copy(out, g.groups)
	return out
}

// UnitInDegreeAt returns the in-degree for unit i in the scheduling topology.
func (g *Graph) UnitInDegreeAt(i int) int { return g.unitInDegree[i] }

// UnitOutEdges returns a defensive copy of outgoing unit edges for unit i.
func (g *Graph) UnitOutEdges(i int) []UnitEdge {
	out := make([]UnitEdge, len(g.unitOutEdges[i]))
	copy(out, g.unitOutEdges[i])
	return out
}

// UnitIndexForNode returns the unit index that the given node index belongs to.
func (g *Graph) UnitIndexForNode(nodeIdx int) int { return g.nodeUnit[nodeIdx] }

// UnitKindAt returns the UnitKind for the unit at index i.
func (g *Graph) UnitKindAt(i int) UnitKind { return g.units[i].Kind }

// UnitNodeIndex returns the node index for a UnitNode unit. Panics if the unit
// is not UnitNode.
func (g *Graph) UnitNodeIndex(i int) int {
	if g.units[i].Kind != UnitNode {
		panic("UnitNodeIndex called on non-UnitNode unit")
	}
	return g.units[i].NodeIdx
}

// GroupMetaAt returns the GroupMeta for a UnitGroup unit. Panics if the unit is
// not UnitGroup.
func (g *Graph) GroupMetaAt(unitIdx int) GroupMeta {
	if g.units[unitIdx].Kind != UnitGroup {
		panic("GroupMetaAt called on non-UnitGroup unit")
	}
	return g.groups[g.units[unitIdx].GroupIdx]
}

// UnitMergeMode returns the downstream merge semantic for a unit. For a
// UnitNode it returns the member node's MergeMode. For a UnitGroup it returns
// "" which the backend treats as wait_all.
//
// GroupDef and GroupMeta have no MergeMode field — the design has not defined
// a fan-in mode for group units. Returning "" is the correct and intentional
// value: it maps to the safe wait_all default in all backends. If
// GroupDef.MergeMode is added in a future milestone, read gm.MergeMode here.
func (g *Graph) UnitMergeMode(unitIdx int) string {
	u := g.units[unitIdx]
	if u.Kind == UnitGroup {
		return "" // GroupDef has no MergeMode; backends treat "" as wait_all.
	}
	return g.nodes[u.NodeIdx].MergeMode
}

// UnitDisplayName returns a human-readable name for the unit (node name for
// UnitNode, group name for UnitGroup).
func (g *Graph) UnitDisplayName(unitIdx int) string { return g.units[unitIdx].Name }

// NodeMeta holds the static metadata for a single node extracted from NodeDef.
type NodeMeta struct {
	Name    string
	Type    string
	Kind    types.NodeKind
	Version int
	OnError string
	// Output controls runtime visibility of this node's output. It stays nil
	// unless the definition explicitly declares an output policy.
	Output         *types.NodeOutputPolicy `json:",omitempty"`
	RunnerSelector *types.RunnerSelector
	MergeMode      string // "wait_all" or "wait_any"; empty means normal node
	Parameters     map[string]any
	PortOuts       []string // distinct output port names that have outgoing edges
	// Retry, when non-nil and MaxAttempts>0, instructs the engine to
	// re-enqueue this node with an exponential backoff after a transient
	// handler failure. Nil means no retries.
	Retry *types.RetrySettings
	// Timeout is the node's declared execution bound, carried verbatim from
	// NodeDef.Timeout: zero means "not configured", negative means "no limit".
	// It is deliberately NOT normalized here. Normalization lives in the engine
	// (Engine.resolveNodeTimeout) for two reasons: the engine's
	// WithDefaultNodeTimeout option is invisible from this package, and storing
	// a resolved default would change graphHash for every graph that never
	// configured a timeout -- graphHash is recorded on every persisted
	// execution.
	Timeout time.Duration `json:",omitempty"`
	// GroupIdx is the index of the co-location group this node belongs to;
	// -1 means the node is ungrouped.
	GroupIdx int
	// Body is this node's projected body sub-graph, or nil when it declares
	// none. Today only xflow.map grows one (and not in its expression form),
	// but nothing here is map-specific: any node type that comes to embed a
	// "body" sub-graph stores it in this same field, and the wire format, the
	// graph hash, and the executor all keep working unchanged.
	//
	// Projected once at compile time, so N batches of the same node share one
	// package and one hash — which is what lets the executor's cache compile
	// the body exactly once no matter how the items were batched.
	//
	// It lives on the node rather than in a graph-level map because it is the
	// node's own compiled artifact, exactly like GroupIdx — and because that
	// placement is what makes it travel: NodeMeta round-trips through
	// wireNodeMeta as a unit, so a body cannot be silently dropped from a
	// snapshot the way a separate graph-level field could be (and was).
	//
	// The explicit omitempty is load-bearing: NodeMeta is hashed field-by-field
	// with no json tags (graphHashPayload.Nodes is []NodeMeta), so without it
	// every node in every graph would contribute a "Body":null and every
	// already-persisted graph's hash would move — even for workflows with no
	// body anywhere. Same reason graphHashPayload.SupplyRefs carries one.
	Body *NodeBodyPackage `json:",omitempty"`
	// Features are extra runner features the node's task requires, resolved at
	// compile time by CompileOptions.NodeFeatures (xflow.native: its binary's
	// arch.<GOARCH>). Sorted and deduplicated. omitempty is load-bearing for
	// the same reason Body's is: NodeMeta is hashed directly, so a node with no
	// features must not change any existing graph hash.
	Features []string `json:",omitempty"`
	// ActivationReplicas is appended and omitted at zero so existing graph hashes
	// and snapshots remain byte-identical. Zero and one both mean one hosted
	// activation; the raw value is retained to preserve definition intent.
	ActivationReplicas uint32 `json:",omitempty"`
	// PinOutput is the workflow's pin_data entry for this node: the mock output
	// the engine commits in place of running the handler (status pinned). It is
	// assigned at compile time only when pin_data_mode is not "disabled", the
	// node is not disabled, and the node is a shape the pin hook can intercept
	// (see assignPinData); every other node keeps it nil. Whether a test_only
	// pin applies to one execution is decided at runtime from
	// ExecutionSnapshot.TestRun, against Graph.PinDataMode.
	//
	// omitempty is load-bearing for the same reason as Body: NodeMeta is hashed
	// field-by-field, so an unpinned node must not contribute a "PinOutput":null
	// and move every persisted graph's hash.
	PinOutput map[string]any `json:",omitempty"`
	// Disabled is the definition's disabled flag for this node, assigned by
	// assignDisabledNodes. A disabled node is never executed: the engine's
	// disabled-node hook commits it as skipped with its "main" port active, so
	// downstream nodes still run and read nil for it (DSL-SPECIFICATION §3.1).
	// Shapes the hook cannot intercept are rejected at compile time instead of
	// being marked here.
	//
	// omitempty is load-bearing for the same reason as Body's and PinOutput's:
	// NodeMeta is hashed field-by-field, so a non-disabled node must not
	// contribute a "Disabled":false and move every persisted graph's hash.
	Disabled bool `json:",omitempty"`
	// SubWorkflow is this node's compile-time resolved sub-workflow target, or
	// nil when the node is not an xflow.subworkflow node — or when it is one
	// that was compiled without a resolver, in which case the engine refuses to
	// dispatch it rather than running it as an ordinary node.
	//
	// It rides on the node for the same reason Body does: the binding and the
	// node are one wire object, so no snapshot can carry the node without the
	// pin, and no separate graph-level field can be forgotten in
	// Marshal/Unmarshal. Being part of NodeMeta also puts the pin into the
	// graph hash, which makes "the same compiled graph" mean "the same child
	// revisions" — exactly what a persisted execution's audit record needs.
	//
	// omitempty is load-bearing for the same reason as Body's: without it every
	// node in every graph would contribute a "SubWorkflow":null and every
	// already-persisted graph's hash would move.
	SubWorkflow *SubWorkflowBinding `json:",omitempty"`
}

// Edge represents a directed connection between two nodes.
type Edge struct {
	SrcIdx, DstIdx   int
	SrcPort, DstPort string
}

// SupplyRefsFor returns the sorted supply node names that the node at nodeIdx
// depends on, or nil when it declares none. The returned slice is a copy.
func (g *Graph) SupplyRefsFor(nodeIdx int) []string {
	names := g.supplyRefs[nodeIdx]
	if len(names) == 0 {
		return nil
	}
	out := make([]string, len(names))
	copy(out, names)
	return out
}

// NodesRefsFor returns the sorted, deduplicated names of nodes referenced via
// $nodes['name'] in the parameters of the node at nodeIdx, or nil when it
// references none. The returned slice is a defensive copy.
func (g *Graph) NodesRefsFor(nodeIdx int) []string {
	names := g.nodesRefs[nodeIdx]
	if len(names) == 0 {
		return nil
	}
	out := make([]string, len(names))
	copy(out, names)
	return out
}

// HasDynamicNodesRefFor reports whether the node at nodeIdx uses a computed
// $nodes subscript in its own parameters. Such a reference has no statically
// derivable name and therefore is deliberately absent from NodesRefsFor.
//
// Subgraph-body parameters are excluded for the same reason as NodesRefsFor:
// they belong to the body's separately compiled graph, not to this node's
// outer-graph input. Invalid indexes report false so conservative callers can
// safely use this as an optional additional guard.
func (g *Graph) HasDynamicNodesRefFor(nodeIdx int) bool {
	if nodeIdx < 0 || nodeIdx >= len(g.nodes) {
		return false
	}
	return hasDynamicNodesRef(g.nodes[nodeIdx].Parameters)
}

// BodyMayReadNode reports whether a subgraph body declared by nodeIdx can read
// the named outer-graph node through a static $nodes reference. It is separate
// from NodesRefsFor because body references are snapshotted into a later
// sub-execution rather than prefetched for the enclosing node itself.
func (g *Graph) BodyMayReadNode(nodeIdx int, name string) bool {
	if nodeIdx < 0 || nodeIdx >= len(g.nodes) || name == "" {
		return false
	}
	for _, ref := range g.BodyOuterRefsFor(nodeIdx) {
		if ref.Node == name {
			return true
		}
	}
	return false
}

// BodyHasDynamicNodesRefFor reports whether a subgraph body declared by
// nodeIdx contains a computed $nodes subscript. The body package is separately
// compiled, so this cannot be inferred from HasDynamicNodesRefFor, which
// intentionally excludes body parameters from the enclosing node's input
// references.
func (g *Graph) BodyHasDynamicNodesRefFor(nodeIdx int) bool {
	if nodeIdx < 0 || nodeIdx >= len(g.nodes) {
		return false
	}
	body := g.nodes[nodeIdx].Body
	if body == nil || body.Package == nil || body.Package.Def == nil {
		return false
	}
	for _, node := range body.Package.Def.Nodes {
		if hasDynamicNodesRef(node.Parameters) {
			return true
		}
	}
	return false
}

// BodyOuterRefsFor returns the OUTER-graph $nodes references the body declared
// on nodeIdx makes, or nil when it declares no body or reads none. The returned
// slice is a defensive copy (BodyOuterRef itself is all-string, so a shallow
// copy fully isolates it).
//
// It is deliberately a SEPARATE set from NodesRefsFor. That one drives
// buildInput's prefetch for the node's OWN parameters; this one drives the
// snapshot shipped into the body's sub-execution. Merging them would make the
// map node prefetch names it never mentions and would let a body's reference
// silently satisfy the map node's own $nodes lookups.
func (g *Graph) BodyOuterRefsFor(nodeIdx int) []BodyOuterRef {
	body := g.BodyAt(nodeIdx)
	if body == nil || len(body.OuterNodeRefs) == 0 {
		return nil
	}
	out := make([]BodyOuterRef, len(body.OuterNodeRefs))
	copy(out, body.OuterNodeRefs)
	return out
}

// SupplyNodeIndexes returns a copy of the supply node name → node index map.
func (g *Graph) SupplyNodeIndexes() map[string]int {
	out := make(map[string]int, len(g.supplyIndexes))
	for k, v := range g.supplyIndexes {
		out[k] = v
	}
	return out
}

// Warnings returns the non-fatal diagnostics collected during compilation.
func (g *Graph) Warnings() []string { return g.warnings }

// ExpandedDefinition returns the definition this graph was compiled from after
// node_templates expansion -- the caller's own def when no node uses a
// template. Nil for a graph decoded from a snapshot. Callers must treat it as
// read-only.
func (g *Graph) ExpandedDefinition() *types.WorkflowDef { return g.expandedDef }

func (g *Graph) addWarning(msg string) { g.warnings = append(g.warnings, msg) }
