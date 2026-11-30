package graph

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"time"

	"github.com/xbcio/xflow/types"
)

// compilerVersion identifies the graph compiler format. Bumped to v3 when
// group package projection (PackageHash on GroupMeta) was introduced — the
// deterministic package hash now enters the graph hash via GroupMeta.
const compilerVersion = "v3"

// wireNodeMeta is the on-wire representation of one NodeMeta entry. GroupIdx
// is carried as *int so decode can distinguish "field absent" (legacy,
// pre-group snapshot) from "field present with value -1" (modern, explicitly
// ungrouped) — a plain int zero value cannot make that distinction, and 0 is
// itself a legitimate group index. GroupIdxAlt accepts the historical
// Go-default field name "GroupIdx" (no json tag) that earlier snapshots
// (including ones already persisted by this repository before this wire
// format existed) wrote instead of the canonical snake_case "group_idx" —
// decode must accept either key and fail closed if both are present with
// conflicting values, never silently prefer one.
type wireNodeMeta struct {
	Name           string                  `json:"Name"`
	Type           string                  `json:"Type"`
	Kind           types.NodeKind          `json:"Kind"`
	Version        int                     `json:"Version"`
	OnError        string                  `json:"OnError"`
	Output         *types.NodeOutputPolicy `json:"output,omitempty"`
	RunnerSelector *types.RunnerSelector   `json:"RunnerSelector"`
	MergeMode      string                  `json:"MergeMode"`
	Parameters     map[string]any          `json:"Parameters"`
	PortOuts       []string                `json:"PortOuts"`
	Retry          *types.RetrySettings    `json:"Retry"`
	GroupIdx       *int                    `json:"group_idx,omitempty"`
	GroupIdxAlt    *int                    `json:"GroupIdx,omitempty"`
	// Timeout carries NodeMeta.Timeout across the wire. omitempty is
	// load-bearing for the same reason Body's is: an unset timeout must not
	// appear in the snapshot, and (because NodeMeta is also hashed directly by
	// graphHashPayload) must not appear in the hash payload either. A zero
	// value here means "not configured" and stays absent.
	Timeout time.Duration `json:"Timeout,omitempty"`
	// Body is the node's projected body package, present only on a node that
	// declares a "body" (today: xflow.map's body form). Carrying it here
	// rather than in a graph-level field is what makes it impossible to
	// serialize such a node without its body: the node and its body are one
	// wire object, so no separate encode/decode step exists to forget.
	Body               *NodeBodyPackage `json:"body,omitempty"`
	ActivationReplicas uint32           `json:"activation_replicas,omitempty"`
	// PinOutput carries NodeMeta.PinOutput. Without it a snapshot-loaded graph
	// (every cluster dispatch after a cache miss) would silently run a pinned
	// node for real.
	PinOutput map[string]any `json:"pin_output,omitempty"`
	// Disabled carries NodeMeta.Disabled. Without it a snapshot-loaded graph
	// (every cluster dispatch after a cache miss) would silently run a
	// disabled node for real.
	Disabled bool `json:"disabled,omitempty"`
	// SubWorkflow carries NodeMeta.SubWorkflow. Without it a snapshot-loaded
	// graph would lose the pinned (version, definition hash) and the engine
	// would have to resolve the child at dispatch — the exact drift the pin
	// exists to prevent.
	SubWorkflow *SubWorkflowBinding `json:"sub_workflow,omitempty"`
	// Features carries NodeMeta.Features. Without it a snapshot-loaded graph
	// (every cluster dispatch after a cache miss) would route the task without
	// its feature requirements, e.g. lease an amd64 binary to an arm64 runner.
	Features []string `json:"features,omitempty"`
}

func toWireNodeMeta(n NodeMeta) wireNodeMeta {
	idx := n.GroupIdx
	return wireNodeMeta{
		Name:               n.Name,
		Type:               n.Type,
		Kind:               n.Kind,
		Version:            n.Version,
		OnError:            n.OnError,
		Output:             n.Output,
		RunnerSelector:     n.RunnerSelector,
		MergeMode:          n.MergeMode,
		Parameters:         n.Parameters,
		PortOuts:           n.PortOuts,
		Retry:              n.Retry,
		GroupIdx:           &idx,
		Timeout:            n.Timeout,
		Body:               n.Body,
		ActivationReplicas: n.ActivationReplicas,
		PinOutput:          n.PinOutput,
		Disabled:           n.Disabled,
		SubWorkflow:        n.SubWorkflow,
		Features:           append([]string(nil), n.Features...),
	}
}

// nodeGroupIdxPresence is the outcome of inspecting one decoded wireNodeMeta
// for group_idx / GroupIdx presence.
type nodeGroupIdxPresence struct {
	present bool
	value   int
}

// resolveGroupIdxPresence reconciles the canonical "group_idx" key and the
// legacy Go-default "GroupIdx" key on one wire node. Both present with
// different values is a corrupt/untrusted snapshot and fails closed; either
// one present alone is accepted; neither present means legacy-absent.
func resolveGroupIdxPresence(w wireNodeMeta) (nodeGroupIdxPresence, error) {
	switch {
	case w.GroupIdx != nil && w.GroupIdxAlt != nil:
		if *w.GroupIdx != *w.GroupIdxAlt {
			return nodeGroupIdxPresence{}, fmt.Errorf("node %q: conflicting group_idx (%d) and GroupIdx (%d) wire keys", w.Name, *w.GroupIdx, *w.GroupIdxAlt)
		}
		return nodeGroupIdxPresence{present: true, value: *w.GroupIdx}, nil
	case w.GroupIdx != nil:
		return nodeGroupIdxPresence{present: true, value: *w.GroupIdx}, nil
	case w.GroupIdxAlt != nil:
		return nodeGroupIdxPresence{present: true, value: *w.GroupIdxAlt}, nil
	default:
		return nodeGroupIdxPresence{present: false}, nil
	}
}

// decodeWireNodes decodes the wire node array and classifies the snapshot as
// modern (every node carries an explicit group_idx/GroupIdx, whether or not
// any node is actually grouped) or legacy (no node carries the field at all —
// a pre-group snapshot compiled before NodeMeta.GroupIdx existed). A mix of
// present and absent across nodes in the same snapshot is untrusted/corrupt
// and fails closed rather than guessing.
func decodeWireNodes(raw []wireNodeMeta) ([]NodeMeta, bool, error) {
	nodes := make([]NodeMeta, len(raw))
	presentCount := 0
	for i, w := range raw {
		p, err := resolveGroupIdxPresence(w)
		if err != nil {
			return nil, false, err
		}
		if p.present {
			presentCount++
		}
		nodes[i] = NodeMeta{
			Name:               w.Name,
			Type:               w.Type,
			Kind:               w.Kind,
			Version:            w.Version,
			OnError:            w.OnError,
			Output:             cloneNodeOutputPolicy(w.Output),
			RunnerSelector:     w.RunnerSelector,
			MergeMode:          w.MergeMode,
			Parameters:         w.Parameters,
			PortOuts:           w.PortOuts,
			Retry:              w.Retry,
			GroupIdx:           p.value,
			Timeout:            w.Timeout,
			Body:               w.Body,
			ActivationReplicas: w.ActivationReplicas,
			PinOutput:          w.PinOutput,
			Disabled:           w.Disabled,
			SubWorkflow:        cloneSubWorkflowBinding(w.SubWorkflow),
			Features:           append([]string(nil), w.Features...),
		}
		if !p.present {
			nodes[i].GroupIdx = -1
		}
	}
	if presentCount == 0 {
		// Legacy: no node in this snapshot carries a group_idx/GroupIdx field
		// at all. All nodes are already normalized to GroupIdx=-1 above.
		return nodes, true, nil
	}
	if presentCount != len(raw) {
		return nil, false, fmt.Errorf("graph snapshot: %d of %d nodes carry group_idx/GroupIdx; a snapshot must have it on either all nodes or none (partial presence is untrusted)", presentCount, len(raw))
	}
	return nodes, false, nil
}

func cloneStringAnyMap(src map[string]any) map[string]any {
	if src == nil {
		return nil
	}
	dst := make(map[string]any, len(src))
	for key, value := range src {
		dst[key] = cloneAny(value)
	}
	return dst
}

// cloneAny returns a deep copy of value via reflection. It is the foundation
// of the Graph's deep-immutable accessors: every map/slice/struct reachable
// from Parameters/Vars/Config is reproduced as an independent tree so callers
// cannot mutate Graph state through a returned reference.
func cloneAny(value any) any {
	if value == nil {
		return nil
	}
	return cloneReflectValue(reflect.ValueOf(value)).Interface()
}

// cloneStringSlice returns a fresh copy of src so callers cannot mutate the
// Graph's internal slice. Returns nil for nil input to preserve the zero value.
func cloneStringSlice(src []string) []string {
	if src == nil {
		return nil
	}
	out := make([]string, len(src))
	copy(out, src)
	return out
}

// cloneRetry returns a fresh *types.RetrySettings so callers cannot mutate the
// Graph's internal value.
func cloneRetry(r *types.RetrySettings) *types.RetrySettings {
	return r.Clone()
}

func cloneNodeOutputPolicy(policy *types.NodeOutputPolicy) *types.NodeOutputPolicy {
	if policy == nil {
		return nil
	}
	cp := *policy
	return &cp
}

func cloneReflectValue(value reflect.Value) reflect.Value {
	if !value.IsValid() {
		return value
	}

	switch value.Kind() {
	case reflect.Interface:
		if value.IsNil() {
			return reflect.Zero(value.Type())
		}
		return cloneReflectValue(value.Elem())
	case reflect.Map:
		if value.IsNil() {
			return reflect.Zero(value.Type())
		}
		clone := reflect.MakeMapWithSize(value.Type(), value.Len())
		iter := value.MapRange()
		for iter.Next() {
			clone.SetMapIndex(iter.Key(), cloneReflectValue(iter.Value()))
		}
		return clone
	case reflect.Slice:
		if value.IsNil() {
			return reflect.Zero(value.Type())
		}
		clone := reflect.MakeSlice(value.Type(), value.Len(), value.Len())
		for i := 0; i < value.Len(); i++ {
			clone.Index(i).Set(cloneReflectValue(value.Index(i)))
		}
		return clone
	case reflect.Array:
		clone := reflect.New(value.Type()).Elem()
		for i := 0; i < value.Len(); i++ {
			clone.Index(i).Set(cloneReflectValue(value.Index(i)))
		}
		return clone
	case reflect.Pointer:
		if value.IsNil() {
			return reflect.Zero(value.Type())
		}
		clone := reflect.New(value.Type().Elem())
		clone.Elem().Set(cloneReflectValue(value.Elem()))
		return clone
	case reflect.Struct:
		// Validator guarantees that every field of a struct in the value domain is
		// exported (CanInterface) and recursively auditable. We therefore build the
		// clone field-by-field rather than shallow-copying the whole struct, which
		// would share unexported mutable fields (maps/slices/pointers) with the
		// original value.
		clone := reflect.New(value.Type()).Elem()
		for i := 0; i < value.NumField(); i++ {
			sourceField := value.Field(i)
			targetField := clone.Field(i)
			if !sourceField.CanInterface() || !targetField.CanSet() {
				// Defensive: this branch should be unreachable because the validator
				// rejects structs with unexported fields before cloning.
				continue
			}
			targetField.Set(cloneReflectValue(sourceField))
		}
		return clone
	default:
		return value
	}
}

// supportedValueDomain describes the immutable value domain permitted inside
// Parameters, Vars, and Config. The Graph deep-clones whatever it stores, but
// the domain gate additionally rejects mutable reference types (pointers,
// funcs, chans) and non-string-keyed maps so an arbitrary caller-owned alias
// can never be smuggled into the compiled Graph. The accepted kinds are:
//
//   - nil
//   - bool, string
//   - integers (int*, uint*), floats (float*)
//   - map with string keys, whose values are in the domain
//   - slice / array, whose elements are in the domain
//   - struct, whose fields are in the domain
//
// Rejected kinds: Pointer, Func, Chan, UnsafePointer, and any Map whose key
// kind is not String. A rejected value causes Compile to fail.
func validateValueDomain(path string, value any) error {
	return validateReflectDomain(path, reflect.ValueOf(value))
}

func validateReflectDomain(path string, value reflect.Value) error {
	if !value.IsValid() {
		// nil interface or zero value — allowed.
		return nil
	}
	switch value.Kind() {
	case reflect.Bool, reflect.String,
		reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64,
		reflect.Float32, reflect.Float64:
		return nil
	case reflect.Map:
		if value.Type().Key().Kind() != reflect.String {
			return fmt.Errorf("value domain: %s has map with non-string key %s; only string keys are supported", path, value.Type().Key())
		}
		iter := value.MapRange()
		for iter.Next() {
			if err := validateReflectDomain(path+"."+iter.Key().String(), iter.Value()); err != nil {
				return err
			}
		}
		return nil
	case reflect.Slice, reflect.Array:
		for i := 0; i < value.Len(); i++ {
			if err := validateReflectDomain(fmt.Sprintf("%s[%d]", path, i), value.Index(i)); err != nil {
				return err
			}
		}
		return nil
	case reflect.Struct:
		for i := 0; i < value.NumField(); i++ {
			f := value.Type().Field(i)
			if !f.IsExported() {
				return fmt.Errorf("value domain: %s.%s is an unexported field; it cannot be audited for deep immutability. Convert the value to an exported value struct or map[string]any", path, f.Name)
			}
			if err := validateReflectDomain(path+"."+f.Name, value.Field(i)); err != nil {
				return err
			}
		}
		return nil
	case reflect.Interface:
		if value.IsNil() {
			return nil
		}
		return validateReflectDomain(path, value.Elem())
	case reflect.Pointer, reflect.Func, reflect.Chan, reflect.UnsafePointer:
		return fmt.Errorf("value domain: %s has unsupported mutable %s value; Parameters/Vars/Config must be immutable value types", path, value.Kind())
	default:
		return fmt.Errorf("value domain: %s has unsupported %s value", path, value.Kind())
	}
}

// validateGraphValueDomain ensures every Parameters/Vars/Config value stored on
// the compiled Graph belongs to the supported immutable value domain. It is
// the Compile-time gate that prevents an arbitrary caller-owned mutable
// reference (pointer, func, chan, non-string-keyed map) from being smuggled
// into the Graph. See validateValueDomain for the accepted kinds.
func validateGraphValueDomain(g *Graph) error {
	if err := validateValueDomain("vars", g.vars); err != nil {
		return err
	}
	if err := validateValueDomain("config", g.config); err != nil {
		return err
	}
	for i := range g.nodes {
		name := g.nodes[i].Name
		if err := validateValueDomain("node "+name+" parameters", g.nodes[i].Parameters); err != nil {
			return err
		}
	}
	return nil
}

func assignGraphHash(g *Graph) error {
	payload := graphHashPayload{
		Name:                   g.name,
		WorkflowVersion:        g.workflowVersion,
		CompilerVersion:        g.compilerVersion,
		Nodes:                  g.nodes,
		Index:                  g.index,
		EntryIndexes:           g.entryIndexes,
		OutEdges:               g.outEdges,
		InEdges:                g.inEdges,
		InDegree:               g.inDegree,
		Vars:                   g.vars,
		Config:                 g.config,
		AllowCycles:            g.allowCycles,
		StartIdx:               g.startIdx,
		MaxAutoDepth:           g.maxAutoDepth,
		FAF:                    g.faf,
		Transient:              g.transient,
		TransientTTL:           g.transientTTL,
		TransientCompletionTTL: g.transientCompletionTTL,
		PinDataMode:            g.pinDataMode,
		Timezone:               g.timezone,
		Concurrency:            g.concurrency,
		Timeout:                g.timeout,
		Groups:                 g.groups,
		Units:                  g.units,
		UnitOutEdges:           g.unitOutEdges,
		UnitInDegree:           g.unitInDegree,
		SupplyRefs:             g.supplyRefs,
		NodesRefs:              g.nodesRefs,
		Limits:                 g.limits,
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal graph hash payload: %w", err)
	}
	sum := sha256.Sum256(data)
	g.graphHash = "sha256:" + hex.EncodeToString(sum[:])
	return nil
}

type graphHashPayload struct {
	Name            string
	WorkflowVersion string
	CompilerVersion string
	Nodes           []NodeMeta
	Index           map[string]int
	EntryIndexes    map[string]int
	OutEdges        [][]Edge
	InEdges         [][]Edge
	InDegree        []int
	Vars            map[string]any
	Config          map[string]any
	AllowCycles     bool
	StartIdx        int
	MaxAutoDepth    int
	// FAF and transient fields use omitempty so pre-existing graphs that never
	// set them hash identically to before.
	FAF                    bool          `json:",omitempty"`
	Transient              bool          `json:",omitempty"`
	TransientTTL           time.Duration `json:",omitempty"`
	TransientCompletionTTL time.Duration `json:",omitempty"`
	// PinDataMode is empty for every graph without a pinned node, so omitempty
	// keeps those hashes unchanged.
	PinDataMode string `json:",omitempty"`
	// Timezone is empty unless settings.timezone is set; omitempty keeps
	// every other graph hash unchanged.
	Timezone string `json:",omitempty"`
	// Concurrency is nil for every graph without a limit, so omitempty keeps
	// those hashes unchanged. A graph that declares one hashes differently,
	// which is correct: the limit is part of what the graph means.
	Concurrency *types.ConcurrencySettings `json:",omitempty"`
	// Timeout is zero unless settings.timeout is set; omitempty keeps every
	// other graph hash unchanged. A graph that declares one hashes differently,
	// which is correct: the budget is part of what the graph means.
	Timeout      time.Duration `json:",omitempty"`
	Groups       []GroupMeta
	Units        []UnitMeta
	UnitOutEdges [][]UnitEdge
	UnitInDegree []int
	// SupplyRefs must carry an explicit omitempty: this struct's fields have no
	// json tags, so without it every pre-existing graph's hash payload would
	// gain a "SupplyRefs":null and its graphHash would change, invalidating the
	// hash recorded on every persisted execution.
	//
	// Map bodies need no field of their own: NodeMeta.Body rides along
	// inside Nodes, so a body's content is part of the graph's identity
	// automatically — two workflows differing only in what a map node's body
	// does hash differently, the same way GroupMeta.PackageHash works for
	// groups.
	SupplyRefs map[int][]string `json:",omitempty"`
	// NodesRefs carries the same omitempty rationale as SupplyRefs: without it,
	// every pre-existing graph's hash payload would gain "NodesRefs":null and
	// its graphHash would change, breaking all persisted execution hashes.
	NodesRefs map[int][]string `json:",omitempty"`
	// Limits is nil for every graph compiled without ceilings, so omitempty
	// keeps those hashes unchanged. A graph that DOES carry ceilings hashes
	// differently, which is correct: the ceilings are part of what the runtime
	// honours.
	Limits *CompileLimits `json:",omitempty"`
}

// graphSerializedForm is the on-wire / at-rest JSON representation of a Graph.
// It mirrors the private Graph fields so that encoding/json can round-trip the
// compiled graph through Redis (distributed backend) or any other JSON store
// without leaking the private field names into the Graph API.
//
// Groups carries the co-location group definitions (compiler v2). The
// derived two-layer unit IR (units/unitInDegree/unitOutEdges/unitInEdges/
// nodeUnit) is intentionally NOT serialized: UnmarshalJSON re-derives it via
// buildUnits from Nodes[i].GroupIdx + Groups, the same deterministic
// construction Compile uses. This keeps the wire format smaller and — more
// importantly — guarantees the round-tripped Graph's unit topology (in
// particular UnitCount/UnitInDegreeAt, which size the durable Redis
// remaining/in-degree counters) always matches what Compile would have
// produced, instead of silently degrading to zero units after a JSON
// round-trip.
//
// Nodes uses wireNodeMeta (not NodeMeta directly) so decode can distinguish a
// true legacy snapshot (no node carries group_idx/GroupIdx at all — compiled
// before groups existed) from a modern grouped-or-ungrouped snapshot (every
// node explicitly carries the field, possibly -1). A legacy snapshot must
// degrade to a 1:1 unit mapping, while a snapshot that already has grouped
// nodes (some GroupIdx >= 0) but somehow lost its Groups/units data must fail
// closed instead of silently rebuilding an incorrect ungrouped topology.
type graphSerializedForm struct {
	GraphHash       string         `json:"graph_hash"`
	Name            string         `json:"name"`
	WorkflowVersion string         `json:"workflow_version"`
	CompilerVersion string         `json:"compiler_version"`
	Nodes           []wireNodeMeta `json:"nodes"`
	Index           map[string]int `json:"index"`
	EntryIndexes    map[string]int `json:"entry_indexes"`
	OutEdges        [][]Edge       `json:"out_edges"`
	InEdges         [][]Edge       `json:"in_edges"`
	InDegree        []int          `json:"in_degree"`
	Vars            map[string]any `json:"vars,omitempty"`
	Config          map[string]any `json:"config,omitempty"`
	AllowCycles     bool           `json:"allow_cycles"`
	StartIdx        int            `json:"start_idx"`
	MaxAutoDepth    int            `json:"max_auto_depth"`
	// FAF and transient fields are omitempty so legacy snapshots without them
	// decode with zero values, preserving backward compatibility.
	FAF                    bool          `json:"faf,omitempty"`
	Transient              bool          `json:"transient,omitempty"`
	TransientTTL           time.Duration `json:"transient_ttl,omitempty"`
	TransientCompletionTTL time.Duration `json:"transient_completion_ttl,omitempty"`
	PinDataMode            string        `json:"pin_data_mode,omitempty"`
	Timezone               string        `json:"timezone,omitempty"`
	// Concurrency is omitempty so a snapshot written before this setting existed
	// decodes with a nil block, and a graph without a limit writes no field.
	Concurrency *types.ConcurrencySettings `json:"concurrency,omitempty"`
	// Timeout is omitempty so a snapshot written before this setting existed
	// decodes with no budget, and a graph without one writes no field.
	Timeout time.Duration `json:"timeout,omitempty"`
	Groups  []GroupMeta   `json:"groups,omitempty"`
	// SupplyRefs maps a consumer node index to the supply node names it depends
	// on. Unlike the unit IR it cannot be re-derived on decode: it comes from
	// WorkflowDef.DependencyEdges, which is not part of the snapshot. The
	// supplyIndexes map, by contrast, IS re-derived from Nodes[i].Kind.
	SupplyRefs map[int][]string `json:"supply_refs,omitempty"`
	// NodesRefs maps a node index to the node names it references via
	// $nodes['name'] in its parameters. Cannot be re-derived on decode because
	// the extraction is a compile-time pass that UnmarshalJSON does not run.
	NodesRefs map[int][]string `json:"nodes_refs,omitempty"`
	// Params carries the top-level params schema; see Graph.params.
	Params map[string]types.ParamDef `json:"params,omitempty"`
	// Limits records the ceilings this graph was compiled under. Omitted when
	// nil so a graph compiled without limits keeps its existing wire shape.
	Limits *CompileLimits `json:"limits,omitempty"`
}

// MarshalJSON implements json.Marshaler so that encoding/json can serialize a
// Graph even though all its fields are unexported. The output uses
// graphSerializedForm as a stable, versioned wire format.
func (g *Graph) MarshalJSON() ([]byte, error) {
	if g == nil {
		return []byte("null"), nil
	}
	wireNodes := make([]wireNodeMeta, len(g.nodes))
	for i, n := range g.nodes {
		wireNodes[i] = toWireNodeMeta(n)
	}
	return json.Marshal(graphSerializedForm{
		GraphHash:              g.graphHash,
		Name:                   g.name,
		WorkflowVersion:        g.workflowVersion,
		CompilerVersion:        g.compilerVersion,
		Nodes:                  wireNodes,
		Index:                  g.index,
		EntryIndexes:           g.entryIndexes,
		OutEdges:               g.outEdges,
		InEdges:                g.inEdges,
		InDegree:               g.inDegree,
		Vars:                   g.vars,
		Config:                 g.config,
		AllowCycles:            g.allowCycles,
		StartIdx:               g.startIdx,
		MaxAutoDepth:           g.maxAutoDepth,
		FAF:                    g.faf,
		Transient:              g.transient,
		TransientTTL:           g.transientTTL,
		TransientCompletionTTL: g.transientCompletionTTL,
		PinDataMode:            g.pinDataMode,
		Timezone:               g.timezone,
		Concurrency:            g.concurrency,
		Timeout:                g.timeout,
		Groups:                 g.groups,
		SupplyRefs:             g.supplyRefs,
		NodesRefs:              g.nodesRefs,
		Params:                 g.params,
		Limits:                 g.limits,
	})
}

// ErrGroupedSnapshotMissingUnitIR is returned by UnmarshalJSON when a snapshot
// has nodes with an explicit GroupIdx >= 0 (grouped) but empty Groups — the
// snapshot claims to be grouped but carries no group definitions to rebuild
// the unit IR from. This must never be silently treated as ungrouped: doing
// so would zero out GroupIdx and let the durable remaining/in-degree counters
// be seeded from the wrong (ungrouped) unit count.
var ErrGroupedSnapshotMissingUnitIR = errors.New("graph snapshot: grouped nodes present but no group definitions to rebuild unit IR from")

// ErrBodySnapshotMissingPackage is returned by UnmarshalJSON when a snapshot
// has a node declaring a "body" parameter but carries no projected package for
// it — a corrupt or hand-edited snapshot, since a node and its body are one
// wire object and cannot come apart in transit.
//
// This must never decode into a bodyless graph. A body is not re-derivable on
// load (ProjectNodeBodyPackage runs only during Compile), so BodyAt would
// return nil, BuildSubgraphLease would ship an empty Package, and the runner
// would reject every batch with ErrPackageMissing — identically on every
// retry, because nothing re-projects it. Failing closed is also what makes the
// condition self-healing rather than merely loud: workflowreg decodes the
// Graph separately from the rest of its record so that an UnmarshalJSON error
// falls through to recompiling from the stored Definition, and that recompile
// projects the body back.
var ErrBodySnapshotMissingPackage = errors.New("graph snapshot: node declares a body but the snapshot carries no projected body package")

// UnmarshalJSON implements json.Unmarshaler, the inverse of MarshalJSON.
// It populates the Graph's unexported fields from the stable wire format so
// that a deserialized graph is fully functional without recompilation, then
// re-derives the two-layer unit IR (buildUnits) exactly as Compile does. A
// grouped snapshot whose unit topology cannot be rebuilt (e.g. a group
// boundary cycle, or grouped nodes with no matching Groups entries) fails
// closed instead of silently producing a Graph with a zeroed/mismatched
// UnitCount. A true legacy snapshot (no node carries group_idx/GroupIdx at
// all) degrades to a 1:1 unit mapping with every node's GroupIdx normalized
// to -1.
func (g *Graph) UnmarshalJSON(data []byte) error {
	var sf graphSerializedForm
	if err := json.Unmarshal(data, &sf); err != nil {
		return err
	}
	nodes, legacy, err := decodeWireNodes(sf.Nodes)
	if err != nil {
		return fmt.Errorf("decode graph snapshot nodes: %w", err)
	}
	if legacy && len(sf.Groups) > 0 {
		// A snapshot with no per-node group_idx field at all but non-empty
		// Groups is internally inconsistent (Groups references node indexes
		// that decodeWireNodes just normalized to ungrouped) — untrusted,
		// fail closed rather than guess which side is authoritative.
		return fmt.Errorf("graph snapshot: legacy nodes (no group_idx field) but non-empty groups: %w", ErrGroupedSnapshotMissingUnitIR)
	}
	if !legacy {
		hasGrouped := false
		for _, n := range nodes {
			if n.GroupIdx >= 0 {
				hasGrouped = true
				break
			}
		}
		if hasGrouped && len(sf.Groups) == 0 {
			return ErrGroupedSnapshotMissingUnitIR
		}
	}
	// A node whose body IS a sub-graph must arrive with its projected package.
	// See ErrBodySnapshotMissingPackage for why a bodyless decode is worse than
	// a decode error.
	//
	// The criterion is declaresSubgraphBody — the same one Compile projects on,
	// called from the same package — so the two cannot disagree about which
	// nodes have a body. They did disagree: this guard used to fire on the mere
	// PRESENCE of a "body" parameter while the compiler keyed off the node's
	// type, so an xflow.http node with a JSON request body compiled fine, was
	// persisted, and then failed every decode with "declares a body but carries
	// no projected package". Sharing the criterion is what closes that, and is
	// why it must not be re-expressed here even in a form that looks equivalent.
	//
	// It still keys off the node's own parameters rather than its type, so it
	// keeps holding for whatever node type grows a body next, and the expression
	// form of xflow.map — which has no body to lose — still decodes.
	for _, n := range nodes {
		if !declaresSubgraphBody(n.Parameters) {
			continue
		}
		if n.Body == nil {
			return fmt.Errorf("graph snapshot: node %q: body absent: %w", n.Name, ErrBodySnapshotMissingPackage)
		}
		// The wire object can arrive present but hollow: NodeBodyPackage.Package
		// has no json tag of its own, so a hand-edited or truncated snapshot that
		// keeps "body":{"Hash":"..."} while dropping "Package" decodes into a
		// non-nil *NodeBodyPackage whose Package is nil. n.Body == nil above does
		// not catch this shape — it only catches the wire field missing outright.
		// Both shapes are the same failure (BodyAt has nothing to return), so both
		// share ErrBodySnapshotMissingPackage; only the wording differs, to tell
		// an operator whether the object was dropped entirely or arrived gutted.
		if n.Body.Package == nil {
			return fmt.Errorf("graph snapshot: node %q: body present but its package is nil: %w", n.Name, ErrBodySnapshotMissingPackage)
		}
	}
	g.graphHash = sf.GraphHash
	g.name = sf.Name
	g.workflowVersion = sf.WorkflowVersion
	g.compilerVersion = sf.CompilerVersion
	g.nodes = nodes
	g.index = sf.Index
	g.entryIndexes = sf.EntryIndexes
	g.outEdges = sf.OutEdges
	g.inEdges = sf.InEdges
	g.inDegree = sf.InDegree
	g.vars = sf.Vars
	g.config = sf.Config
	g.allowCycles = sf.AllowCycles
	g.startIdx = sf.StartIdx
	g.maxAutoDepth = sf.MaxAutoDepth
	g.faf = sf.FAF
	g.transient = sf.Transient
	g.transientTTL = sf.TransientTTL
	g.transientCompletionTTL = sf.TransientCompletionTTL
	g.pinDataMode = sf.PinDataMode
	g.timezone = sf.Timezone
	g.concurrency = sf.Concurrency
	g.timeout = sf.Timeout
	g.groups = sf.Groups
	g.supplyRefs = sf.SupplyRefs
	g.nodesRefs = sf.NodesRefs
	g.params = sf.Params
	g.limits = sf.Limits
	// Bodies need no line here: they travel inside Nodes as NodeMeta.Body.
	// Rebuild supplyIndexes from node kinds — the same deterministic derivation
	// Compile performs, so a round-tripped graph needs no WorkflowDef. The
	// graph-level disabled cache is re-derived the same way, from the
	// NodeMeta.Disabled flags that just decoded.
	g.supplyIndexes = make(map[string]int)
	g.hasDisabled = false
	for i := range g.nodes {
		if g.nodes[i].Kind == types.NodeKindSupply {
			g.supplyIndexes[g.nodes[i].Name] = i
		}
		if g.nodes[i].Disabled {
			g.hasDisabled = true
		}
	}
	if err := buildUnits(g); err != nil {
		return fmt.Errorf("rebuild units after graph deserialization: %w", err)
	}
	return nil
}
