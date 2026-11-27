package control

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"sort"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/engine/graph"
	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/node/supply"
	"github.com/xbcio/xflow/types"
)

// nodeTriggerPackageHashPrefix namespaces the single-trigger-node content
// fingerprint so it never collides with a group package hash.
const nodeTriggerPackageHashPrefix = "node-sha256:v1:"

// scriptNodeType and wasmScriptLanguage identify a wasm script node in a compiled
// graph. Only such a node can consume a supply through the reactor's pool-rebuild
// path, so only it produces a SupplyConsumerBinding.
const (
	scriptNodeType     = "xflow.script"
	wasmScriptLanguage = "wasm"
	// webhookTriggerType is the one entry-unit type the control plane hosts
	// itself; see EntryUnitActivation.ServerHosted.
	webhookTriggerType = "xflow.trigger.webhook"
)

// nodeTriggerPackageHash computes a deterministic content fingerprint of a single
// trigger node's hostable identity: its node type, version, and params. A change
// to any of these (within the same workflow version) changes the hash, which is
// how the reconciler detects a material within-version content change to an
// already-assigned activation and re-delivers the new params at a new generation.
// encoding/json sorts map keys, so the encoding is deterministic.
func nodeTriggerPackageHash(nodeType string, version int, params map[string]any, workflowTimezone string) string {
	// WorkflowTimezone is part of the fingerprint so a settings.timezone change
	// re-delivers the activation; omitempty keeps every existing hash stable.
	payload := struct {
		NodeType         string         `json:"node_type"`
		Version          int            `json:"version"`
		Params           map[string]any `json:"params,omitempty"`
		WorkflowTimezone string         `json:"workflow_timezone,omitempty"`
	}{NodeType: nodeType, Version: version, Params: params, WorkflowTimezone: workflowTimezone}
	data, err := json.Marshal(payload)
	if err != nil {
		// Fall back to a type+version-only fingerprint if params are not
		// JSON-encodable (should not happen for validated node params). This still
		// changes on a type/version change; params drift would be missed, but the
		// input is already invalid workflow content.
		data = []byte(fmt.Sprintf("%s:%d", nodeType, version))
	}
	sum := sha256.Sum256(data)
	return nodeTriggerPackageHashPrefix + hex.EncodeToString(sum[:])
}

// EntryActivationManager translates workflow add/update/remove lifecycle events
// into durable EntryActivation desired-state records. A trigger entry unit
// (single trigger node OR a group node whose entry member is a trigger) that
// carries a RunnerSelector is meant to be hosted by a remote runner; the manager
// creates a desired activation for it, fences the old generation on an update
// (new selector / package hash), and deactivates it on removal.
//
// The manager only writes desired-state; the EntryActivationReconciler assigns a
// live runner and manages generation. Separating them keeps this a pure,
// leader-safe upsert path (spec §11.6, §4.4).
type EntryActivationManager struct {
	store engine.EntryActivationStore
}

// NewEntryActivationManager constructs a manager over the given store.
func NewEntryActivationManager(store engine.EntryActivationStore) *EntryActivationManager {
	return &EntryActivationManager{store: store}
}

// EntryUnitActivation is a derived description of one trigger entry unit that
// needs a remote-hosted activation.
type EntryUnitActivation struct {
	EntryUnitID  string
	NodeType     string
	Params       map[string]any
	PackageHash  string
	Selector     *types.RunnerSelector
	Requirements []engine.CapabilityRequirement
	Supplies     []engine.SupplyRequirement
	// SupplyConsumers routes fetched supply content to the wasm modules that
	// consume it; Supplies only says which content the unit needs.
	SupplyConsumers []engine.SupplyConsumerBinding
	// ActivationReplicas is the raw DSL value. Zero and one both produce one
	// durable activation; values greater than one produce that many siblings.
	ActivationReplicas uint32
	// WorkflowTimezone is the graph's settings.timezone ("" when unset).
	WorkflowTimezone string
	// ServerHosted marks an entry unit the CONTROL PLANE hosts itself, so no
	// ActivateDirective is ever delivered for it and no runner activation
	// record is created.
	//
	// Today only the webhook trigger is such a unit. A runner is an outbound
	// execution node: it has no stable address and no inbound port, so it
	// cannot serve an HTTP route, and the agent that would serve it does not
	// exist in cluster mode (the embedded runtime refuses with "webhook runtime
	// is not available"). The control plane serves the route instead
	// (POST /v1/hooks/{namespace}/{workflow_id}/{entry_unit}) and admits the
	// request into the same entry-seed admission a runner would have used.
	//
	// It is an internal planning field, not a wire field: the directive DTO is
	// unchanged, because a unit that is never delivered needs no way to say so.
	ServerHosted bool
}

// projectGroupPackage indirects graph.ProjectGroupPackage so the derivation's
// fail-closed error path can be exercised in tests. Production always uses the
// real projection.
var projectGroupPackage = graph.ProjectGroupPackage

// SuppliesForEntryUnit collects the supply requirements of one entry unit: for
// every node reachable from the entry unit in the flow graph, the supplies its
// dependency edges point at.
//
// The result is sorted by supply node name and deduplicated, so two nodes in the
// same unit depending on one supply yield one requirement. It returns nil (not an
// empty slice) when the unit depends on nothing — the wire format's omitempty and
// the byte-for-byte stability of existing directives both depend on that.
//
// A pull supply (xflow.supply.http) additionally carries its parsed fetch source:
// the runner must not have to look the definition up again, and the parse is the
// same one the graph compiler ran at registration, so the two can never disagree.
// A parse failure here is returned rather than downgraded. The compiler already
// rejected the node, so this is unreachable for a graph that was compiled by this
// version — but the alternative on a graph that arrives from anywhere else is a
// requirement that reads as store-backed while the author meant a pull source:
// the runner would find no store record and, with require_ready false, happily
// serve empty content.
func SuppliesForEntryUnit(g *graph.Graph, unitIdx int) ([]engine.SupplyRequirement, error) {
	if g == nil {
		return nil, nil
	}
	// A webhook trigger's secret_supply names the SupplyResource its HMAC
	// verification reads. That is a secret by construction even when the supply
	// node itself was not marked secret, so remember the referenced resources
	// before walking the supply edges.
	secretResources := map[string]struct{}{}
	walkEntryUnitNodes(g, unitIdx, func(nodeIdx int) {
		meta := g.NodeAt(nodeIdx)
		if meta.Type != "xflow.trigger.webhook" {
			return
		}
		if name, ok := meta.Parameters["secret_supply"].(string); ok && name != "" {
			secretResources[name] = struct{}{}
		}
	})

	byNode := map[string]engine.SupplyRequirement{}
	var pullErr error
	walkEntryUnitNodes(g, unitIdx, func(nodeIdx int) {
		if pullErr != nil {
			return
		}
		for _, supplyName := range g.SupplyRefsFor(nodeIdx) {
			if _, seen := byNode[supplyName]; seen {
				continue
			}
			si, ok := g.NodeIndex(supplyName)
			if !ok {
				// buildDependencyEdges already rejected a dangling edge, so this
				// is unreachable; skip rather than panic if it ever is.
				continue
			}
			meta := g.NodeAt(si)
			resource := supply.ResourceName(supplyName, meta.Parameters)
			_, secretResource := secretResources[resource]
			_, secretNode := secretResources[supplyName]
			req := engine.SupplyRequirement{
				Node:         supplyName,
				Resource:     resource,
				RequireReady: supply.RequireReady(meta.Parameters),
				Secret:       supply.Secret(meta.Parameters) || secretResource || secretNode,
			}
			if meta.Type == types.SupplyPullNodeType {
				src, err := types.ParseSupplyPullSource(meta.Parameters)
				if err != nil {
					pullErr = fmt.Errorf("supply node %q: %w", supplyName, err)
					return
				}
				req.PullSource = &src
			}
			byNode[supplyName] = req
		}
	})
	if pullErr != nil {
		return nil, pullErr
	}

	if len(byNode) == 0 {
		return nil, nil
	}
	names := make([]string, 0, len(byNode))
	for n := range byNode {
		names = append(names, n)
	}
	sort.Strings(names)
	out := make([]engine.SupplyRequirement, 0, len(names))
	for _, n := range names {
		out = append(out, byNode[n])
	}
	return out, nil
}

// walkEntryUnitNodes calls visit once for every node reachable from entry unit
// unitIdx through flow edges, seeded with the unit's own node(s). Both supply
// derivations share it so they can never disagree about which nodes an entry
// unit owns.
func walkEntryUnitNodes(g *graph.Graph, unitIdx int, visit func(nodeIdx int)) {
	// Seed the BFS with the node(s) directly in the entry unit.
	var seeds []int
	switch g.UnitKindAt(unitIdx) {
	case graph.UnitGroup:
		seeds = g.GroupMetaAt(unitIdx).Members
	case graph.UnitNode:
		seeds = []int{g.UnitNodeIndex(unitIdx)}
	}

	// BFS downstream from the seeds through flow edges to find all reachable
	// nodes. Supply dependencies on any reachable node belong to this entry unit.
	visited := make(map[int]bool, len(seeds))
	queue := make([]int, 0, len(seeds))
	for _, s := range seeds {
		if !visited[s] {
			visited[s] = true
			queue = append(queue, s)
		}
	}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		visit(cur)
		for _, e := range g.NodeOutEdges(cur) {
			if !visited[e.DstIdx] {
				visited[e.DstIdx] = true
				queue = append(queue, e.DstIdx)
			}
		}
	}
}

// SupplyConsumerBindingsForEntryUnit pairs each wasm script node in an entry unit
// with the supply nodes it depends on. It is the routing half of what
// SuppliesForEntryUnit collects: the same dependency edges, but keeping the
// CONSUMER's identity rather than only the supply's.
//
// The pairing must be derived here because nothing downstream retains it — the
// activation directive carries a flat supply list, and a projected group package
// flattens every member's supply refs into one deduplicated name set.
//
// A wasm node carrying inline code instead of artifact_digest yields no binding.
// Computing a digest server-side would create a second module-identity source
// that could drift from the runtime's own; ScriptFile-built nodes always have
// artifact_digest by the time the graph compiles (see sdk/xflow.resolveArtifacts).
//
// The result is sorted and deduplicated, and nil (not empty) when there is
// nothing to bind, so the wire format's omitempty keeps existing directives
// byte-for-byte stable.
func SupplyConsumerBindingsForEntryUnit(g *graph.Graph, unitIdx int) []engine.SupplyConsumerBinding {
	if g == nil {
		return nil
	}
	inGroup := groupNameByNode(g)
	seen := map[engine.SupplyConsumerBinding]bool{}
	walkEntryUnitNodes(g, unitIdx, func(nodeIdx int) {
		refs := g.SupplyRefsFor(nodeIdx)
		if len(refs) == 0 {
			return
		}
		nm := g.NodeAt(nodeIdx)

		// A node projected into a group executes inside the group's inner
		// engine, whose graph name is the group's name -- not the workflow's.
		// See spec §4.2.2: this is the one branch where runtime identity is not
		// simply g.Name().
		outerName := g.Name()
		if gn, ok := inGroup[nodeIdx]; ok {
			outerName = gn
		}
		collectWasmBindings(outerName, nm.Name, nm.Type, nm.Parameters, refs, seen)

		// A body-bearing node (xflow.map) is walked one level deeper. Its members
		// are not graph nodes, so the BFS above can never reach them, and they
		// carry no dependency edges of their own — a body inherits its parent's
		// visible supplies (ProjectNodeBodyPackage's visibleSupplies). Skipping
		// this is not a missing optimisation: the module would be fetched-for but
		// never registered as a consumer, so it would stay on the legacy globals
		// path and evaluate every record against an empty rule set, silently.
		//
		// A body member's runtime WorkflowName is the BODY-BEARING NODE's name,
		// per types.Input.WorkflowName's contract ("for a map body [it is] the
		// map node's name"). That holds whether or not the map node is itself in
		// a group, which is why outerName is not used here.
		body := g.BodyAt(nodeIdx)
		if body == nil || body.Package == nil || body.Package.Def == nil {
			return
		}
		for _, member := range body.Package.Def.Nodes {
			collectWasmBindings(nm.Name, member.Name, member.Type, member.Parameters, refs, seen)
		}
	})

	if len(seen) == 0 {
		return nil
	}
	out := make([]engine.SupplyConsumerBinding, 0, len(seen))
	for b := range seen {
		out = append(out, b)
	}
	sort.Slice(out, func(i, j int) bool {
		a, c := out[i], out[j]
		if a.WorkflowName != c.WorkflowName {
			return a.WorkflowName < c.WorkflowName
		}
		if a.NodeName != c.NodeName {
			return a.NodeName < c.NodeName
		}
		if a.ModuleDigest != c.ModuleDigest {
			return a.ModuleDigest < c.ModuleDigest
		}
		return a.SupplyNode < c.SupplyNode
	})
	return out
}

// collectWasmBindings adds one DECLARATION per supply name for a node that is an
// artifact-backed wasm script, and does nothing for anything else. It is shared
// by the outer-graph walk and the body walk so a body member is judged bindable
// by exactly the same rules as a top-level node -- a second copy of these three
// checks is how the two layers would drift.
//
// workflowName is the graph name the node runs under AT RUNTIME, which is not
// always g.Name(): a body member runs under the body-bearing node's name, and a
// grouped node runs under its group's name. The caller resolves it; getting it
// wrong here produces a declaration the executing node never matches.
//
// The digest is NOT read as a value. It is read only to decide bindability
// (present vs absent) and then carried verbatim as DigestExpr, because at
// compile time it may still be "${{ $supplies.x.y.digest }}" -- see spec §4.2.
func collectWasmBindings(workflowName, nodeName, nodeType string, params map[string]any, refs []string, seen map[engine.SupplyConsumerBinding]bool) {
	if nodeType != scriptNodeType {
		return
	}
	if lang, _ := params["language"].(string); lang != wasmScriptLanguage {
		return
	}
	digestExpr, _ := params["artifact_digest"].(string)
	if digestExpr == "" {
		// Inline-code wasm node: no stable module identity to bind against.
		// The node name is safe to log; params are not (they may carry
		// credential references), so only the name appears here.
		slog.Warn("supply consumer binding skipped: wasm node has no artifact_digest",
			"node", nodeName, "supplies", refs)
		return
	}
	if workflowName == "" {
		// A declaration with half a key would land under the empty string in the
		// runner's table and be picked up by an unrelated node. Refusing to emit
		// it makes the node fail closed at execution time instead.
		slog.Warn("supply consumer binding skipped: could not resolve the node's runtime graph name",
			"node", nodeName, "supplies", refs)
		return
	}
	for _, supplyName := range refs {
		seen[engine.SupplyConsumerBinding{
			SupplyNode:   supplyName,
			WorkflowName: workflowName,
			NodeName:     nodeName,
			DigestExpr:   digestExpr,
		}] = true
	}
}

// hasSupplyDeclaration reports whether any binding names its consumer rather
// than its module. One is enough: the directive carries the whole slice.
func hasSupplyDeclaration(bindings []engine.SupplyConsumerBinding) bool {
	for _, b := range bindings {
		if b.IsDeclaration() {
			return true
		}
	}
	return false
}

// requireDeclarationCapability appends FeatureWasmSupplyDeclarationV1 to reqs
// when any of the entry unit's supply consumer bindings is declaration-shaped
// (see engine.SupplyConsumerBinding.IsDeclaration). This is an intrinsic
// property of the entry unit's compiled graph, not of a particular replica or
// storage write, so it belongs on the Requirements produced here in
// DeriveEntryActivations rather than being recomputed by every caller that
// reads eu.Requirements afterward.
func requireDeclarationCapability(reqs []engine.CapabilityRequirement, nodeType string, bindings []engine.SupplyConsumerBinding) []engine.CapabilityRequirement {
	if !hasSupplyDeclaration(bindings) {
		return reqs
	}
	return engine.NormalizeRequirements(append(
		append([]engine.CapabilityRequirement(nil), reqs...),
		engine.CapabilityRequirement{
			NodeType: nodeType,
			Feature:  engine.FeatureWasmSupplyDeclarationV1,
		},
	))
}

// groupNameByNode maps each grouped node index to its group's name. Group
// membership is exclusive (graph/group_compile.go:98 rejects a node in two
// groups), so one map entry per node is enough. nil when the graph has no
// groups, which makes the lookup below a cheap miss.
func groupNameByNode(g *graph.Graph) map[int]string {
	groups := g.Groups()
	if len(groups) == 0 {
		return nil
	}
	out := make(map[int]string, len(groups))
	for _, gm := range groups {
		for _, idx := range gm.Members {
			out[idx] = gm.Name
		}
	}
	return out
}

// DeriveEntryActivations extracts every trigger entry unit from a compiled
// graph. A single trigger node and a group node whose entry is a trigger both
// qualify.
//
// A unit without a RunnerSelector is derived like any other, with its nil
// selector preserved. nil means the deployment expressed no placement
// constraint, and that is what the reconciler already reads it as —
// selectorMatches returns true for a nil selector, so the activation is placed
// on any capable live runner. Skipping these instead (as this did until
// 2026-08-16) was a silent total failure: this function's only production
// caller is apiserver's registerWorkflow, which hosts nothing inline, so a
// dropped trigger had no executor at all — registration returned success with
// no warning and the workflow simply never fired.
//
// It returns an error when a group entry unit's capability requirements cannot
// be derived (its package fails to project). Propagating rather than swallowing
// is a fail-closed guarantee: a fresh group activation always carries non-empty
// requirements (xflow.group + group.exec.v1 at minimum), so an empty-requirements
// group would otherwise be stored as selector-only and could be placed on a
// runner that cannot host it (violating the capability contract).
func DeriveEntryActivations(g *graph.Graph) ([]EntryUnitActivation, error) {
	if g == nil {
		return nil, nil
	}
	var out []EntryUnitActivation
	for i := 0; i < g.UnitCount(); i++ {
		switch g.UnitKindAt(i) {
		case graph.UnitGroup:
			gm := g.GroupMetaAt(i)
			if !gm.Trigger {
				continue
			}
			// Derive the group's capability requirements from the projected
			// package (union of member node requirements + the group exec
			// feature), reusing engine.RequirementsFromGraphPackage. A projection
			// failure is fatal: do not downgrade to a selector-only activation.
			pkg, _, err := projectGroupPackage(g, i)
			if err != nil {
				return nil, fmt.Errorf("derive requirements for group entry unit %q: %w", gm.Name, err)
			}
			reqs := engine.RequirementsFromGraphPackage(pkg.Requirements)
			supplyConsumers := SupplyConsumerBindingsForEntryUnit(g, i)
			reqs = requireDeclarationCapability(reqs, engine.GroupNodeType, supplyConsumers)
			supplies, err := SuppliesForEntryUnit(g, i)
			if err != nil {
				return nil, fmt.Errorf("derive supplies for group entry unit %q: %w", gm.Name, err)
			}
			out = append(out, EntryUnitActivation{
				EntryUnitID:        gm.Name,
				NodeType:           engine.GroupNodeType,
				PackageHash:        gm.PackageHash,
				Selector:           gm.RunnerSelector,
				Requirements:       reqs,
				Supplies:           supplies,
				SupplyConsumers:    supplyConsumers,
				ActivationReplicas: gm.ActivationReplicas,
				WorkflowTimezone:   g.Timezone(),
			})
		case graph.UnitNode:
			nodeIdx := g.UnitNodeIndex(i)
			nm := g.NodeAt(nodeIdx)
			if nm.Kind != types.NodeKindTrigger {
				continue
			}
			// A trigger is an entry index, never a scheduled task, so its
			// parameters never reach execution/params.go. Render them here or
			// the runner subscribes to the literal "${{ $config.topic }}".
			//
			// The hash is computed over the RENDERED params on purpose: a
			// $config change that moves a rendered value must move the hash so
			// the reconciler re-delivers, and two workflow versions whose
			// templates differ but render identically must NOT.
			params, err := graph.EvaluateActivationParams(g, nm.Name, nm.Type, nm.Parameters)
			if err != nil {
				return nil, err
			}
			supplyConsumers := SupplyConsumerBindingsForEntryUnit(g, i)
			reqs := engine.NormalizeRequirements([]engine.CapabilityRequirement{{
				NodeType:    nm.Type,
				NodeVersion: nm.Version,
			}})
			reqs = requireDeclarationCapability(reqs, nm.Type, supplyConsumers)
			supplies, err := SuppliesForEntryUnit(g, i)
			if err != nil {
				return nil, fmt.Errorf("derive supplies for trigger entry unit %q: %w", nm.Name, err)
			}
			out = append(out, EntryUnitActivation{
				EntryUnitID:        nm.Name,
				NodeType:           nm.Type,
				Params:             params,
				PackageHash:        nodeTriggerPackageHash(nm.Type, nm.Version, params, g.Timezone()),
				Selector:           nm.RunnerSelector,
				Requirements:       reqs,
				Supplies:           supplies,
				SupplyConsumers:    supplyConsumers,
				ActivationReplicas: nm.ActivationReplicas,
				WorkflowTimezone:   g.Timezone(),
				ServerHosted:       nm.Type == webhookTriggerType,
			})
		}
	}
	return out, nil
}

// AddOrUpdateWorkflow reconciles the desired EntryActivations for a workflow
// version. For each remote-hosted trigger entry unit it upserts the desired
// state (NodeType/Params/Requirements/Selector/PackageHash). It writes
// desired-state ONLY: it never touches the assignment fields (RunnerID/
// SessionID/Generation/LeaseDeadline) and never fences. The
// EntryActivationReconciler is the single fence+deactivate authority — it
// observes a stale/mismatched owner (selector/capability/liveness/expiry) or a
// cleared record, deactivates the previously-hosting runner, and then fences
// before reassigning. Keeping the fence off this path is what lets the reconciler
// still see the old owner (RunnerID set) so it can deliver the Deactivate; a
// pre-fence here would clear RunnerID and orphan the old runner's subscription.
func (m *EntryActivationManager) AddOrUpdateWorkflow(ctx context.Context, ns namespace.Namespace, workflowID types.WorkflowID, workflowVersion string, g *graph.Graph) error {
	return m.AddOrUpdateWorkflowRevision(ctx, ns, workflowID, workflowVersion, 0, g)
}

// AddOrUpdateWorkflowRevision is AddOrUpdateWorkflow with workflow-registry
// revision fencing. It advances the workflow watermark before graph derivation
// or any other store access, so a newer registry mutation immediately makes all
// older desired projections non-authoritative even if derivation or a later
// upsert fails.
func (m *EntryActivationManager) AddOrUpdateWorkflowRevision(ctx context.Context, ns namespace.Namespace, workflowID types.WorkflowID, workflowVersion string, registryRevision uint64, g *graph.Graph) error {
	if m.store == nil {
		return nil
	}
	if ns == "" {
		ns = namespace.Default
	}
	if err := m.advanceWorkflowRevision(ctx, ns, workflowID, registryRevision); err != nil {
		return err
	}
	units, err := DeriveEntryActivations(g)
	if err != nil {
		return err
	}
	existing, err := m.store.List(ctx, ns)
	if err != nil {
		return err
	}
	desired := make(map[engine.EntryActivationKey]struct{})
	for _, eu := range units {
		if eu.ServerHosted {
			// The control plane serves this unit's route itself, so no runner
			// activation may be created for it. Any activation that already
			// exists for it falls into the non-desired sweep below and is
			// deactivated by the reconciler, which is what makes switching a
			// unit to server-hosted (or shipping this release) release the
			// runner that used to host it.
			if eu.ActivationReplicas > 1 {
				// Replicas are meaningless for a unit nobody activates: the
				// control plane answers one route and admits once. Reported
				// rather than rejected because the workflow is otherwise
				// valid, and an operator reading a warning that names the node
				// can fix the definition.
				slog.Warn("server-hosted entry unit declares activation replicas, which are ignored",
					"entry_unit", eu.EntryUnitID, "node_type", eu.NodeType, "replicas", eu.ActivationReplicas)
			}
			continue
		}
		for replica := uint32(0); replica < effectiveActivationReplicas(eu.ActivationReplicas); replica++ {
			requirements := eu.Requirements
			if replica > 0 {
				requirements = engine.NormalizeRequirements(append(
					append([]engine.CapabilityRequirement(nil), requirements...),
					engine.CapabilityRequirement{
						NodeType: eu.NodeType,
						Feature:  engine.FeatureEntryActivationReplicaV1,
					},
				))
			}
			act := engine.EntryActivation{
				Namespace:        ns,
				WorkflowID:       workflowID,
				WorkflowVersion:  workflowVersion,
				EntryUnitID:      eu.EntryUnitID,
				ReplicaIndex:     replica,
				NodeType:         eu.NodeType,
				Params:           eu.Params,
				PackageHash:      eu.PackageHash,
				Selector:         eu.Selector,
				Requirements:     requirements,
				Supplies:         eu.Supplies,
				SupplyConsumers:  eu.SupplyConsumers,
				WorkflowTimezone: eu.WorkflowTimezone,
				Desired:          true,
				RegistryRevision: registryRevision,
			}
			if err := m.store.Upsert(ctx, act); err != nil {
				return err
			}
			desired[entryActivationKeyOf(act)] = struct{}{}
		}
	}
	// Mark removed entry units, replicas beyond the new cardinality, and records
	// from the workflow's previous version as non-desired. Keeping their owner
	// fields intact lets the reconciler deliver Deactivate before fencing them.
	for _, act := range existing {
		if act.WorkflowID != workflowID {
			continue
		}
		if _, ok := desired[entryActivationKeyOf(act)]; ok {
			continue
		}
		act.Desired = false
		act.RegistryRevision = registryRevision
		if err := m.store.Upsert(ctx, act); err != nil {
			return err
		}
	}
	return nil
}

func (m *EntryActivationManager) advanceWorkflowRevision(ctx context.Context, ns namespace.Namespace, workflowID types.WorkflowID, registryRevision uint64) error {
	revisionStore, ok := m.store.(engine.EntryActivationRevisionStore)
	if !ok {
		if registryRevision == 0 {
			return nil
		}
		return fmt.Errorf("entry activation store does not support workflow revision fencing")
	}
	return revisionStore.AdvanceWorkflowRevision(ctx, ns, workflowID, registryRevision)
}

func effectiveActivationReplicas(configured uint32) uint32 {
	if configured <= 1 {
		return 1
	}
	return configured
}

// RemoveWorkflow deactivates every remote-hosted trigger entry unit of the given
// workflow version by marking the activation non-desired. It writes
// desired-state ONLY (Desired=false) and never fences: the
// EntryActivationReconciler observes the non-desired record with its owner still
// set, delivers a Deactivate to the hosting runner, and then fences (clears the
// owner + advances the generation floor) so no new runner is assigned. Fencing
// here would clear RunnerID first and orphan the hosting runner's subscription.
func (m *EntryActivationManager) RemoveWorkflow(ctx context.Context, ns namespace.Namespace, workflowID types.WorkflowID, workflowVersion string, _ *graph.Graph) error {
	return m.RemoveWorkflowRevision(ctx, ns, workflowID, workflowVersion, 0, nil)
}

// RemoveWorkflowRevision is RemoveWorkflow with workflow-registry revision
// fencing. A stale removal becomes a no-op at the store, while an equal or newer
// revision can mark the target version non-desired.
func (m *EntryActivationManager) RemoveWorkflowRevision(ctx context.Context, ns namespace.Namespace, workflowID types.WorkflowID, workflowVersion string, registryRevision uint64, _ *graph.Graph) error {
	if m.store == nil {
		return nil
	}
	if ns == "" {
		ns = namespace.Default
	}
	if err := m.advanceWorkflowRevision(ctx, ns, workflowID, registryRevision); err != nil {
		return err
	}
	existing, err := m.store.List(ctx, ns)
	if err != nil {
		return err
	}
	for _, act := range existing {
		if act.WorkflowID != workflowID || act.WorkflowVersion != workflowVersion {
			continue
		}
		act.Desired = false
		act.RegistryRevision = registryRevision
		if err := m.store.Upsert(ctx, act); err != nil {
			return err
		}
	}
	return nil
}
