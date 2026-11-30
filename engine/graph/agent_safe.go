package graph

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/xbcio/xflow/internal/netguard"
	"github.com/xbcio/xflow/types"
)

// NodeTypePolicy is the compile-time node-type gate. It is how a host rejects
// high-risk egress node types before a definition can be registered or
// executed.
//
// AgentSafe applies the netguard default deny set (Redis/Kafka triggers, the
// CDP browser node, pull Supply) unless the type is listed in
// AllowedNodeTypes. DeniedNodeTypes is an unconditional operator deny list and
// is applied regardless of AgentSafe.
type NodeTypePolicy struct {
	AgentSafe        bool
	AllowedNodeTypes []string
	DeniedNodeTypes  []string
}

// CompileOptions are the optional, non-DSL compile controls. The zero value
// preserves every pre-existing behavior except the process-wide AgentSafe
// preset, which is applied because a host that enabled it expects every
// compile path (SDK, API server, embedded runner) to be gated.
type CompileOptions struct {
	// AgentSafe, AllowedNodeTypes and DeniedNodeTypes are the convenient
	// direct form of NodeTypePolicy. They are used when NodeTypePolicy is nil.
	AgentSafe        bool
	AllowedNodeTypes []string
	DeniedNodeTypes  []string

	// NodeTypePolicy overrides the direct fields and the process-wide preset
	// for this compilation. Nil falls back to the direct fields, then to the
	// process AgentSafe config.
	NodeTypePolicy *NodeTypePolicy

	// Limits applies server-enforced resource ceilings. Nil falls back to the
	// conservative DefaultCompileLimits when AgentSafe is active (explicitly
	// or through the process-wide preset), and leaves the compile unbounded
	// otherwise. Existing zero-value callers are therefore unchanged.
	Limits *CompileLimits

	// DescriptorOutputSchema resolves a node type's declared output schema
	// (types.Descriptor.OutputSchema) for a node whose definition does not set
	// output_schema. Nil disables the fallback, so a caller without a registry
	// (or a test) keeps the pre-existing behavior. engine/graph cannot import
	// node/, so the caller supplies the lookup.
	DescriptorOutputSchema func(nodeType string, version int) map[string]any

	// NodeFeatures reports the extra runner features a node needs
	// (a top-level node, or a member of an xflow.map body) beyond its node type (for example the CPU architecture of the binary an
	// xflow.native node runs). Each returned feature is carried on the compiled
	// node (NodeMeta.Features) and becomes a capability requirement of the
	// node's task, so the control plane only leases it to a runner advertising
	// that feature for the node type. An error rejects the compile. Nil means no
	// node needs one. engine/graph cannot know what a feature means or where it
	// comes from (it must not import ext/ or store/), so the caller supplies it.
	NodeFeatures NodeFeaturesFunc
}

// CompileWithOptions compiles with explicit non-DSL options.
func CompileWithOptions(def *types.WorkflowDef, options CompileOptions) (*Graph, error) {
	return compile(context.Background(), def, nil, options)
}

// CompileWithResolverOptions is CompileWithOptions with a sub-workflow
// resolver.
func CompileWithResolverOptions(ctx context.Context, def *types.WorkflowDef, resolver SubWorkflowResolver, options CompileOptions) (*Graph, error) {
	return compile(ctx, def, resolver, options)
}

// effectiveNodeTypePolicy resolves the policy for one compilation. An explicit
// policy wins; otherwise the process-wide AgentSafe preset is used when it is
// enabled. Disabled AgentSafe with no explicit policy = no gate.
func effectiveNodeTypePolicy(options CompileOptions) (NodeTypePolicy, bool) {
	if options.NodeTypePolicy != nil {
		p := *options.NodeTypePolicy
		return p, p.AgentSafe || len(p.DeniedNodeTypes) > 0
	}
	if options.AgentSafe || len(options.DeniedNodeTypes) > 0 {
		return NodeTypePolicy{
			AgentSafe:        options.AgentSafe,
			AllowedNodeTypes: append([]string(nil), options.AllowedNodeTypes...),
			DeniedNodeTypes:  append([]string(nil), options.DeniedNodeTypes...),
		}, true
	}
	cfg, ok := netguard.CurrentAgentSafeConfig()
	if !ok {
		return NodeTypePolicy{}, false
	}
	return NodeTypePolicy{
		AgentSafe:        true,
		AllowedNodeTypes: append([]string(nil), cfg.AllowedNodeTypes...),
	}, true
}

// validateNodeTypePolicy rejects forbidden node types, including ones nested in
// a transform body, before the graph is built. The check is type-level so it
// cannot be bypassed by parameters an agent controls.
func validateNodeTypePolicy(def *types.WorkflowDef, options CompileOptions) error {
	policy, active := effectiveNodeTypePolicy(options)
	if !active {
		return nil
	}
	agentCfg := netguard.AgentSafeConfig{
		Enabled:          policy.AgentSafe,
		AllowedNodeTypes: policy.AllowedNodeTypes,
	}
	denied := make(map[string]struct{}, len(policy.DeniedNodeTypes))
	for _, nodeType := range policy.DeniedNodeTypes {
		denied[nodeType] = struct{}{}
	}

	offenders := make(map[string][]string)
	var walk func(nodes []types.NodeDef)
	walk = func(nodes []types.NodeDef) {
		for _, node := range nodes {
			forbidden := false
			if policy.AgentSafe && !netguard.NodeTypeAllowed(agentCfg, node.Type) {
				forbidden = true
			}
			if _, ok := denied[node.Type]; ok {
				forbidden = true
			}
			if forbidden {
				offenders[node.Type] = append(offenders[node.Type], node.Name)
			}
			if declaresSubgraphBody(node.Parameters) {
				if body, err := decodeSubgraphBody(node.Parameters["body"]); err == nil && body.Type == subgraphNodeType {
					if members, _, err := decodeSubgraphMembers(body.Parameters); err == nil {
						walk(members)
					}
				}
			}
		}
	}
	walk(def.Nodes)
	if len(offenders) == 0 {
		return nil
	}

	typesList := make([]string, 0, len(offenders))
	for nodeType := range offenders {
		typesList = append(typesList, nodeType)
	}
	sort.Strings(typesList)
	parts := make([]string, 0, len(typesList))
	for _, nodeType := range typesList {
		names := offenders[nodeType]
		sort.Strings(names)
		parts = append(parts, fmt.Sprintf("%s (node %s)", nodeType, strings.Join(names, ", ")))
	}
	return fmt.Errorf("node-type policy forbids %s; an operator must explicitly allowlist the type: %s",
		strings.Join(parts, ", "), strings.Join(typesList, ", "))
}
