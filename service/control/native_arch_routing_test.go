package control

import (
	"context"
	"testing"
	"time"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/engine/graph"
	"github.com/xbcio/xflow/service/protocol"
	"github.com/xbcio/xflow/types"
)

// nativeCap is the capability a runner with a working xflow.native sandbox
// advertises (sdk/xflow/runner_native.go): the sandbox feature plus its arch.
func nativeCap(arch string) protocol.Capability {
	return protocol.Capability{
		NodeType: "xflow.native",
		Features: []string{"native.sandbox.v1", "arch." + arch},
	}
}

// nativeRouting compiles a one-native-node workflow whose NodeFeatures hook
// reports arch, and returns the routing of the native node's task, exactly as
// the dispatcher derives it from the compiled graph.
func nativeRouting(t *testing.T, arch string) engine.TaskRouting {
	t.Helper()
	def := &types.WorkflowDef{
		Name: "native-arch",
		Nodes: []types.NodeDef{
			{Name: "start", Type: "xflow.start"},
			{Name: "run", Type: "xflow.native", Parameters: map[string]any{"mode": "command"}},
		},
		Connections: types.Connections{
			"start": {"main": types.PortConnections{Targets: []types.Connection{{Node: "run", Input: "main"}}}},
		},
	}
	g, err := graph.CompileWithOptions(def, graph.CompileOptions{
		NodeFeatures: func(nd types.NodeDef) ([]string, error) {
			if nd.Type != "xflow.native" {
				return nil, nil
			}
			return []string{"native.sandbox.v1", "arch." + arch}, nil
		},
	})
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	units, err := engine.DispatchableUnits(g)
	if err != nil {
		t.Fatalf("DispatchableUnits: %v", err)
	}
	for _, u := range units {
		if u.Name == "run" {
			return u.Routing
		}
	}
	t.Fatalf("no dispatchable unit for the native node in %+v", units)
	return engine.TaskRouting{}
}

// TestNativeTaskIsLeasedOnlyToMatchingArch drives the real claim path of the
// in-memory runner directory: an amd64 native task stays queued for an
// arm64-only runner and is leased to an amd64 one.
func TestNativeTaskIsLeasedOnlyToMatchingArch(t *testing.T) {
	ctx := context.Background()
	dir := NewMemoryRunnerDirectory()
	register := func(id, arch string) RunnerSession {
		s, err := dir.Register(ctx, RegisterRunnerRequest{
			RunnerID:     id,
			Capacity:     2,
			Capabilities: []protocol.Capability{nativeCap(arch)},
			Policy:       RunnerPolicy{AllowedNodeTypes: []string{"*"}},
			Now:          time.Unix(10, 0),
		})
		if err != nil {
			t.Fatalf("Register(%s): %v", id, err)
		}
		return s
	}
	arm := register("runner-arm64", "arm64")
	amd := register("runner-amd64", "amd64")

	routing := nativeRouting(t, "amd64")
	if len(routing.Requirements) != 3 {
		t.Fatalf("requirements = %+v, want node type, sandbox and arch", routing.Requirements)
	}
	assignment := Assignment{
		AssignmentID: "exec-1/run/1",
		Task:         engine.Task{ExecutionID: "exec-1", NodeName: "run", Type: engine.TaskTypeNodeExec, ActivationID: 1},
		Routing:      routing,
	}
	if ok, err := dir.EnqueueAssignment(ctx, assignment); err != nil || !ok {
		t.Fatalf("EnqueueAssignment ok=%v err=%v", ok, err)
	}

	claim := func(id string, s RunnerSession, arch string) (Claim, bool) {
		c, ok, err := dir.ClaimForRunner(ctx, ClaimRequest{
			RunnerID:     id,
			SessionID:    s.SessionID,
			Capacity:     2,
			Capabilities: []protocol.Capability{nativeCap(arch)},
			Now:          time.Unix(11, 0),
		})
		if err != nil {
			t.Fatalf("ClaimForRunner(%s): %v", id, err)
		}
		return c, ok
	}

	if _, ok := claim("runner-arm64", arm, "arm64"); ok {
		t.Fatal("an amd64 native task was leased to an arm64-only runner")
	}
	c, ok := claim("runner-amd64", amd, "amd64")
	if !ok || c.Assignment.AssignmentID != assignment.AssignmentID {
		t.Fatalf("the amd64 runner did not get the task: ok=%v claim=%+v", ok, c)
	}
}

// TestNativeTaskNeedsSandboxFeature: a runner that advertises xflow.native
// without the sandbox feature never matches, whatever its arch.
func TestNativeTaskNeedsSandboxFeature(t *testing.T) {
	routing := nativeRouting(t, "amd64")
	noSandbox := []protocol.Capability{{NodeType: "xflow.native", Features: []string{"arch.amd64"}}}
	if MatchCapabilities(noSandbox, routing) {
		t.Fatal("runner without native.sandbox.v1 matched a native task")
	}
	if MatchCapabilities([]protocol.Capability{nativeCap("arm64")}, routing) {
		t.Fatal("arm64 runner matched an amd64 task")
	}
	if !MatchCapabilities([]protocol.Capability{nativeCap("amd64")}, routing) {
		t.Fatal("matching runner did not match")
	}
}

// nativeBodyRouting compiles start -> m (xflow.map whose body holds one native
// node), optionally with m in a co-location group, under a hook that reports
// arch for native nodes, and returns the routing the dispatcher derives for m's
// unit (the map's own task and its batch tasks route on it).
func nativeBodyRouting(t *testing.T, arch string, grouped bool) engine.TaskRouting {
	t.Helper()
	def := &types.WorkflowDef{
		Name: "native-body-arch",
		Nodes: []types.NodeDef{
			{Name: "start", Type: "xflow.start"},
			{Name: "m", Type: "xflow.map", Parameters: map[string]any{
				"items": "$input.rows",
				"body": map[string]any{
					"type": "xflow.subgraph",
					"parameters": map[string]any{
						"nodes": []any{map[string]any{"name": "inner", "type": "xflow.native", "parameters": map[string]any{"mode": "command"}}},
					},
				},
			}},
		},
		Connections: types.Connections{
			"start": {"main": types.PortConnections{Targets: []types.Connection{{Node: "m", Input: "main"}}}},
		},
	}
	want := "m"
	if grouped {
		def.Groups = []types.GroupDef{{Name: "g", Members: []string{"m"}}}
		want = "g"
	}
	g, err := graph.CompileWithOptions(def, graph.CompileOptions{
		NodeFeatures: func(nd types.NodeDef) ([]string, error) {
			if nd.Type != "xflow.native" {
				return nil, nil
			}
			return []string{"native.sandbox.v1", "arch." + arch}, nil
		},
	})
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	units, err := engine.DispatchableUnits(g)
	if err != nil {
		t.Fatalf("DispatchableUnits: %v", err)
	}
	for _, u := range units {
		if u.Name == want {
			return u.Routing
		}
	}
	t.Fatalf("no dispatchable unit %q in %+v", want, units)
	return engine.TaskRouting{}
}

// mapCap is what a runner advertises for xflow.map itself.
var mapCap = protocol.Capability{NodeType: "xflow.map"}

// groupCap is what a runner advertises to host a co-location group.
var groupCap = protocol.Capability{NodeType: engine.GroupNodeType, Features: []string{engine.FeatureGroupExecV1}}

// TestNativeMapBodyIsLeasedOnlyToMatchingArch is TestNativeTaskIsLeasedOnlyToMatchingArch
// for a native node inside a map body, through the same claim path, for the
// map's own task, one of its batch tasks, and a group hosting the map.
func TestNativeMapBodyIsLeasedOnlyToMatchingArch(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name     string
		grouped  bool
		taskType engine.TaskType
		node     string
	}{
		{"map task", false, engine.TaskTypeNodeExec, "m"},
		{"batch task", false, engine.TaskTypeNodeBatch, "m/_batch/0"},
		{"group task", true, engine.TaskTypeGroupExec, "g"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			dir := NewMemoryRunnerDirectory()
			caps := func(feats ...protocol.Capability) []protocol.Capability {
				return append([]protocol.Capability{mapCap, groupCap}, feats...)
			}
			type runner struct {
				id   string
				caps []protocol.Capability
			}
			runners := []runner{
				{"arm64", caps(nativeCap("arm64"))},
				{"no-sandbox", caps(protocol.Capability{NodeType: "xflow.native", Features: []string{"arch.amd64"}})},
				{"no-native", caps()},
				{"amd64", caps(nativeCap("amd64"))},
			}
			sessions := map[string]RunnerSession{}
			for _, r := range runners {
				s, err := dir.Register(ctx, RegisterRunnerRequest{
					RunnerID: r.id, Capacity: 2, Capabilities: r.caps,
					Policy: RunnerPolicy{AllowedNodeTypes: []string{"*"}}, Now: time.Unix(10, 0),
				})
				if err != nil {
					t.Fatalf("Register(%s): %v", r.id, err)
				}
				sessions[r.id] = s
			}
			routing := nativeBodyRouting(t, "amd64", c.grouped)
			assignment := Assignment{
				AssignmentID: "exec-1/" + AssignmentID(c.node),
				Task:         engine.Task{ExecutionID: "exec-1", NodeName: c.node, Type: c.taskType, ActivationID: 1},
				Routing:      routing,
			}
			if ok, err := dir.EnqueueAssignment(ctx, assignment); err != nil || !ok {
				t.Fatalf("EnqueueAssignment ok=%v err=%v", ok, err)
			}
			for _, r := range runners {
				claim, ok, err := dir.ClaimForRunner(ctx, ClaimRequest{
					RunnerID: r.id, SessionID: sessions[r.id].SessionID, Capacity: 2,
					Capabilities: r.caps, Now: time.Unix(11, 0),
				})
				if err != nil {
					t.Fatalf("ClaimForRunner(%s): %v", r.id, err)
				}
				if r.id != "amd64" {
					if ok {
						t.Fatalf("a map body with an amd64 native node was leased to runner %q", r.id)
					}
					continue
				}
				if !ok || claim.Assignment.AssignmentID != assignment.AssignmentID {
					t.Fatalf("the amd64 runner did not get the task: ok=%v claim=%+v", ok, claim)
				}
			}
		})
	}
}
