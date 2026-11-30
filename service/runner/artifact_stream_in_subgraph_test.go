package runner

import (
	"bytes"
	"context"
	"io"
	"testing"
	"time"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/engine/graph"
	"github.com/xbcio/xflow/execution"
	"github.com/xbcio/xflow/store"
	"github.com/xbcio/xflow/types"
)

// streamProbeNode is a member node that reads its artifact through
// Input.ArtifactStream, the way xflow.native does, and reports the byte count.
type streamProbeNode struct{}

func (streamProbeNode) Descriptor() types.Descriptor {
	return types.Descriptor{Type: "test.stream_probe", Kind: types.NodeKindAction}
}

func (streamProbeNode) Execute(ctx context.Context, in *types.Input) (*types.Output, error) {
	if !in.HasArtifactStream() {
		return nil, types.NewPermanentError("probe.no_stream", "no artifact stream resolver reached this node")
	}
	var buf bytes.Buffer
	if err := in.ArtifactStream(ctx, in.Params["digest"].(string), &buf); err != nil {
		return nil, types.NewPermanentError("probe.stream", err.Error())
	}
	return &types.Output{Data: map[string]any{"n": float64(buf.Len())}}, nil
}

func streamProbePackage(digest string) *graph.SubgraphPackage {
	pkg := scriptMemberPackage(digest)
	pkg.Def.Nodes[0].Type = "test.stream_probe"
	pkg.Def.Nodes[0].Parameters = map[string]any{"digest": digest}
	pkg.Requirements = []graph.Requirement{{NodeType: "test.stream_probe", NodeVersion: 1}}
	return pkg
}

// The stream resolver travels the same chain as the code resolver: a group
// member and a batch-lease body member both reach it.
func TestGroupAndSubgraphRuntimesInstallStreamResolver(t *testing.T) {
	content := bytes.Repeat([]byte("x"), 12345)
	digest := store.ContentHash(content)
	resolve := func(_ context.Context, want string, w io.Writer) error {
		if want != digest {
			t.Errorf("stream resolver asked for %q, want %q", want, digest)
		}
		_, err := w.Write(content)
		return err
	}

	t.Run("group", func(t *testing.T) {
		reg := execution.NewRegistry()
		reg.RegisterGlobal("test.stream_probe", streamProbeNode{})
		rt := NewGroupRuntime(reg, NewPackageCache(PackageCacheConfig{MaxEntries: 4}),
			WithSuspendDisabled(), WithGroupArtifactStreamResolver(func(ctx context.Context, d string, w io.Writer) error { return resolve(ctx, d, w) }))
		res := runGroupPackage(t, rt, streamProbePackage(digest), &types.Input{Data: map[string]any{}})
		if res.Outcome != engine.GroupOutcomeSuccess {
			t.Fatalf("outcome = %s, error = %q", res.Outcome, res.Error)
		}
		if got := asFloatForTest(res.Exits[0].Data["n"]); got != float64(len(content)) {
			t.Fatalf("probe streamed %v bytes, want %d", res.Exits[0].Data["n"], len(content))
		}
	})

	t.Run("subgraph", func(t *testing.T) {
		reg := execution.NewRegistry()
		reg.RegisterGlobal("test.stream_probe", streamProbeNode{})
		rt := NewSubgraphRuntime(reg, NewPackageCache(PackageCacheConfig{MaxEntries: 4}),
			WithSubgraphArtifactStreamResolver(func(ctx context.Context, d string, w io.Writer) error { return resolve(ctx, d, w) }))
		pkg := streamProbePackage(digest)
		pkg.GroupName = "m/body"
		pkg.Def.Name = "m/body"
		hash, err := graph.ComputePackageHash(pkg)
		if err != nil {
			t.Fatal(err)
		}
		items := []any{map[string]any{"n": 3.0}}
		lease := &engine.TaskLease{
			LeaseID: engine.LeaseID("lease-stream"), LeaseToken: engine.LeaseToken("token-stream"), Attempt: 1,
			Task:     engine.Task{ExecutionID: types.ExecutionID("exec-stream"), NodeName: "m/_batch/0", Type: engine.TaskTypeNodeBatch},
			NodeType: "xflow.map",
			SubgraphPayload: &engine.SubgraphLeasePayload{
				ProtocolVersion: 1, ParentNode: "m", PackageHash: hash, Package: pkg,
				BatchIndex: 0, BatchSize: 1, Items: items, AllItems: items,
			},
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		out, err := rt.Execute(ctx, lease)
		if err != nil || out.Error != nil {
			t.Fatalf("execute batch: err=%v out.Error=%v", err, out.Error)
		}
		rows, _ := out.Output.Data["items"].([]any)
		if len(rows) != 1 {
			t.Fatalf("items = %#v", out.Output.Data)
		}
	})
}
