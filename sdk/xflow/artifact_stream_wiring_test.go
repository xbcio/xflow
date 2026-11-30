package xflow

import (
	"bytes"
	"context"
	"io"
	"testing"
	"time"

	"github.com/xbcio/xflow/node"
	"github.com/xbcio/xflow/store"
	"github.com/xbcio/xflow/store/objectstore"
	"github.com/xbcio/xflow/types"
)

// streamProbe streams the artifact named by the node's "digest" parameter
// through Input.ArtifactStream, exactly as ext/native does.
type streamProbe struct {
	digest string
	got    chan []byte
	errs   chan error
	has    chan bool
}

func (*streamProbe) Descriptor() types.Descriptor {
	return types.Descriptor{Type: "test.stream_probe"}
}

func (p *streamProbe) Execute(ctx context.Context, input *types.Input) (*types.Output, error) {
	p.has <- input.HasArtifactStream()
	var buf bytes.Buffer
	err := input.ArtifactStream(ctx, p.digest, &buf)
	p.errs <- err
	p.got <- buf.Bytes()
	return &types.Output{Data: map[string]any{}}, nil
}

// The embedded engine installs the stream resolver on the same path as the code
// resolver: NewLocal's artifact store reaches a handler through
// Input.ArtifactStream, and its digest is verified.
func TestLocalEngineInstallsArtifactStreamResolver(t *testing.T) {
	fs := objectstore.NewFSStore(t.TempDir())
	content := bytes.Repeat([]byte("native-binary"), 100000)
	digest := store.ContentHash(content)
	if _, err := fs.PutObject(context.Background(), store.ObjectKeyForDigest(digest), bytes.NewReader(content), int64(len(content)), objectstore.PutOptions{}); err != nil {
		t.Fatal(err)
	}
	probe := &streamProbe{digest: digest, got: make(chan []byte, 1), errs: make(chan error, 1), has: make(chan bool, 1)}
	eng, err := NewLocal(WithArtifactStore(store.NewArtifactStore(fs, nil)), WithNodes(probe))
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	wf := Workflow("stream-probe")
	start := wf.Node("start", node.Start())
	probeNode := wf.LocalNode("probe", probe)
	wf.Connect(start, probeNode)
	id, err := eng.AddWorkflow(ctx, wf)
	if err != nil {
		t.Fatal(err)
	}
	execID, err := eng.Invoke(ctx, id, Start(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := eng.Wait(ctx, execID); err != nil {
		t.Fatal(err)
	}
	if !<-probe.has {
		t.Fatal("Input.HasArtifactStream is false on the embedded engine")
	}
	if err := <-probe.errs; err != nil {
		t.Fatalf("ArtifactStream: %v", err)
	}
	if got := <-probe.got; !bytes.Equal(got, content) {
		t.Fatalf("streamed %d bytes, want %d", len(got), len(content))
	}
}

// Without a store there is no resolver, and ArtifactStream says so.
func TestLocalEngineWithoutStoreHasNoArtifactStream(t *testing.T) {
	var in types.Input
	if in.HasArtifactStream() {
		t.Fatal("zero Input has a stream resolver")
	}
	if err := in.ArtifactStream(context.Background(), "sha256:x", io.Discard); err != types.ErrArtifactStreamUnavailable {
		t.Fatalf("err = %v", err)
	}
}

// buildRunnerServiceConfig hands the stream resolver to the dispatcher beside
// the code resolver, including when the host overrides the code resolver (the
// override is adapted rather than silently dropped).
func TestRunnerServiceConfigInstallsStreamResolver(t *testing.T) {
	cfg, err := buildRunnerServiceConfig(RunnerConfig{ServerURL: "http://server:8080", Capabilities: []string{"xflow.script"}})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ArtifactCodeResolver == nil || cfg.ArtifactStreamResolver == nil {
		t.Fatalf("default resolvers: code=%v stream=%v; both must be set together",
			cfg.ArtifactCodeResolver != nil, cfg.ArtifactStreamResolver != nil)
	}

	override := func(_ context.Context, digest string) ([]byte, error) { return []byte("bytes:" + digest), nil }
	cfg, err = buildRunnerServiceConfig(RunnerConfig{ServerURL: "http://server:8080", Capabilities: []string{"xflow.script"}},
		WithRunnerArtifactResolver(override))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ArtifactStreamResolver == nil {
		t.Fatal("an overridden code resolver left the dispatcher without a stream resolver")
	}
	var buf bytes.Buffer
	if err := cfg.ArtifactStreamResolver(context.Background(), "d1", &buf); err != nil || buf.String() != "bytes:d1" {
		t.Fatalf("adapted stream resolver: %q, %v", buf.String(), err)
	}
}
