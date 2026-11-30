package execution

import (
	"bytes"
	"context"
	"io"
	"sync"
	"testing"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/types"
)

// streamRecordingHandler streams a digest through Input.ArtifactStream and
// records what it saw.
type streamRecordingHandler struct {
	mu  sync.Mutex
	has bool
	got []byte
	err error
}

func (h *streamRecordingHandler) Descriptor() types.Descriptor {
	return types.Descriptor{Type: "test.stream-probe"}
}

func (h *streamRecordingHandler) Execute(ctx context.Context, in *types.Input) (*types.Output, error) {
	var buf bytes.Buffer
	err := in.ArtifactStream(ctx, "sha256:abc", &buf)
	h.mu.Lock()
	defer h.mu.Unlock()
	h.has, h.got, h.err = in.HasArtifactStream(), buf.Bytes(), err
	return &types.Output{}, nil
}

func executeStreamProbe(t *testing.T, opts ...RunnerOption) *streamRecordingHandler {
	t.Helper()
	rec := &streamRecordingHandler{}
	runner := NewRunner(singleHandlerRegistry{handler: rec}, opts...)
	lease := &engine.TaskLease{
		Task:     engine.Task{ExecutionID: "exec-stream", NodeName: "probe"},
		Input:    &types.Input{ExecutionID: "exec-stream", NodeName: "probe"},
		NodeType: "test.stream-probe",
	}
	if _, err := runner.Execute(context.Background(), lease); err != nil {
		t.Fatalf("Execute() error = %v", err)
	}
	return rec
}

func TestRunner_WithArtifactStreamResolverAttachesToInput(t *testing.T) {
	rec := executeStreamProbe(t, WithArtifactStreamResolver(func(_ context.Context, digest string, w io.Writer) error {
		_, err := io.WriteString(w, "bytes of "+digest)
		return err
	}))
	if !rec.has || rec.err != nil || string(rec.got) != "bytes of sha256:abc" {
		t.Fatalf("has=%v err=%v got=%q", rec.has, rec.err, rec.got)
	}
}

func TestRunner_WithoutArtifactStreamResolverReportsUnavailable(t *testing.T) {
	rec := executeStreamProbe(t)
	if rec.has || rec.err != types.ErrArtifactStreamUnavailable {
		t.Fatalf("has=%v err=%v, want false and ErrArtifactStreamUnavailable", rec.has, rec.err)
	}
}
