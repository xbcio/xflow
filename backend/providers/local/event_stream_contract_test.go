package local

import (
	"testing"

	"github.com/xbcio/xflow/backend/internal/statestoretest"
	"github.com/xbcio/xflow/engine"
)

// TestMemoryExecutionEventStreamContract runs the shared resumable event stream
// contract against the in-memory backend: replay, live tailing, Last-Event-ID
// resumption without duplicates, terminal close and the 200-event ring cap.
func TestMemoryExecutionEventStreamContract(t *testing.T) {
	statestoretest.RunExecutionEventStreamContract(t, memoryCapabilityManifest(), func(t *testing.T) statestoretest.ExecutionEventStreamBackend {
		state := New().State()
		return statestoretest.ExecutionEventStreamBackend{
			Store:    state,
			Streamer: state.(engine.ExecutionEventStreamer),
		}
	})
}
