package rstate

import (
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/xbcio/xflow/backend/internal/statestoretest"
)

// TestMiniredisExecutionEventStreamContract runs the shared resumable event
// stream contract against the Redis Stream backend under miniredis, including
// the exclusive `(Last-Event-ID` resume bound and the MAXLEN ~ 200 tail.
func TestMiniredisExecutionEventStreamContract(t *testing.T) {
	statestoretest.RunExecutionEventStreamContract(t, rstateCapabilityManifest(), func(t *testing.T) statestoretest.ExecutionEventStreamBackend {
		srv, err := miniredis.Run()
		if err != nil {
			t.Fatalf("miniredis.Run() error = %v", err)
		}
		t.Cleanup(srv.Close)
		rdb := redis.NewClient(&redis.Options{Addr: srv.Addr()})
		t.Cleanup(func() { _ = rdb.Close() })
		state := New(rdb, nil, time.Minute)
		return statestoretest.ExecutionEventStreamBackend{
			Store:    state,
			Streamer: state,
		}
	})
}
