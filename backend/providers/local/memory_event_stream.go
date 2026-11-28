package local

import (
	"context"
	"fmt"
	"time"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/types"
)

// memoryEventStreamMax is the ring capacity of one execution's event log. It
// mirrors the distributed backend's `MAXLEN ~ 200`: a reconnecting client can
// replay the recent tail, and an older Last-Event-ID is answered from the
// oldest retained event rather than from an unbounded history.
const memoryEventStreamMax = 200

// memoryEventStreamPollInterval is how often a waiting stream re-checks the
// execution's status when no append notification arrives. Appends are what
// normally wake it; this is the terminal-status backstop for a status write
// whose stream event was never appended (for example an execution terminalized
// by a store method rather than by the engine).
const memoryEventStreamPollInterval = 50 * time.Millisecond

// memoryEventStreamTerminalGrace is how long a stream keeps polling after it
// observes a terminal execution status without having delivered a terminal
// event. The engine appends that event immediately after the status write, so
// this only covers the tiny window between the two and a backend transition
// that produced no event at all.
const memoryEventStreamTerminalGrace = 200 * time.Millisecond

// memoryStreamEvent pairs a public event with its monotonic per-stream
// sequence number. The sequence is what a cursor compares against: stream IDs
// are opaque to clients, and an evicted id must not turn into a false replay
// from the middle of the ring.
type memoryStreamEvent struct {
	seq   uint64
	event engine.ExecutionStreamEvent
}

// memoryEventStream is one execution's bounded event log plus its append
// broadcast channel. It is guarded by memoryState.mu.
type memoryEventStream struct {
	events     []memoryStreamEvent
	nextSeq    uint64
	lastMillis int64
	notify     chan struct{}
	closed     bool
}

func newMemoryEventStream() *memoryEventStream {
	return &memoryEventStream{notify: make(chan struct{})}
}

// AppendExecutionEvent implements engine.ExecutionEventStreamer.
func (s *memoryState) AppendExecutionEvent(_ context.Context, event engine.ExecutionStreamEvent) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	stream := s.eventStreams[event.ExecutionID]
	if stream == nil {
		stream = newMemoryEventStream()
		s.eventStreams[event.ExecutionID] = stream
	}
	now := time.Now().UTC()
	millis := now.UnixMilli()
	if millis < stream.lastMillis {
		millis = stream.lastMillis
	}
	stream.lastMillis = millis
	stream.nextSeq++
	event.ID = fmt.Sprintf("%d-%d", millis, stream.nextSeq)
	if event.Timestamp.IsZero() {
		event.Timestamp = now
	}
	stream.events = append(stream.events, memoryStreamEvent{seq: stream.nextSeq, event: event})
	if len(stream.events) > memoryEventStreamMax {
		stream.events = stream.events[len(stream.events)-memoryEventStreamMax:]
	}
	if event.IsTerminalExecution() {
		stream.closed = true
	}
	// Broadcast to every waiter by replacing the channel. Closing wakes all
	// current waiters without sending a value each.
	close(stream.notify)
	stream.notify = make(chan struct{})
	return event.ID, nil
}

// StreamExecutionEvents implements engine.ExecutionEventStreamer.
func (s *memoryState) StreamExecutionEvents(ctx context.Context, id types.ExecutionID, lastEventID string) (<-chan engine.ExecutionStreamEvent, error) {
	out := make(chan engine.ExecutionStreamEvent, 64)
	cursor := uint64(0)
	if lastEventID != "" {
		s.mu.Lock()
		if stream := s.eventStreams[id]; stream != nil {
			for _, entry := range stream.events {
				if entry.event.ID == lastEventID {
					cursor = entry.seq + 1
					break
				}
			}
		}
		s.mu.Unlock()
	}
	go s.runExecutionEventStream(ctx, id, cursor, out)
	return out, nil
}

// runExecutionEventStream replays from cursor and tails appends until the
// terminal event is delivered (or a terminal status is observed and its grace
// expires) or ctx is done. It owns out and closes it on every exit path.
func (s *memoryState) runExecutionEventStream(ctx context.Context, id types.ExecutionID, cursor uint64, out chan<- engine.ExecutionStreamEvent) {
	defer close(out)
	var terminalSince time.Time
	for {
		s.mu.Lock()
		stream := s.eventStreams[id]
		var pending []memoryStreamEvent
		var notify chan struct{}
		closed := false
		terminalNow := false
		if stream != nil {
			for _, entry := range stream.events {
				if entry.seq >= cursor {
					pending = append(pending, entry)
				}
			}
			notify = stream.notify
			closed = stream.closed
		}
		if len(pending) == 0 && !closed {
			if entry, ok := s.executions[id]; ok && types.IsTerminalExecutionStatus(entry.snap.Status) {
				terminalNow = true
			}
		}
		s.mu.Unlock()

		for _, entry := range pending {
			cursor = entry.seq + 1
			select {
			case out <- entry.event:
			case <-ctx.Done():
				return
			}
		}
		if closed {
			return
		}
		if terminalNow {
			if terminalSince.IsZero() {
				terminalSince = time.Now()
			}
			if time.Since(terminalSince) >= memoryEventStreamTerminalGrace {
				return
			}
		} else {
			terminalSince = time.Time{}
		}

		timer := time.NewTimer(memoryEventStreamPollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-notify:
			timer.Stop()
		case <-timer.C:
		}
	}
}
