package rstate

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/types"
)

const (
	// executionEventStreamMaxLen bounds one execution's event log. A client
	// that reconnects with a Last-Event-ID older than the retained tail is
	// answered from the oldest retained event; the history is an observation
	// convenience, not an audit log.
	executionEventStreamMaxLen = 200
	// executionEventStreamPollInterval is the tail cadence while idle. Redis
	// Streams have no portable blocking read in miniredis, so the stream polls
	// the bounded log; 100ms keeps a live event visible without a busy loop.
	executionEventStreamPollInterval = 100 * time.Millisecond
	// executionEventStreamTerminalGrace covers the tiny window between the
	// authoritative terminal status write and the engine's terminal event
	// append (and the case where no terminal event was ever appended).
	executionEventStreamTerminalGrace = 300 * time.Millisecond
)

// AppendExecutionEvent implements engine.ExecutionEventStreamer over a bounded
// Redis Stream (`MAXLEN ~ 200`). The append is deliberately best-effort at the
// engine layer; this method still reports its own failure so a direct caller
// can observe it.
func (s *Store) AppendExecutionEvent(ctx context.Context, event engine.ExecutionStreamEvent) (string, error) {
	t := namespace.FromContext(ctx)
	key := eventsKey(t, event.ExecutionID)
	if event.Timestamp.IsZero() {
		event.Timestamp = time.Now().UTC()
	}

	values := map[string]any{
		"type":         string(event.Type),
		"execution_id": string(event.ExecutionID),
		"node":         event.Node,
		"status":       event.Status,
		"attempt":      strconv.Itoa(event.Attempt),
		"port":         event.Port,
		"error":        event.Error,
		"error_kind":   string(event.ErrorKind),
		"error_code":   event.ErrorCode,
		"timestamp":    event.Timestamp.UTC().Format(time.RFC3339Nano),
	}
	if event.Retryable != nil {
		values["retryable"] = strconv.FormatBool(*event.Retryable)
	}

	ttl := s.getExecTTL(ctx, event.ExecutionID)
	// A terminal execution.status event is appended after the terminal status
	// write, which is where completion-time shortening may already have reduced
	// the execution's keys to the transient completion TTL. Re-extending the
	// log to the ACTIVE TTL here would undo that shortening.
	if event.IsTerminalExecution() && s.isTransient(ctx, event.ExecutionID) {
		if completion := s.getTransientCompletionTTL(ctx, event.ExecutionID); completion > 0 {
			ttl = completion
		}
	}

	pipe := s.rdb.Pipeline()
	add := pipe.XAdd(ctx, &redis.XAddArgs{
		Stream: key,
		MaxLen: executionEventStreamMaxLen,
		Approx: true,
		Values: values,
	})
	if ttl > 0 {
		pipe.Expire(ctx, key, ttl)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return "", fmt.Errorf("append execution event %q: %w", event.ExecutionID, err)
	}
	return add.Val(), nil
}

// StreamExecutionEvents implements engine.ExecutionEventStreamer.
//
// It replays strictly after lastEventID (Redis' exclusive `(id` range bound),
// then tails the bounded log until it delivers the terminal execution event, a
// terminal status is observed and the grace elapses, or ctx is done. The
// returned channel is always closed on exit.
func (s *Store) StreamExecutionEvents(ctx context.Context, id types.ExecutionID, lastEventID string) (<-chan engine.ExecutionStreamEvent, error) {
	out := make(chan engine.ExecutionStreamEvent, 64)
	key := eventsKey(namespace.FromContext(ctx), id)
	go s.runExecutionEventStream(ctx, id, key, lastEventID, out)
	return out, nil
}

func (s *Store) runExecutionEventStream(ctx context.Context, id types.ExecutionID, key, lastEventID string, out chan<- engine.ExecutionStreamEvent) {
	defer close(out)

	cursor := lastEventID
	var terminalSince time.Time
	for {
		events, err := s.rangeExecutionEvents(ctx, key, cursor)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			// A transient Redis error must not silently truncate a live stream:
			// keep the connection open and retry on the next tick.
			select {
			case <-ctx.Done():
				return
			case <-time.After(executionEventStreamPollInterval):
			}
			continue
		}

		terminalEvent := false
		for _, event := range events {
			cursor = event.ID
			if event.IsTerminalExecution() {
				terminalEvent = true
			}
			select {
			case out <- event:
			case <-ctx.Done():
				return
			}
		}
		if terminalEvent {
			return
		}

		status, found, statusErr := s.GetExecutionStatus(ctx, id)
		switch {
		case statusErr != nil:
			if ctx.Err() != nil {
				return
			}
			// Treat an unreadable status as non-terminal: the retry below keeps
			// the stream alive rather than reporting a premature end.
		case !found:
			// No execution record. Deliver the retained backlog (if any) and
			// then stop: nothing can produce more events.
			if len(events) == 0 {
				return
			}
			if terminalSince.IsZero() {
				terminalSince = time.Now()
			}
		case types.IsTerminalExecutionStatus(status):
			if terminalSince.IsZero() {
				terminalSince = time.Now()
			}
		default:
			terminalSince = time.Time{}
		}
		if !terminalSince.IsZero() && time.Since(terminalSince) >= executionEventStreamTerminalGrace {
			return
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(executionEventStreamPollInterval):
		}
	}
}

// rangeExecutionEvents reads the log strictly after cursor. An empty cursor
// starts at the oldest retained event; otherwise the exclusive `(id` bound is
// what makes a Last-Event-ID reconnect free of duplicates.
func (s *Store) rangeExecutionEvents(ctx context.Context, key, cursor string) ([]engine.ExecutionStreamEvent, error) {
	start := "-"
	if cursor != "" {
		start = "(" + cursor
	}
	messages, err := s.rdb.XRange(ctx, key, start, "+").Result()
	if err != nil && err != redis.Nil {
		return nil, err
	}
	events := make([]engine.ExecutionStreamEvent, 0, len(messages))
	for _, message := range messages {
		events = append(events, decodeExecutionStreamEvent(message))
	}
	return events, nil
}

func decodeExecutionStreamEvent(message redis.XMessage) engine.ExecutionStreamEvent {
	event := engine.ExecutionStreamEvent{
		ID:          message.ID,
		Type:        engine.ExecutionStreamEventType(streamField(message, "type")),
		ExecutionID: types.ExecutionID(streamField(message, "execution_id")),
		Node:        streamField(message, "node"),
		Status:      streamField(message, "status"),
		Port:        streamField(message, "port"),
		Error:       streamField(message, "error"),
		ErrorKind:   types.ErrorKind(streamField(message, "error_kind")),
		ErrorCode:   streamField(message, "error_code"),
	}
	if attempt, err := strconv.Atoi(streamField(message, "attempt")); err == nil {
		event.Attempt = attempt
	}
	if raw := streamField(message, "retryable"); raw != "" {
		if retryable, err := strconv.ParseBool(raw); err == nil {
			event.Retryable = &retryable
		}
	}
	if raw := streamField(message, "timestamp"); raw != "" {
		if ts, err := time.Parse(time.RFC3339Nano, raw); err == nil {
			event.Timestamp = ts
		}
	}
	return event
}

// streamField coerces one Redis Stream field to a string. Redis returns bulk
// strings, but a test double or a future encoding may hand back another scalar.
func streamField(message redis.XMessage, name string) string {
	value, ok := message.Values[name]
	if !ok || value == nil {
		return ""
	}
	if text, ok := value.(string); ok {
		return text
	}
	return fmt.Sprint(value)
}
