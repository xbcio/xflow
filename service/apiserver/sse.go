package apiserver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"sync"
	"time"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/types"
)

// DefaultSSE* are the connection bounds of the execution event stream. They
// are deliberately separate from the execute inflight pool: an SSE connection
// is a long-lived read, and letting a handful of them occupy the submission
// pool is exactly the starvation the dedicated guard exists to prevent.
const (
	DefaultSSEMaxPerNamespace = 32
	DefaultSSEMaxPerReplica   = 512
	DefaultSSEMaxLifetime     = 10 * time.Minute
)

const (
	// sseKeepaliveInterval is well below the HTTP server's WriteTimeout; each
	// keepalive also refreshes the per-write deadline.
	sseKeepaliveInterval = 15 * time.Second
	// sseWriteTimeout bounds one frame write. A client that stops reading is
	// disconnected rather than pinning a goroutine forever.
	sseWriteTimeout = 30 * time.Second
)

// SSELimits configures the execution event stream guard. Zero values take the
// DefaultSSE* bounds; a negative MaxPerReplica disables the connection guard
// and a negative MaxLifetime removes the per-connection lifetime cap.
type SSELimits struct {
	MaxPerNamespace int
	MaxPerReplica   int
	MaxLifetime     time.Duration
}

func normalizeSSELimits(l SSELimits) SSELimits {
	if l.MaxPerNamespace == 0 {
		l.MaxPerNamespace = DefaultSSEMaxPerNamespace
	}
	if l.MaxPerReplica == 0 {
		l.MaxPerReplica = DefaultSSEMaxPerReplica
	}
	if l.MaxLifetime == 0 {
		l.MaxLifetime = DefaultSSEMaxLifetime
	}
	return l
}

// WithSSELimits overrides the execution event stream bounds.
func WithSSELimits(limits SSELimits) Option {
	return func(s *APIServer) { s.sseLimits = limits }
}

// sseGuard bounds how many SSE connections one replica serves, per namespace
// and in total, independent of inflightGuard.
type sseGuard struct {
	mu          sync.Mutex
	max         int
	perNSMax    int
	total       int
	perNS       map[string]int
	maxLifetime time.Duration
}

func newSSEGuard(limits SSELimits) *sseGuard {
	limits = normalizeSSELimits(limits)
	g := &sseGuard{
		max:         limits.MaxPerReplica,
		perNSMax:    limits.MaxPerNamespace,
		perNS:       make(map[string]int),
		maxLifetime: limits.MaxLifetime,
	}
	if limits.MaxPerReplica < 0 {
		g.max = 0 // guard disabled
	}
	if g.perNSMax <= 0 || (g.max > 0 && g.perNSMax > g.max) {
		g.perNSMax = g.max
	}
	return g
}

func (g *sseGuard) acquire(ns string) bool {
	if g == nil || g.max <= 0 {
		return true
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.total >= g.max || (g.perNSMax > 0 && g.perNS[ns] >= g.perNSMax) {
		return false
	}
	g.total++
	g.perNS[ns]++
	return true
}

func (g *sseGuard) release(ns string) {
	if g == nil || g.max <= 0 {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.total--
	g.perNS[ns]--
	if g.perNS[ns] <= 0 {
		delete(g.perNS, ns)
	}
}

func (g *sseGuard) lifetime() time.Duration {
	if g == nil {
		return DefaultSSEMaxLifetime
	}
	return g.maxLifetime
}

// acquireSSE takes one stream slot for the request's namespace. A full quota
// is a 429 (not a 503): unlike a saturated replica, a stream quota is a
// per-tenant fairness limit the caller can retry.
func (m *workflowControlModule) acquireSSE(w http.ResponseWriter, r *http.Request) (release func(), ok bool) {
	ns := string(namespace.FromContext(r.Context()))
	if !m.sse.acquire(ns) {
		w.Header().Set("Retry-After", "1")
		writeFail(w, r, http.StatusTooManyRequests, "sse_limit_exceeded", "too many event stream connections")
		return nil, false
	}
	return func() { m.sse.release(ns) }, true
}

// eventIDPattern is the accepted Last-Event-ID shape for both backends: a
// Redis Stream id (`<ms>-<seq>`) and the in-memory backend's monotonic id share
// it. Anything else is refused before it can reach XRANGE as an invalid bound.
var eventIDPattern = regexp.MustCompile(`^[0-9]+-[0-9]+$`)

func lastEventIDFor(r *http.Request) (string, bool) {
	id := r.Header.Get("Last-Event-ID")
	if id == "" {
		id = r.URL.Query().Get("last_event_id")
	}
	if id == "" {
		return "", true
	}
	if len(id) > 128 || !eventIDPattern.MatchString(id) {
		return "", false
	}
	return id, true
}

// executionEventStreamer is the optional engine capability behind the SSE
// route. It is asserted at the handler rather than added to
// control.EngineFacade so the runner-protocol facade (and its many test fakes)
// does not have to implement a read-only user-face capability it never serves.
type executionEventStreamer interface {
	StreamExecutionEvents(ctx context.Context, id types.ExecutionID, lastEventID string) (<-chan engine.ExecutionStreamEvent, error)
}

func (m *workflowControlModule) handleExecutionEventsByID(w http.ResponseWriter, r *http.Request) {
	m.handleExecutionEvents(w, r, types.ExecutionID(r.PathValue("id")))
}

func (m *workflowControlModule) streamExecutionEvents(ctx context.Context, id types.ExecutionID, lastEventID string) (<-chan engine.ExecutionStreamEvent, error) {
	streamer, ok := m.eng.(executionEventStreamer)
	if !ok {
		return nil, engine.ErrStreamingUnsupported
	}
	return streamer.StreamExecutionEvents(ctx, id, lastEventID)
}

// handleExecutionEvents streams GET /v1/executions/{id}/events as Server-Sent
// Events. It deliberately does not use the execute inflight pool; the
// dedicated sseGuard bounds it, and its lifetime is bounded independently of
// http.Server.WriteTimeout by refreshing the per-write deadline.
func (m *workflowControlModule) handleExecutionEvents(w http.ResponseWriter, r *http.Request, id types.ExecutionID) {
	lastEventID, ok := lastEventIDFor(r)
	if !ok {
		writeFail(w, r, http.StatusBadRequest, "last_event_id_invalid", "last event id is not a stream id")
		return
	}

	// Namespace isolation + AllowedWorkflows. Loading the status-only detail
	// first also makes an unknown id a 404 rather than an idle stream, and it
	// is the same read restrictExecution performs for a restricted principal.
	detail, err := m.eng.InspectStatus(r.Context(), id)
	if err != nil {
		writeExecEngineFail(w, r, err)
		return
	}
	if !executionAllowedByRequest(r, string(detail.WorkflowID)) {
		writeExecutionNotAllowed(w, r)
		return
	}

	release, ok := m.acquireSSE(w, r)
	if !ok {
		return
	}
	defer release()

	streamCtx, cancel := context.WithCancel(r.Context())
	defer cancel()
	lifetime := m.sse.lifetime()
	if lifetime > 0 {
		timer := time.AfterFunc(lifetime, cancel)
		defer timer.Stop()
	}
	// Shutdown broadcast: ask every open stream to leave BEFORE the HTTP server
	// begins its drain, so httpSrv.Shutdown is never held open by a healthy
	// keepalive connection.
	if shutdown := m.shutdownCh; shutdown != nil {
		go func() {
			select {
			case <-shutdown:
				cancel()
			case <-streamCtx.Done():
			}
		}()
	}

	events, err := m.streamExecutionEvents(streamCtx, id, lastEventID)
	if err != nil {
		switch {
		case errors.Is(err, engine.ErrStreamingUnsupported):
			writeFail(w, r, http.StatusNotImplemented, "streaming_unsupported", "execution event streaming is not available on this server")
		case errors.Is(err, engine.ErrExecutionNotFound), errors.Is(err, engine.ErrExecutionInactive):
			writeFail(w, r, http.StatusNotFound, "execution_not_found", "execution not found")
		default:
			writeFail(w, r, http.StatusInternalServerError, "internal_error", "internal server error")
		}
		return
	}

	// SSE headers only after every refusal has been answered: once the status
	// line is written the response is no longer a JSON envelope.
	headers := w.Header()
	headers.Set("Content-Type", "text/event-stream; charset=utf-8")
	headers.Set("Cache-Control", "no-cache")
	headers.Set("X-Accel-Buffering", "no")
	if rid := sanitizeRequestID(r.Header.Get("X-Request-Id")); rid != "" {
		headers.Set("X-Request-Id", rid)
	}
	rc := http.NewResponseController(w)
	extendSSEWriteDeadline(rc)
	w.WriteHeader(http.StatusOK)
	// Flush the headers now: a client should see the stream open even if the
	// first event is not due for a while.
	if err := rc.Flush(); err != nil {
		return
	}

	for {
		select {
		case event, open := <-events:
			if !open {
				return
			}
			if err := writeSSEFrame(w, rc, event); err != nil {
				return
			}
			if event.IsTerminalExecution() {
				return
			}
		case <-streamCtx.Done():
			return
		case <-time.After(sseKeepaliveInterval):
			if err := writeSSEKeepalive(w, rc); err != nil {
				return
			}
		}
	}
}

func extendSSEWriteDeadline(rc *http.ResponseController) {
	// ErrNotSupported is expected on HTTP/2, where the server owns flow
	// control and there is no per-write deadline to extend.
	_ = rc.SetWriteDeadline(time.Now().Add(sseWriteTimeout))
}

func writeSSEFrame(w http.ResponseWriter, rc *http.ResponseController, event engine.ExecutionStreamEvent) error {
	payload, err := json.Marshal(event)
	if err != nil {
		return err
	}
	extendSSEWriteDeadline(rc)
	if _, err := fmt.Fprintf(w, "id: %s\nevent: %s\ndata: %s\n\n", event.ID, event.Type, payload); err != nil {
		return err
	}
	return rc.Flush()
}

func writeSSEKeepalive(w http.ResponseWriter, rc *http.ResponseController) error {
	extendSSEWriteDeadline(rc)
	if _, err := fmt.Fprint(w, ": keepalive\n\n"); err != nil {
		return err
	}
	return rc.Flush()
}
