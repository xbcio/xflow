package engine

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"strings"
	"time"

	"github.com/xbcio/xflow/engine/graph"
	"github.com/xbcio/xflow/types"
)

// sensitiveDiagnosticKeyFragments are the case-insensitive key fragments whose
// values are removed from a resolved-input snapshot. They are fragments rather
// than exact names on purpose: `Authorization`, `X-Api-Key`, `client_secret`,
// `access_token` and `smtp_password` are all the same class of value, and a
// list of exact names is a list that misses the next spelling.
var sensitiveDiagnosticKeyFragments = []string{
	"header",
	"authorization",
	"authentication",
	"credential",
	"secret",
	"token",
	"password",
	"passwd",
	"api_key",
	"apikey",
	"access_key",
	"private_key",
	"client_key",
	"cookie",
	"dsn",
	"session",
}

// IsSensitiveDiagnosticKey reports whether a parameter key names credential or
// transport-auth material that must never appear in a diagnostic snapshot.
func IsSensitiveDiagnosticKey(key string) bool {
	lower := strings.ToLower(strings.TrimSpace(key))
	if lower == "" {
		return false
	}
	for _, fragment := range sensitiveDiagnosticKeyFragments {
		if strings.Contains(lower, fragment) {
			return true
		}
	}
	return false
}

// SafeURLString strips userinfo, the query string and the fragment from a URL
// before it is written into a diagnostic snapshot.
//
// A URL's query is where API keys, signed parameters and one-time tokens live;
// its userinfo is where basic-auth credentials live. Keeping the scheme, host
// and path preserves the diagnostic value ("which endpoint was called") while
// removing the parts that are secrets. A value that is not an absolute URL is
// returned unchanged, because treating arbitrary strings as URLs would corrupt
// ordinary parameters.
func SafeURLString(raw string) string {
	if !strings.Contains(raw, "://") {
		return raw
	}
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return raw
	}
	parsed.User = nil
	parsed.RawQuery = ""
	parsed.ForceQuery = false
	parsed.Fragment = ""
	return parsed.String()
}

// SanitizeResolvedInput returns a scrubbed, deterministic copy of a node's
// resolved parameters. Secret/auth keys are removed (never redacted to a
// placeholder: a placeholder still proves a value existed), URL values lose
// their userinfo and query string, and nested maps/slices are scrubbed
// recursively. The input map is not mutated.
func SanitizeResolvedInput(input map[string]any) map[string]any {
	if input == nil {
		return nil
	}
	clean := make(map[string]any, len(input))
	for key, value := range input {
		if IsSensitiveDiagnosticKey(key) {
			continue
		}
		clean[key] = sanitizeDiagnosticValue(value)
	}
	return clean
}

func sanitizeDiagnosticValue(value any) any {
	switch v := value.(type) {
	case string:
		return SafeURLString(v)
	case map[string]any:
		return SanitizeResolvedInput(v)
	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = sanitizeDiagnosticValue(item)
		}
		return out
	case []string:
		out := make([]string, len(v))
		for i, item := range v {
			out[i] = SafeURLString(item)
		}
		return out
	default:
		return value
	}
}

// BoundResolvedInput caps a sanitized input snapshot at
// MaxDiagnosticSnapshotBytes of JSON. A payload over the cap is replaced by
// the documented truncation summary rather than served partially, so a caller
// never sees a JSON object that silently appears complete.
func BoundResolvedInput(input map[string]any) map[string]any {
	if input == nil {
		return nil
	}
	encoded, err := json.Marshal(input)
	if err != nil {
		return map[string]any{"_truncated": true, "original_bytes": 0}
	}
	if len(encoded) <= MaxDiagnosticSnapshotBytes {
		return input
	}
	return map[string]any{
		"_truncated":     true,
		"original_bytes": len(encoded),
	}
}

// CapNodeAttemptHistory keeps the newest MaxDiagnosticAttempts entries and
// enforces the serialized size ceiling by dropping the oldest entries first.
func CapNodeAttemptHistory(history []NodeAttemptSummary) []NodeAttemptSummary {
	if len(history) == 0 {
		return nil
	}
	if len(history) > MaxDiagnosticAttempts {
		history = history[len(history)-MaxDiagnosticAttempts:]
	}
	out := append([]NodeAttemptSummary(nil), history...)
	for len(out) > 0 {
		encoded, err := json.Marshal(out)
		if err == nil && len(encoded) <= MaxDiagnosticSnapshotBytes {
			return out
		}
		out = out[1:]
	}
	return nil
}

// diagnosticsStore returns the optional backend capability when diagnostic
// snapshots are enabled. When the option is off it returns false WITHOUT
// touching the state store, which is what keeps the hot path at zero extra
// reads/writes.
func (e *Engine) diagnosticsStore() (DiagnosticSnapshotStore, bool) {
	if e == nil || !e.diagnosticSnapshots {
		return nil, false
	}
	store, ok := e.state.(DiagnosticSnapshotStore)
	if !ok {
		return nil, false
	}
	return store, true
}

// captureDiagnosticInput persists one node's sanitized resolved parameters.
// It is best effort: diagnostics may never decide whether a lease is issued.
func (e *Engine) captureDiagnosticInput(ctx context.Context, t *Task, g *graph.Graph, input *types.Input) {
	store, ok := e.diagnosticsStore()
	if !ok || t == nil || input == nil || len(input.Params) == 0 {
		return
	}
	if !diagnosticInputAllowed(g, t.NodeName) {
		return
	}
	_ = store.SaveNodeInput(ctx, t.ExecutionID, t.NodeName, BoundResolvedInput(SanitizeResolvedInput(input.Params)))
}

// captureDiagnosticAttempt appends one runner result to a node's bounded
// attempt history. Best effort by the same rule as captureDiagnosticInput.
func (e *Engine) captureDiagnosticAttempt(ctx context.Context, lease *TaskLease, result TaskResult) {
	store, ok := e.diagnosticsStore()
	if !ok || lease == nil {
		return
	}
	summary := NodeAttemptSummary{Attempt: lease.Attempt}
	if !lease.IssuedAt.IsZero() {
		started := lease.IssuedAt.UTC()
		summary.StartedAt = &started
	}
	finished := time.Now().UTC()
	switch {
	case result.Suspend != nil:
		summary.Status = types.NodeStatusSuspended
		summary.FinishedAt = nil
	case result.Error != nil:
		summary.Status = types.NodeStatusFailed
		summary.FinishedAt = &finished
		summary.Error = result.Error.Error()
		var classified *types.ClassifiedError
		if errors.As(result.Error, &classified) && classified != nil {
			summary.ErrorKind = classified.Kind
			summary.ErrorCode = classified.Code
			retryable := classified.Retryable && !classified.Permanent
			summary.Retryable = &retryable
		}
	default:
		summary.Status = types.NodeStatusSuccess
		summary.FinishedAt = &finished
	}
	if result.Output != nil {
		summary.Port = result.Output.Port
	}
	_ = store.AppendNodeAttempt(ctx, lease.Task.ExecutionID, lease.Task.NodeName, summary)
}

// ListChildExecutions returns the live child execution ids recorded for a
// parent by the backend's optional ChildExecutionReader capability. A backend
// without the capability returns an empty list; the caller merges the durable
// SQL projection, which is the completeness backstop.
func (e *Engine) ListChildExecutions(ctx context.Context, parentID types.ExecutionID) ([]types.ExecutionID, error) {
	reader, ok := e.state.(ChildExecutionReader)
	if !ok {
		return nil, nil
	}
	return reader.ListChildExecutions(ctx, parentID)
}

// diagnosticInputAllowed reports whether a node's resolved input may be
// captured or served. It fails closed when the graph is unavailable, when the
// node has a dynamic $nodes reference (whose target cannot be proven public),
// when any $nodes reference is private, and when any transitive DAG ancestor is
// private.
func diagnosticInputAllowed(g *graph.Graph, name string) bool {
	if g == nil {
		return false
	}
	idx, ok := g.NodeIndex(name)
	if !ok || idx < 0 || idx >= g.NodeCount() {
		return false
	}
	if g.HasDynamicNodesRefFor(idx) {
		return false
	}
	for _, ref := range g.NodesRefsFor(idx) {
		refIdx, ok := g.NodeIndex(ref)
		if !ok || !nodeOutputPublic(g, refIdx) {
			return false
		}
	}
	seen := make(map[int]bool, g.NodeCount())
	var visit func(int) bool
	visit = func(current int) bool {
		if seen[current] {
			return true
		}
		seen[current] = true
		for _, edge := range g.NodeInEdges(current) {
			if edge.SrcIdx < 0 || edge.SrcIdx >= g.NodeCount() {
				return false
			}
			if !nodeOutputPublic(g, edge.SrcIdx) {
				return false
			}
			if !visit(edge.SrcIdx) {
				return false
			}
		}
		return true
	}
	return visit(idx)
}

func nodeOutputPublic(g *graph.Graph, idx int) bool {
	if g == nil || idx < 0 || idx >= g.NodeCount() {
		return false
	}
	output := g.NodeAt(idx).Output
	return output == nil || !output.Private
}
