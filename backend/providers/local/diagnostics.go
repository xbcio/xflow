package local

import (
	"context"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/types"
)

// memoryState implements the optional engine.DiagnosticSnapshotStore and
// engine.ChildExecutionReader capabilities. The diagnostic maps are separate
// from outputs/nodes so the hot-path snapshots stay lean, and every read
// returns a detached clone so a caller cannot mutate stored state.

var _ engine.DiagnosticSnapshotStore = (*memoryState)(nil)
var _ engine.ChildExecutionReader = (*memoryState)(nil)

func diagnosticNodeKey(id types.ExecutionID, name string) string {
	return string(id) + "/" + name
}

func (s *memoryState) SaveNodeInput(_ context.Context, id types.ExecutionID, name string, input map[string]any) error {
	if name == "" || input == nil {
		return nil
	}
	clean := engine.BoundResolvedInput(engine.SanitizeResolvedInput(input))
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.executions[id]; !ok {
		return nil
	}
	s.nodeInputs[diagnosticNodeKey(id, name)] = cloneDiagnosticMap(clean)
	return nil
}

func (s *memoryState) AppendNodeAttempt(_ context.Context, id types.ExecutionID, name string, attempt engine.NodeAttemptSummary) error {
	if name == "" {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.executions[id]; !ok {
		return nil
	}
	key := diagnosticNodeKey(id, name)
	history := append(s.nodeHistory[key], attempt)
	s.nodeHistory[key] = engine.CapNodeAttemptHistory(history)
	return nil
}

func (s *memoryState) GetNodeInput(_ context.Context, id types.ExecutionID, name string) (map[string]any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	input := s.nodeInputs[diagnosticNodeKey(id, name)]
	if input == nil {
		return nil, nil
	}
	return engine.BoundResolvedInput(engine.SanitizeResolvedInput(cloneDiagnosticMap(input))), nil
}

func (s *memoryState) GetNodeAttemptHistory(_ context.Context, id types.ExecutionID, name string) ([]engine.NodeAttemptSummary, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	history := s.nodeHistory[diagnosticNodeKey(id, name)]
	if len(history) == 0 {
		return nil, nil
	}
	out := make([]engine.NodeAttemptSummary, len(history))
	for i, attempt := range history {
		out[i] = attempt
		if attempt.Retryable != nil {
			retryable := *attempt.Retryable
			out[i].Retryable = &retryable
		}
		if attempt.StartedAt != nil {
			started := *attempt.StartedAt
			out[i].StartedAt = &started
		}
		if attempt.FinishedAt != nil {
			finished := *attempt.FinishedAt
			out[i].FinishedAt = &finished
		}
	}
	return engine.CapNodeAttemptHistory(out), nil
}

func (s *memoryState) ListChildExecutions(_ context.Context, parentID types.ExecutionID) ([]types.ExecutionID, error) {
	if parentID == "" {
		return nil, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	children := s.children[parentID]
	if len(children) == 0 {
		return nil, nil
	}
	return append([]types.ExecutionID(nil), children...), nil
}

// indexChildExecutionLocked records childID under parentID once. Callers hold
// s.mu.
func (s *memoryState) indexChildExecutionLocked(parentID, childID types.ExecutionID) {
	if parentID == "" || childID == "" {
		return
	}
	for _, existing := range s.children[parentID] {
		if existing == childID {
			return
		}
	}
	s.children[parentID] = append(s.children[parentID], childID)
}

// unindexChildExecutionLocked removes one child from its parent's live index.
// Callers hold s.mu.
func (s *memoryState) unindexChildExecutionLocked(parentID, childID types.ExecutionID) {
	if parentID == "" || childID == "" {
		return
	}
	children := s.children[parentID]
	for i, existing := range children {
		if existing == childID {
			s.children[parentID] = append(children[:i], children[i+1:]...)
			return
		}
	}
}

// cloneDiagnosticMap deep-copies the JSON-shaped values stored in a diagnostic
// snapshot, so stored state cannot be mutated through a returned map.
func cloneDiagnosticMap(input map[string]any) map[string]any {
	if input == nil {
		return nil
	}
	out := make(map[string]any, len(input))
	for key, value := range input {
		out[key] = cloneDiagnosticValue(value)
	}
	return out
}

func cloneDiagnosticValue(value any) any {
	switch v := value.(type) {
	case map[string]any:
		return cloneDiagnosticMap(v)
	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = cloneDiagnosticValue(item)
		}
		return out
	case []string:
		return append([]string(nil), v...)
	default:
		return value
	}
}
