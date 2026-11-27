package action

import (
	"testing"

	"github.com/xbcio/xflow/types"
)

// TestParseHTTPOptionsClampsResponseCeiling pins the runtime half of the
// max_response_bytes ceiling: a request may lower the cap, never raise it above
// the node's 10 MiB default.
func TestParseHTTPOptionsClampsResponseCeiling(t *testing.T) {
	input := &types.Input{Params: map[string]any{
		"options": map[string]any{"max_response_bytes": int64(defaultMaxResponseBytes + 1)},
	}}
	if got := parseHTTPOptions(input).maxResponseBytes; got != defaultMaxResponseBytes {
		t.Fatalf("maxResponseBytes = %d, want the ceiling %d", got, defaultMaxResponseBytes)
	}
	input.Params["options"] = map[string]any{"max_response_bytes": int64(1024)}
	if got := parseHTTPOptions(input).maxResponseBytes; got != 1024 {
		t.Fatalf("a lowered cap = %d, want 1024", got)
	}
}
