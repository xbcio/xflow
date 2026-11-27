package webhook

import "testing"

// TestWebhookMaxBodyBytesHardCeiling pins the runtime clamp: the DSL may lower
// the body cap but a value above 4 MiB is reduced to the ceiling rather than
// honoured.
func TestWebhookMaxBodyBytesHardCeiling(t *testing.T) {
	if got := webhookMaxBodyBytes(maxWebhookBodyBytesCeiling + 1); got != maxWebhookBodyBytesCeiling {
		t.Fatalf("webhookMaxBodyBytes(over) = %d, want the ceiling %d", got, maxWebhookBodyBytesCeiling)
	}
	params := New().MaxBodyBytes(maxWebhookBodyBytesCeiling + 1).RawParams().(map[string]any)
	if params["max_body_bytes"] != maxWebhookBodyBytesCeiling {
		t.Fatalf("RawParams max_body_bytes = %v, want the ceiling %d", params["max_body_bytes"], maxWebhookBodyBytesCeiling)
	}
	if got := webhookMaxBodyBytes(int64(1024)); got != 1024 {
		t.Fatalf("webhookMaxBodyBytes(1024) = %d, want 1024", got)
	}
}
