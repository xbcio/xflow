package statestoretest

import (
	"context"
	"testing"
	"time"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/namespace"
)

// RunResumeNonceContract exercises engine.ResumeNonceStore against a concrete
// backend. The property is the one a one-time callback URL depends on: the
// first presentation of a nonce wins, every later presentation loses, and
// namespaces cannot see or consume each other's nonces.
//
// Expiry is deliberately not asserted here: the in-memory backend uses the
// wall clock while miniredis advances only when told to, so a shared sleep
// assertion would encode one backend's clock. Single-use and namespace
// isolation are the parts every backend must agree on.
func RunResumeNonceContract(t *testing.T, manifest *Manifest, state engine.StateStore) {
	t.Helper()
	manifest.Report(t)
	store := RequiredCapability[engine.ResumeNonceStore](t, manifest, CapabilityResumeNonceStore, state)
	ctx := context.Background()
	const nonce = "nonce-contract-1"

	first, err := store.ConsumeResumeNonce(ctx, namespace.Default, nonce, time.Minute)
	if err != nil {
		t.Fatalf("ConsumeResumeNonce(first) error = %v", err)
	}
	if !first {
		t.Fatal("ConsumeResumeNonce(first) = false, want true: the first presentation claims the nonce")
	}
	replay, err := store.ConsumeResumeNonce(ctx, namespace.Default, nonce, time.Minute)
	if err != nil {
		t.Fatalf("ConsumeResumeNonce(replay) error = %v", err)
	}
	if replay {
		t.Fatal("ConsumeResumeNonce(replay) = true, want false: a nonce is single-use")
	}

	otherNS, err := store.ConsumeResumeNonce(ctx, namespace.Namespace("other-tenant"), nonce, time.Minute)
	if err != nil {
		t.Fatalf("ConsumeResumeNonce(other namespace) error = %v", err)
	}
	if !otherNS {
		t.Fatal("ConsumeResumeNonce(other namespace) = false, want true: a nonce is scoped to its namespace")
	}

	if _, err := store.ConsumeResumeNonce(ctx, namespace.Default, "", time.Minute); err == nil {
		t.Fatal("ConsumeResumeNonce(empty nonce) = nil error, want a refusal")
	}
}
