package rstate

import (
	"context"
	"errors"
	"time"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/namespace"
)

// ConsumeResumeNonce implements engine.ResumeNonceStore with Redis SET NX EX.
// SET NX is the atomic claim: exactly one concurrent caller can create the key,
// and the expiry bounds how long a replay stays refused. The value is a
// constant; the nonce and any signature remain only in the key/path, never in
// a value this store reads back or logs.
func (s *Store) ConsumeResumeNonce(ctx context.Context, ns namespace.Namespace, nonce string, ttl time.Duration) (bool, error) {
	if nonce == "" {
		return false, errors.New("resume nonce must not be empty")
	}
	if ttl <= 0 {
		ttl = time.Nanosecond
	}
	ok, err := s.rdb.SetNX(ctx, resumeNonceKey(ns, nonce), "1", ttl).Result()
	if err != nil {
		return false, err
	}
	return ok, nil
}

var _ engine.ResumeNonceStore = (*Store)(nil)
