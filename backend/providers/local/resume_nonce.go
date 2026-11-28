package local

import (
	"context"
	"errors"
	"time"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/namespace"
)

// ConsumeResumeNonce implements engine.ResumeNonceStore with an expiring map
// guarded by the store mutex. The claim and the expiry check are one critical
// section, so two concurrent requests presenting the same nonce cannot both
// observe firstUse=true.
func (s *memoryState) ConsumeResumeNonce(_ context.Context, ns namespace.Namespace, nonce string, ttl time.Duration) (bool, error) {
	if nonce == "" {
		return false, errors.New("resume nonce must not be empty")
	}
	if ttl <= 0 {
		ttl = time.Nanosecond
	}
	now := time.Now()
	key := string(ns) + "\x00" + nonce

	s.mu.Lock()
	defer s.mu.Unlock()
	if expires, ok := s.resumeNonces[key]; ok {
		if now.Before(expires) {
			return false, nil
		}
		delete(s.resumeNonces, key)
	}
	// The map only grows with live tokens, and a deployment that mints many
	// callbacks leaves them to expire rather than presenting them. Sweeping on
	// a size threshold keeps that bounded without a timer per claim.
	if len(s.resumeNonces) >= 1024 {
		for k, expires := range s.resumeNonces {
			if !now.Before(expires) {
				delete(s.resumeNonces, k)
			}
		}
	}
	s.resumeNonces[key] = now.Add(ttl)
	return true, nil
}

var _ engine.ResumeNonceStore = (*memoryState)(nil)
