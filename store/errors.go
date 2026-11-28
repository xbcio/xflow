package store

import (
	"errors"
	"fmt"
)

// ErrNotFound is returned when a requested resource does not exist.
var ErrNotFound = errors.New("store: not found")

// ErrWorkflowDraftNotFound is returned when the addressed draft does not
// exist for the (namespace, workflow, draft id) triple. It wraps ErrNotFound
// so a caller that only needs "absent" can keep using errors.Is(err,
// store.ErrNotFound), while a handler that must distinguish a draft 404 from a
// workflow 404 can branch on this sentinel.
//
// Both first-party backends return this exact sentinel (never a bare nil,nil),
// so the API layer has one shape to map to 404.
var ErrWorkflowDraftNotFound = fmt.Errorf("store: workflow draft not found: %w", ErrNotFound)

// ErrWorkflowDraftConflict marks a draft transition the current state does not
// permit: reviewing a draft that is not pending_review (already approved,
// rejected or published), publishing one that is not approved, or asking for a
// target status outside {approved, rejected}. It is a state conflict, not a
// missing row, so callers map it to 409 rather than 404.
var ErrWorkflowDraftConflict = errors.New("store: workflow draft state conflict")

// ErrTransient marks a store error as safe to retry: the operation failed for
// a reason that is expected to clear on its own (e.g. a MySQL deadlock,
// error 1213), not because the request itself was invalid or because another
// caller legitimately won a race. Callers should check with errors.Is(err,
// store.ErrTransient) rather than inspecting driver-specific error types, so
// they do not need to import a concrete SQL driver package to decide whether
// to retry. Only true deadlocks are classified this way; lock-wait-timeout
// (MySQL 1205) is deliberately excluded because it can indicate a long-running
// transaction rather than a genuine deadlock, and blindly retrying it could
// make contention worse.
var ErrTransient = errors.New("store: transient error, safe to retry")
