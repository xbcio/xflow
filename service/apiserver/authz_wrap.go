package apiserver

import (
	"context"
	"net/http"
	"time"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/observability/tracing"
	"github.com/xbcio/xflow/types"
)

// authzHolder carries the B3 resource/operation authz dependencies shared by
// modules that mount privileged routes (workflow-control, management). Embed
// it in a module to gain the authzWrap / auditDeny / auditReconcile methods.
// When principalAuth is nil the module must fall back to a legacy auth path
// and not call authzWrap.
type authzHolder struct {
	principalAuth PrincipalAuthenticator
	authorizer    Authorizer
	audit         AuditSink
	// admission gates the operations admissionRouteClass covers. Nil (every
	// module but workflow-control) admits everything.
	admission *apiAdmission
}

// auditedPerRequest reports whether one operation's admission and outcome are
// recorded in the audit ledger.
//
// It is false for OpExecutionSeed, and that is a throughput decision with a
// measured basis rather than a preference. The seed operation is the collection
// pipeline's own data plane: the runner creates one execution per Kafka batch,
// machine to machine, under an identity this wrapper has ALREADY authenticated
// and authorized before this predicate is consulted — nothing here weakens
// either. What it removes is two synchronous, fail-closed ledger INSERTs per
// batch, and that cost is what made the pipeline unusable:
//
//   - Measured on the SAS deployment: `execution.seed` accounted for 8,393 of
//     the audit rows written in 20 minutes (vs 28 for every other operation),
//     68% of ALL statements the process issued, and 76% of its total statement
//     time. The ledger held 734,462 rows in 26 hours.
//   - Because the admission row is written BEFORE the handler and its failure
//     denies the request (see authzWrap's mutation branch), MySQL latency sat
//     directly in front of every batch. Measured seed latency between the
//     admission and outcome rows: avg 2,790 ms, max 14,170 ms, with 75% over 1s.
//   - The runner's request timed out at that latency ("context canceled" on
//     POST /v1/executions), the batch was never committed, and its aggregate
//     stayed at cap — so consumption halted. Worse, a FAILED seed also wrote its
//     rows, so degradation raised the load that caused it.
//
// The volume is the disqualifying property: this ledger's job is "which
// principal acted on which resource", and an operation whose row count scales
// with traffic cannot live in a per-request synchronous ledger without the
// ledger becoming the bottleneck it sits in front of. Operator-initiated
// execution mutations (signal / revoke / cancel) remain audited and remain
// fail-closed — they are bounded by human action, which is the shape this
// ledger was designed for.
//
// The seed path stays observable through xflow_group_admission_duration_seconds,
// which times the same round trip this ledger used to bracket.
func auditedPerRequest(op string) bool {
	return op != OpExecutionSeed
}

// authzWrap returns a handler that enforces authenticate → authorize → audit
// admission → handler → audit reconcile outcome. Extracted so any module that
// embeds authzHolder can wrap its routes, and tests can exercise the wrapper
// against stub handlers without mounting real routes.
//
// Namespace boundary (Task 7.3): the verified principal's Namespace is injected
// into the request context here (namespace.WithNamespace) so every downstream store
// read is scoped to the principal's namespace — the authoritative IDOR defense.
// The client request body is never consulted for namespace.
func (h *authzHolder) authzWrap(op string, isMutation bool, fn http.HandlerFunc, resourceResolver func(*http.Request) (resource, workflowID, executionID, resourceNamespace string)) http.HandlerFunc {
	return h.authzWrapWithPreAdmission(op, isMutation, fn, resourceResolver, nil)
}

// authzWrapWithPreAdmission is authzWrap with an optional route-specific
// validation hook. The hook runs only after authentication and authorization
// succeed, and after the verified namespace is attached to the request, but
// before a mutation's fail-closed admission audit is written. It is for
// definitions that the control plane must refuse without admitting them into
// the audit or persistence path.
func (h *authzHolder) authzWrapWithPreAdmission(op string, isMutation bool, fn http.HandlerFunc, resourceResolver func(*http.Request) (resource, workflowID, executionID, resourceNamespace string), preAdmission func(http.ResponseWriter, *http.Request) bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		principal, err := h.principalAuth.Authenticate(r)
		if err != nil {
			h.auditDeny(r, principal, op, "", "", "", "unauthenticated")
			writeFail(w, r, http.StatusUnauthorized, "unauthenticated", "unauthorized")
			return
		}
		// Namespace boundary (Task 7.3/7.4): inject the verified principal's namespace
		// into the request context before anything resolves against the request, so
		// every downstream read and the audit sink draw namespace from the same
		// source: namespace.FromContext(ctx).
		//
		// It sits ahead of the resource resolver — not only ahead of the handler —
		// because a resolver that pre-allocates a submission's execution id derives
		// a KEYED submission's id from this namespace (engine.IdempotentExecutionID):
		// resolving against an unattached namespace would put an id no execution
		// runs under on the audit admission row. The shipped authorizers decide
		// from the AuthorizationRequest alone (they ignore the ctx parameter), so
		// the move is invisible to the authorize decision.
		r = r.WithContext(namespace.WithNamespace(context.WithValue(r.Context(), authzContextKey{}, principal), namespace.Namespace(principal.Namespace)))

		resource, wfID, execID, resNamespace := "", "", "", ""
		if resourceResolver != nil {
			resource, wfID, execID, resNamespace = resourceResolver(r)
		}
		decision, derr := h.authorizer.Authorize(r.Context(), AuthorizationRequest{
			Principal: principal, Operation: op, Resource: resource,
			WorkflowID: wfID, ExecutionID: execID, ResourceNamespace: resNamespace,
		})
		if derr != nil || decision != DecisionAllow {
			reason := "denied"
			if derr != nil {
				reason = "error"
			}
			h.auditDeny(r, principal, op, resource, wfID, execID, reason)
			// §7 / §3.5: the message is generic — a 403 must not explain which scope
			// was missing (that maps out the permission model), and the presented
			// credential is never echoed.
			writeFail(w, r, http.StatusForbidden, "forbidden", "forbidden")
			return
		}
		if preAdmission != nil && !preAdmission(w, r) {
			return
		}
		// API admission (inflight bound, namespace rate): after the namespace is
		// known, before the audit admission and the handler.
		if class, covered := admissionRouteClass(op); covered {
			release, ok := h.admission.enter(w, r, class)
			if !ok {
				return
			}
			early := &inflightRelease{release: release}
			r = r.WithContext(withInflightRelease(r.Context(), early.Release))
			defer early.Release()
		}

		// R3.1: when the resolver carried an execution id (pre-allocated for
		// workflow create/invoke, or the path param for execution-scoped
		// mutations), propagate it into the submission context so engine
		// Submit/Invoke persist the SAME id the admission audit row already
		// recorded. This closes the audit↔execution correlation gap that left
		// reconcile Probe reading an empty ExecutionID. signal/revoke/cancel
		// do not call Submit/Invoke, so injecting their path-param id is inert.
		if execID != "" {
			r = r.WithContext(engine.WithExecutionID(r.Context(), types.ExecutionID(execID)))
		}

		// An operation outside the per-request ledger runs authenticated and
		// authorized but records nothing; see auditedPerRequest for why, and for
		// the measurement that made it necessary. Checked after the authorize
		// block above, so a denial is still recorded — the exemption covers the
		// admitted path, never the evidence that something was refused.
		if !auditedPerRequest(op) {
			fn(w, r)
			return
		}

		// Mutation fail-closed: persist the admission audit BEFORE the
		// operation. If the audit sink is unavailable, deny rather than
		// execute an unaudited mutation.
		reqID := newRequestID(r)
		traceID := tracing.TraceIDFromContext(r.Context())
		if isMutation {
			if err := h.audit.Append(r.Context(), AuditEvent{
				RequestID: reqID, Principal: principal.Subject, Namespace: principal.Namespace,
				Operation: op, Resource: resource, WorkflowID: wfID, ExecutionID: execID,
				Decision: DecisionAllow, Reason: "admitted", Outcome: "admitted",
				Phase:     "admission",
				TraceID:   traceID,
				Timestamp: time.Now().UTC(),
			}); err != nil {
				h.auditDeny(r, principal, op, resource, wfID, execID, "audit_unavailable")
				// §7: generic message — "audit unavailable" would surface an internal
				// dependency; the caller only needs to know the service is unavailable.
				writeFail(w, r, http.StatusServiceUnavailable, "service_unavailable", "service unavailable")
				return
			}
		} else {
			// Read paths record the decision without fail-closed; an audit
			// gap is observable but does not block reads.
			_ = h.audit.Append(r.Context(), AuditEvent{
				RequestID: reqID, Principal: principal.Subject, Namespace: principal.Namespace,
				Operation: op, Resource: resource, WorkflowID: wfID, ExecutionID: execID,
				Decision: DecisionAllow, Reason: "admitted", Outcome: "admitted",
				Phase:     "admission",
				TraceID:   traceID,
				Timestamp: time.Now().UTC(),
			})
		}
		if isMutation {
			// Wrap the response writer so we can observe the handler's status
			// code and append a reconcile outcome inline after the handler
			// returns. A 2xx flips admitted→reconciled (the authoritative effect
			// landed); a non-2xx records failed. The reconcile append is
			// best-effort: a gap here is observable in audit but must not fail
			// the already-admitted mutation. Crash-safety for a panic between
			// the mutation success and this append is explicitly T9's scope.
			rw := &statusRecorder{ResponseWriter: w}
			fn(rw, r)
			h.auditReconcile(r, principal, op, resource, wfID, execID, reqID, rw)
			return
		}
		fn(w, r)
	}
}

// wrapForTest exposes the authz wrapper for tests with a stub handler.
func (h *authzHolder) wrapForTest(op string, isMutation bool, fn http.HandlerFunc, resolver func(*http.Request) (string, string, string, string)) http.HandlerFunc {
	return h.authzWrap(op, isMutation, fn, resolver)
}

// resolvedRoute is the per-request authz decision resolved from the request path
// and method BEFORE the authz wrapper runs. It lets a single mounted path
// (e.g. /v1/executions/) serve multiple operations with different mutation
// semantics: inspect/wait → execution.read (non-mutation), signal →
// execution.signal (mutation), revoke-signal → execution.revoke (mutation),
// cancel → execution.cancel (mutation). ok=false means the verb is unknown → the
// wrapper denies (default-deny) and returns 404 without invoking the handler.
type resolvedRoute struct {
	operation         string
	resource          string
	workflowID        string
	executionID       string
	resourceNamespace string
	isMutation        bool
}

// authzWrapResolved is like authzWrap but resolves the operation, mutation
// flag, and resource ids from the request inside the wrapper (per-verb). Used by
// the /v1/executions/ subtree whose sub-paths map to distinct operations. An
// unknown verb (ok=false) is denied and answered 404 "route not found" — no
// existence leak, no authz audit row for an operation that does not exist
// (unknown op default-deny). It delegates to authzWrap with the resolved op so
// the admission+outcome audit + fail-closed path is identical to static-op
// routes.
func (h *authzHolder) authzWrapResolved(fn http.HandlerFunc, resolver func(*http.Request) (resolvedRoute, bool)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		rt, ok := resolver(r)
		if !ok {
			// Unknown verb: default-deny. 404 (not 403) so a probe learns nothing
			// about which verbs exist; the authz audit sink records nothing for a
			// non-existent operation (there is no principal yet for an unmounted
			// route, and an unknown op would be denied anyway).
			writeFail(w, r, http.StatusNotFound, "route_not_found", "route not found")
			return
		}
		h.authzWrap(rt.operation, rt.isMutation, fn, func(*http.Request) (string, string, string, string) {
			return rt.resource, rt.workflowID, rt.executionID, rt.resourceNamespace
		})(w, r)
	}
}

// auditDeny records a deny decision before returning the rejection. Deny
// audits are written best-effort (a sink gap must not mask the denial).
func (h *authzHolder) auditDeny(r *http.Request, principal Principal, op, resource, wfID, execID, reason string) {
	if h.audit == nil {
		return
	}
	_ = h.audit.Append(r.Context(), AuditEvent{
		RequestID:   newRequestID(r),
		Principal:   principal.Subject,
		Namespace:   principal.Namespace,
		Operation:   op,
		Resource:    resource,
		WorkflowID:  wfID,
		ExecutionID: execID,
		Decision:    DecisionDeny,
		Reason:      reason,
		Outcome:     "denied",
		Phase:       "admission",
		TraceID:     tracing.TraceIDFromContext(r.Context()),
		Timestamp:   time.Now().UTC(),
	})
}

// auditReconcile appends the post-handler outcome for a mutation: reconciled
// on a 2xx (the authoritative effect landed), or records failed on non-2xx.
// Best-effort — an audit gap must not fail an already-admitted mutation. The
// reconcile record reuses the admission RequestID so the two rows can be
// joined during audit reconciliation.
//
// Revision is always recorded as 0 here: the producer that reported a
// mutation's resulting resource revision (noteAuditRevision, wired only into
// the sealed supply-write handler) was removed along with that handler in
// b15825f (P4a sealed the supply HTTP write path). AuditEvent.Revision,
// store.AuditRecord.Revision, and the SQL round-trip are kept on purpose —
// Task 28 fixed SQLAuditSink.Append to actually persist Revision — but there
// is currently no code path that produces a non-zero value to persist. When
// the SDK's CAS write path grows its own revision producer, wire it back in
// here as a parameter, not by re-adding the removed slot/context plumbing.
func (h *authzHolder) auditReconcile(r *http.Request, principal Principal, op, resource, wfID, execID, reqID string, rw *statusRecorder) {
	if h.audit == nil {
		return
	}
	outcome := "reconciled"
	reason := "ok"
	if !rw.succeeded() {
		outcome = "failed"
		reason = "handler_" + http.StatusText(rw.status)
	}
	_ = h.audit.Append(r.Context(), AuditEvent{
		RequestID:   reqID,
		Principal:   principal.Subject,
		Namespace:   principal.Namespace,
		Operation:   op,
		Resource:    resource,
		WorkflowID:  wfID,
		ExecutionID: execID,
		Decision:    DecisionAllow,
		Reason:      reason,
		Outcome:     outcome,
		Phase:       "outcome",
		TraceID:     tracing.TraceIDFromContext(r.Context()),
		Timestamp:   time.Now().UTC(),
		Revision:    0,
	})
}

// statusRecorder wraps http.ResponseWriter to capture the status code of the
// handler's response so the authz wrapper can append a reconcile outcome. It
// delegates every WriteHeader/Write to the underlying writer.
type statusRecorder struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
}

func (s *statusRecorder) WriteHeader(code int) {
	if !s.wroteHeader {
		s.status = code
		s.wroteHeader = true
	}
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusRecorder) Write(b []byte) (int, error) {
	if !s.wroteHeader {
		s.status = http.StatusOK
		s.wroteHeader = true
	}
	return s.ResponseWriter.Write(b)
}

// Unwrap exposes the underlying writer to http.ResponseController, so
// per-response capabilities such as SetWriteDeadline work on mutating routes.
// Without it, http.NewResponseController(w) cannot reach the server's
// responseWriter and every deadline call fails with ErrNotSupported.
func (s *statusRecorder) Unwrap() http.ResponseWriter { return s.ResponseWriter }

// succeeded reports whether the handler returned a 2xx response.
func (s *statusRecorder) succeeded() bool {
	return s.status >= 200 && s.status < 300
}

// Revision reporting (auditRevisionSlot / auditRevisionKey / noteAuditRevision)
// was removed here. It existed to hand a mutation's resulting resource
// revision from the handler to auditReconcile's outcome row via a per-request
// context slot, but its only caller was supplyModule.handlePut, which b15825f
// (P4a) deleted when it sealed the supply HTTP write path. With no producer
// left, the plumbing allocated a slot + a context value on every mutating
// request only to read back a rev that was always 0 — see auditReconcile's
// comment for why Revision is now hardcoded to 0 there instead. AuditEvent.Revision,
// store.AuditRecord.Revision, and the SQL column are kept; only this dead
// writer side is gone. Re-add a producer (not this slot mechanism) when the
// SDK's CAS write path grows one.
