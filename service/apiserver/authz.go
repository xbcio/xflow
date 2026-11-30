package apiserver

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/xbcio/xflow/namespace"
)

// Principal is the authenticated identity of a caller. It is produced by an
// Authenticator (which verifies the credential) and consumed by an Authorizer
// (which decides allow/deny per operation+resource). The subject, namespace, and
// scopes come from the server-side identity source — never from the request
// body — so a caller cannot self-report another principal.
type Principal struct {
	Subject   string
	Namespace string
	Scopes    []string
	// AllowedWorkflows, when non-empty, narrows the principal to a fixed set of
	// workflow IDs. It is a server-issued restriction (never read from a
	// request): a restricted principal may address only those workflows, may not
	// create a new one to escape the list, and sees collection reads filtered to
	// it. An empty slice means unrestricted, which is what every token issued
	// before this field existed carries.
	AllowedWorkflows []string
}

// HasScope reports whether the principal holds a scope.
func (p Principal) HasScope(scope string) bool {
	for _, s := range p.Scopes {
		if s == scope {
			return true
		}
	}
	return false
}

// restrictedToWorkflows reports whether the principal carries an
// AllowedWorkflows restriction.
func (p Principal) restrictedToWorkflows() bool { return len(p.AllowedWorkflows) > 0 }

// AllowsWorkflow reports whether the principal may address workflowID. An
// unrestricted principal may address any workflow. A restricted principal may
// address only an exact member of its list; an empty workflow id is never
// allowed for a restricted principal, which is the fail-closed answer for an
// execution whose workflow identity is unknown.
func (p Principal) AllowsWorkflow(workflowID string) bool {
	if !p.restrictedToWorkflows() {
		return true
	}
	if workflowID == "" {
		return false
	}
	for _, allowed := range p.AllowedWorkflows {
		if allowed == workflowID {
			return true
		}
	}
	return false
}

// AuthorizationRequest describes one authorization decision. Operation and
// Resource/WorkflowID/ExecutionID are resolved by the route layer from the
// request path and method before the handler runs; Principal is the verified
// identity. Default-deny: an empty decision is Deny.
//
// Namespace boundary (Task 7.3): Principal.Namespace is the server-issued namespace
// and is the authoritative namespace for the decision. ResourceNamespace is the
// namespace of the target resource, resolved by the route layer when it can be
// looked up without a chicken-and-egg dependency on the authz decision; when
// empty (e.g. create operations, or management endpoints where the resource
// namespace is enforced downstream by a namespace-scoped store read) the
// per-resource namespace check is skipped and IDOR is enforced by the
// namespace-scoped store read (see module_management.go: a cross-namespace Inspect
// resolves to not-found → 404, never leaking existence).
type AuthorizationRequest struct {
	Principal         Principal
	Operation         string
	WorkflowID        string
	ExecutionID       string
	Resource          string
	ResourceNamespace string
}

// Decision is the outcome of an authorization check.
type Decision string

const (
	DecisionAllow Decision = "allow"
	DecisionDeny  Decision = "deny"
)

// Authorizer decides whether a principal may perform an operation on a
// resource. It must default to Deny. Implementations may be a static scope
// map (G1 single-namespace reference) or a real policy engine (G2/G3).
type Authorizer interface {
	Authorize(ctx context.Context, req AuthorizationRequest) (Decision, error)
}

// Operation vocabulary. The route layer resolves each inbound request to one
// of these before invoking the handler.
const (
	OpWorkflowCreate = "workflow.create"
	OpWorkflowInvoke = "workflow.invoke"
	// OpWorkflowRead is the definition read: GET /v1/workflows,
	// GET /v1/workflows/{id}, the node-type schemas they are written against, and
	// the version history. It requires the read-only ScopeWorkflowRead; every
	// workflow mutation still requires ScopeWorkflow, which implies the read
	// half (policy in principalAllowsOperation).
	OpWorkflowRead = "workflow.read"
	// OpWorkflowValidate gates POST /v1/workflows/validate. It is a read-only
	// operation — it compiles a definition but persists nothing — so it requires
	// the same workflow.read scope as the definition reads.
	OpWorkflowValidate = "workflow.validate"
	// OpWorkflowRegister is the mutation that persists a compiled workflow graph
	// into the server-side registry via POST /v1/workflows, and its deregister
	// counterpart via DELETE /v1/workflows/{id}. It requires workflow.write,
	// which the legacy "workflow" scope implies.
	OpWorkflowRegister         = "workflow.register"
	OpWorkflowDefinitionUpdate = "workflowdefinition.update" // draft; consumed by PUT /v1/workflows/{id}
	// Draft operations are the author -> reviewer -> publisher pipeline. They
	// are four operations with three scopes, not one read/write split, because
	// the trust boundaries are different people: an agent may propose
	// (workflow.draft.write), a human may decide (workflow.draft.approve), and
	// only a principal that may already publish definitions (workflow.write)
	// may make an approved draft live.
	OpWorkflowDraftCreate  = "workflow.draft.create"
	OpWorkflowDraftRead    = "workflow.draft.read"
	OpWorkflowDraftReview  = "workflow.draft.review"
	OpWorkflowDraftPublish = "workflow.draft.publish"
	OpExecutionRead        = "execution.read"
	// OpOverviewRead gates GET /v1/overview. It is a tenant-wide aggregate read,
	// so it maps to the same "execution" scope the other execution reads use:
	// a principal that may list and count executions may also see the dashboard
	// built from them. The cluster segment inside the response has its own
	// second decision (OpManagementRunnerList); this operation does not grant it.
	OpOverviewRead    = "overview.read"
	OpExecutionSignal = "execution.signal"
	OpExecutionRevoke = "execution.revoke"
	OpExecutionCancel = "execution.cancel"
	// OpExecutionPause and OpExecutionResume suspend and release dispatch of a
	// running execution. They are separate operations from cancel — and from
	// each other — because each is its own state transition with its own
	// refusal (a queued execution cannot be paused; a running one cannot be
	// resumed), so a caller auditing a denial needs to know which one was
	// attempted. Both map to the "execution.control" scope.
	OpExecutionPause  = "execution.pause"
	OpExecutionResume = "execution.resume"
	// OpExecutionSeed is the mutation that seeds an execution from an entry unit
	// (single node or group node) result via POST /v1/executions. It requires
	// execution.seed, which the legacy "execution" scope implies; the
	// enrollment-issued runner.resource scope keeps its explicit grant too.
	OpExecutionSeed = "execution.seed"
	// OpExecutionRerun derives a new execution from a terminal one, starting at
	// a node. It is a creation operation, not a control on the execution it
	// reads: the execution it derives from is never modified. Its scope is its
	// own (execution.rerun) rather than execution.control, because the trust a
	// rerun needs is "may start this work again" — which the population that
	// owns the definition already has — not "may stop what is running".
	OpExecutionRerun = "execution.rerun"
	// OpExecutionRerunPatch gates the high-risk half of a rerun: supplying
	// ancestor results (patch_node_outputs) or overriding submission params.
	// It is deliberately a SEPARATE operation and scope from execution.rerun:
	// starting derived work is ordinary recovery, while fabricating the inputs
	// that work consumes can bypass an approval gate or a private-output
	// boundary. It is intentionally NOT implied by execution.rerun,
	// execution.control, execution.write, or the legacy execution scope — an
	// operator must grant execution.rerun.patch explicitly (see
	// principalAllowsOperation). The engine repeats the per-node refusals in
	// code, so a custom Authorizer that wrongly allowed this operation still
	// cannot patch an approval/wait/trigger/private node.
	OpExecutionRerunPatch = "execution.rerun.patch"
	// OpConcurrencyReset gates POST /v1/workflows/{name}/concurrency/reset. It
	// requires execution.concurrency.reset, which the legacy "execution" scope
	// implies: the reset terminates executions the caller's namespace already
	// owns, so it is a control on this tenant's work, not a definition
	// mutation. It is its own operation, though, because a denial has to name
	// what was attempted — an
	// operator reset that terminates live work on purpose (include_live) is
	// auditable as itself, not as a cancel.
	OpConcurrencyReset = "concurrency.reset"
	OpDeadLetterList   = "deadletter.list"
	OpDeadLetterReplay = "deadletter.replay"
	// Schedule operations are the runtime overlay surface over a workflow's
	// cron and timer trigger nodes. They are three operations with three scopes,
	// not one operation with a read/write split, because the three carry
	// genuinely different trust:
	//
	//   - OpScheduleRead (schedule.read) shows when a workflow's schedules fire.
	//     A principal that may read the workflow definition may not automatically
	//     read its schedules: the effective schedule and the last fire time are
	//     operational facts about a running system, and a read-only definition
	//     reviewer has no business with them.
	//   - OpScheduleWrite (schedule.write) retimes, pauses, and resumes. It is
	//     the trust to change WHEN a workflow runs, deliberately not bundled with
	//     workflow.register: retiming a schedule is a smaller, reversible change
	//     than publishing a new version, and a deployment that hands out the
	//     former must not have to hand out the latter.
	//   - OpScheduleBackfill (schedule.backfill) STARTS EXECUTIONS. It is not a
	//     variant of write: a write changes what will happen next, while a
	//     backfill runs history now, on demand, in a burst — bounded by the
	//     workflow's own admission, but still a different act, and a deployment
	//     can grant retiming to an operator while withholding the ability to
	//     replay.
	OpScheduleRead     = "schedule.read"
	OpScheduleWrite    = "schedule.write"
	OpScheduleBackfill = "schedule.backfill"
	// OpCurrentUserRead serves GET /v1/current-user: the caller's OWN verified
	// identity. It reports what the presented credential already carries — the
	// subject the server authenticated, the namespace it is bound to, and the
	// scopes it was issued — so it grants a caller nothing it could not learn by
	// attempting the operations those scopes name. It therefore requires
	// authentication only: any scope this route demanded would refuse a caller
	// the ability to read what its credential already holds, and a console that
	// cannot read its own scopes cannot derive its capabilities at all (B5). See
	// ScopeAuthenticatedOnly.
	//
	// Like every operation here, it MUST also appear in scopeForOperation or the
	// route is silently unreachable.
	OpCurrentUserRead = "current-user.read"
	// OpManagementRead is the stable operation for management execution inspect
	// (single-resource lookup; the management surface exposes no list API). It
	// maps to the "management.read" scope.
	OpManagementRead = "management.read"
	// OpManagementLeaderRead and OpManagementRunnerRead give the leader-status
	// and single-runner-lookup routes their own stable operations + scopes
	// (Task 8 blocker 2: management leader/runner get independent scopes rather
	// than riding on a blanket management.read). Each maps to its own scope so a
	// token can be granted runner read without leader read and vice-versa.
	OpManagementLeaderRead = "management.leader.read"
	OpManagementRunnerRead = "management.runner.read"
	// OpManagementRunnerList enumerates the runner directory. It is a separate
	// scope from OpManagementRunnerRead on purpose: a token that may inspect one
	// runner it already knows about should not thereby be able to enumerate the
	// whole fleet.
	OpManagementRunnerList = "management.runner.list"
	// OpManagementRunnerRevokeIdentity kills one runner's issued identity. It is
	// the answer to a stolen token — renewal deliberately does not rotate the
	// token (design R9), because a thief can renew too. Separate from the
	// pool-token revoke: revoking a token does not narrow identities
	// already issued from it.
	//
	// Like every operation here, it MUST also appear in scopeForOperation or
	// the route is silently unreachable.
	OpManagementRunnerRevokeIdentity = "management.runner.revoke_identity"
	// Runner drain/resume are platform-wide scheduling controls. Each retains a
	// narrow operation scope, and handlers additionally require the global scope
	// below because a runner can serve multiple namespaces.
	OpManagementRunnerDrain  = "management.runner.drain"
	OpManagementRunnerResume = "management.runner.resume"
	// There is no OpSupplyWrite: PUT /v1/supplies/{name} is sealed (Z.5). The
	// write path is in-process only (sdk/xflow.Server.UpdateSupply). Re-adding
	// the operation without re-adding the route would be harmless; re-adding
	// the route is the thing this comment exists to make someone stop and think
	// about.
	OpSupplyRead = "supply.read"
	// OpArtifactRead gates GET/HEAD /v1/artifacts/{digest}. It gets its own
	// scope rather than riding on supply.read because the two are granted to
	// different populations: every runner needs artifact read to fetch script
	// bytes, while supply read reaches tenant cleansing rules. Uploads over
	// HTTP are the separate OpArtifactWrite / OpArtifactNativeWrite below. Like
	// the supply operations, this MUST also appear in scopeForOperation or the
	// route is silently unreachable.
	OpArtifactRead = "artifact.read"
	// OpArtifactWrite gates POST /v1/artifacts for kind=script. It is a
	// separate scope from artifact.read on purpose: ScopeRunnerResource grants
	// read to every enrolled runner and must never grow a way to introduce
	// bytes (a compromised runner token cannot publish). It is deliberately NOT
	// part of runner.resource.
	OpArtifactWrite = "artifact.write"
	// OpArtifactNativeWrite gates POST /v1/artifacts for kind=native. It is not
	// implied by artifact.write: a wasm module runs inside a wazero sandbox
	// whose escape surface is a Go library, while a native binary runs directly
	// on the runner's kernel, so the two are granted to different populations.
	// The route resolves to exactly one of the two operations from the kind
	// query parameter; a native upload needs artifact.native.write alone, and
	// holding artifact.write does not help it. Like every operation, it MUST
	// also appear in scopeForOperation or the route is silently unreachable.
	OpArtifactNativeWrite = "artifact.native.write"
	// ScopeRunnerResource is granted to enrollment-issued runners for the small
	// HTTP resource surface they need: supply fetch, artifact fetch, and entry
	// seed admission. It intentionally does not grant the broader execution
	// scope, which also permits operators to inspect, signal, and cancel work.
	ScopeRunnerResource         = "runner.resource"
	OpManagementRunnerPoolRead  = "management.runner_pool.read"
	OpManagementRunnerPoolWrite = "management.runner_pool.write"

	ScopeManagementRunnerPoolReadGlobal  = "management.runner_pool.read_global"
	ScopeManagementRunnerPoolWriteGlobal = "management.runner_pool.write_global"

	// Same additive shape, one level down: OpManagementRunnerRevokeIdentity
	// alone confines a principal to revoking identities issued from its own
	// namespace's registration codes, and this scope lifts that confinement.
	//
	// It is also the only way to revoke an identity whose owner_namespace is ""
	// — a row issued before that column existed. Such a row is "unknown owner",
	// not "everyone's", so no tenant scope matches it. Without this scope those
	// identities would be unrevokable.
	ScopeManagementRunnerRevokeIdentityGlobal = "management.runner.revoke_identity_global"

	// ScopeManagementRunnerControlGlobal is additive to each runner-control
	// operation scope. A runner has no single tenant owner, so this prevents a
	// namespace-scoped principal from draining another tenant's shared worker.
	ScopeManagementRunnerControlGlobal = "management.runner.control_global"
)

// Scope vocabulary for the workflow read/write split (B5) and the fine-grained
// agent grants layered on top of it. The legacy scopes are ScopeWorkflow
// ("workflow") and ScopeExecution ("execution"); every granular scope below is
// implied by its legacy parent (see impliedScopes), so a token issued before the
// split keeps exactly the access it always had. A token issued with only a
// granular scope gains only that operation.
//
// Deliberately NOT implied, preserved as separate grants:
//   - execution.rerun   — starting derived work is not "address an execution".
//   - execution.control — pausing/resuming dispatch is not signal/cancel/read.
//   - runner.resource   — the enrollment-issued runner surface, with its own
//     explicit operation list in principalAllowsOperation.
const (
	ScopeWorkflow              = "workflow"
	ScopeWorkflowRead          = "workflow.read"
	ScopeWorkflowInvoke        = "workflow.invoke"
	ScopeWorkflowWrite         = "workflow.write"
	ScopeWorkflowExecuteInline = "workflow.execute_inline"
	// ScopeWorkflowDraftWrite is the agent-facing draft grant: create a draft
	// for a workflow and (together with workflow.read, which the read routes
	// require) read it back. It is implied by workflow.write and the legacy
	// workflow scope, but it NEVER implies workflow.write (a draft is proposed
	// work, not published work), never implies workflow.read, and never implies
	// workflow.draft.approve (the same principal must not be able to approve
	// its own change). See impliedScopes.
	ScopeWorkflowDraftWrite = "workflow.draft.write"
	// ScopeWorkflowDraftApprove is the reviewer grant: approve or reject a
	// pending draft. Like ScopeWorkflowDraftWrite it is implied by
	// workflow.write and the legacy workflow scope, and it deliberately does
	// NOT imply workflow.draft.write — an approver need not be an author — nor
	// workflow.write. Publishing an approved draft needs workflow.write, a
	// separate decision.
	ScopeWorkflowDraftApprove = "workflow.draft.approve"

	ScopeExecution                 = "execution"
	ScopeExecutionRead             = "execution.read"
	ScopeExecutionSignal           = "execution.signal"
	ScopeExecutionCancel           = "execution.cancel"
	ScopeExecutionSeed             = "execution.seed"
	ScopeExecutionConcurrencyReset = "execution.concurrency.reset"
	ScopeExecutionRerun            = "execution.rerun"
	// ScopeExecutionRerunPatch is the explicit grant behind
	// OpExecutionRerunPatch. Unlike every granular scope beside it, NO legacy
	// scope implies it: it can only appear verbatim in a token's scope list.
	ScopeExecutionRerunPatch = "execution.rerun.patch"
	ScopeExecutionControl    = "execution.control"
)

// impliedScopes maps a granular scope to the legacy scopes that imply it. It is
// the 100% backward-compatibility half of the fine-grained split: a principal
// holding "workflow" or "execution" is treated as holding every granular scope
// that legacy scope used to grant, and nothing more.
var impliedScopes = map[string][]string{
	ScopeWorkflowRead:              {ScopeWorkflow, ScopeWorkflowWrite},
	ScopeWorkflowInvoke:            {ScopeWorkflow},
	ScopeWorkflowWrite:             {ScopeWorkflow},
	ScopeWorkflowExecuteInline:     {ScopeWorkflow},
	ScopeWorkflowDraftWrite:        {ScopeWorkflow, ScopeWorkflowWrite},
	ScopeWorkflowDraftApprove:      {ScopeWorkflow, ScopeWorkflowWrite},
	ScopeExecutionRead:             {ScopeExecution},
	ScopeExecutionSignal:           {ScopeExecution},
	ScopeExecutionCancel:           {ScopeExecution},
	ScopeExecutionSeed:             {ScopeExecution},
	ScopeExecutionConcurrencyReset: {ScopeExecution},
}

// ScopeAuthenticatedOnly is the pseudo-scope for an operation that requires a
// verified principal but no grant. Authentication happens in the authz wrapper
// before any Authorizer runs; returning this sentinel from scopeForOperation
// keeps the route on the same deny-by-default path as every other operation
// (the coverage guard requires every Op to name a non-empty scope) without
// refusing a caller access to its own credential. No other operation maps to
// it, so a credential that happened to carry it as a scope would gain nothing.
const ScopeAuthenticatedOnly = "authenticated"

// scopeForOperation maps an operation to the scope it requires. A principal
// must hold the scope to be allowed (ScopeWorkflowRead is also satisfied by
// ScopeWorkflow; see principalAllowsOperation). This is the G1 single-namespace
// reference policy; G2/G3 may substitute a richer authorizer.
func scopeForOperation(op string) string {
	switch op {
	case OpWorkflowRead:
		return ScopeWorkflowRead
	case OpWorkflowValidate:
		// Validation is read-only: it persists nothing and creates no
		// execution, so the read scope is the whole grant.
		return ScopeWorkflowRead
	case OpWorkflowInvoke:
		return ScopeWorkflowInvoke
	case OpWorkflowCreate:
		return ScopeWorkflowExecuteInline
	case OpWorkflowRegister, OpWorkflowDefinitionUpdate:
		return ScopeWorkflowWrite
	case OpWorkflowDraftCreate:
		// Proposing a draft is its own grant. It is implied by workflow.write,
		// but it does not imply workflow.write: an agent that may draft cannot
		// publish.
		return ScopeWorkflowDraftWrite
	case OpWorkflowDraftRead:
		// Drafts are definition-shaped reads, so they follow the same
		// workflow.read scope as the definition itself. workflow.draft.write is
		// deliberately NOT widened into workflow.read: an agent is expected to
		// hold both, and making one imply the other would hide the grant the
		// server actually checked.
		return ScopeWorkflowRead
	case OpWorkflowDraftReview:
		return ScopeWorkflowDraftApprove
	case OpWorkflowDraftPublish:
		// Publishing installs a live definition, exactly as PUT /v1/workflows/{id}
		// does, so it requires the same workflow.write grant. An approver alone
		// cannot publish.
		return ScopeWorkflowWrite
	case OpExecutionRead:
		return ScopeExecutionRead
	case OpOverviewRead:
		// The dashboard is an aggregate over the same rows execution.read
		// already exposes; a separate scope would silently remove it from every
		// token issued before today. It maps to the same granular read.
		return ScopeExecutionRead
	case OpExecutionSignal, OpExecutionRevoke:
		return ScopeExecutionSignal
	case OpExecutionCancel:
		return ScopeExecutionCancel
	case OpExecutionSeed:
		return ScopeExecutionSeed
	case OpConcurrencyReset:
		return ScopeExecutionConcurrencyReset
	case OpExecutionRerun:
		// A scope of its own: starting a new execution from a terminal one is
		// not the same trust as suspending a running pipeline (execution.control)
		// nor as signaling one (execution). It is a creation, so it rides the
		// narrower grant a deployment can hand to the population allowed to
		// re-run work without letting it stop anything. It is intentionally NOT
		// implied by "execution".
		return ScopeExecutionRerun
	case OpExecutionRerunPatch:
		// A grant of its own, with NO implication entry: execution.rerun may
		// derive work, but it may not fabricate the inputs that work consumes.
		// The only way to hold this is to list it verbatim on the token.
		return ScopeExecutionRerunPatch
	case OpExecutionPause, OpExecutionResume:
		// Deliberately NOT the "execution" scope that signal/cancel/read ride.
		// Suspending a running execution is a dispatch-level control, not just
		// another way to address one: a paused execution keeps its concurrency
		// slot and stops making progress until an operator releases it, so the
		// population trusted with "look at and signal an execution" is not
		// automatically the population trusted to stop the pipeline. The scope
		// is a new grant, and a token that predates it is refused (403) rather
		// than silently granted the control. It is intentionally NOT implied by
		// "execution".
		return ScopeExecutionControl
	case OpCurrentUserRead:
		// Authentication is the whole grant. The response is the caller's own
		// credential, so a scope here could never protect anything — it could
		// only refuse a caller the ability to read what it is already holding.
		// That refusal is not hypothetical: the console derives its capabilities
		// from these scopes, so a credential that cannot reach this route gets
		// every capability bit cleared (fail-closed) and loses controls it is
		// in fact allowed to use. See ScopeAuthenticatedOnly.
		return ScopeAuthenticatedOnly
	case OpDeadLetterList:
		return "deadletter.list"
	case OpDeadLetterReplay:
		return "deadletter.replay"
	case OpScheduleRead:
		return "schedule.read"
	case OpScheduleWrite:
		return "schedule.write"
	case OpScheduleBackfill:
		return "schedule.backfill"
	case OpManagementRead:
		return "management.read"
	case OpManagementLeaderRead:
		return "management.leader.read"
	case OpManagementRunnerRead:
		return "management.runner.read"
	case OpManagementRunnerList:
		return "management.runner.list"
	case OpManagementRunnerRevokeIdentity:
		return "management.runner.revoke_identity"
	case OpManagementRunnerDrain:
		return "management.runner.drain"
	case OpManagementRunnerResume:
		return "management.runner.resume"
	case OpSupplyRead:
		return "supply.read"
	case OpArtifactRead:
		return "artifact.read"
	case OpArtifactWrite:
		return "artifact.write"
	case OpArtifactNativeWrite:
		return "artifact.native.write"
	case OpManagementRunnerPoolRead:
		return "management.runner_pool.read"
	case OpManagementRunnerPoolWrite:
		return "management.runner_pool.write"
	default:
		return ""
	}
}

// ScopeAuthorizer allows a principal whose scopes include the operation's
// required scope. It defaults to Deny and denies cross-execution access only
// at the resource level when a future namespace-bound authorizer is wired (G1
// single-namespace does not enforce per-execution ownership, which is the host's
// responsibility).
type ScopeAuthorizer struct{}

// Authorize returns Allow iff the principal holds the scope the operation
// requires; otherwise Deny. The decision is deterministic and does not depend
// on request timing.
func (ScopeAuthorizer) Authorize(_ context.Context, req AuthorizationRequest) (Decision, error) {
	scope := scopeForOperation(req.Operation)
	if scope == "" {
		return DecisionDeny, nil
	}
	if !principalAllowsOperation(req.Principal, req.Operation, scope) {
		return DecisionDeny, nil
	}
	if !principalAllowsWorkflow(req) {
		return DecisionDeny, nil
	}
	return DecisionAllow, nil
}

// NamespaceAwareAuthorizer is the G2 multi-namespace authorizer. It extends
// ScopeAuthorizer with namespace-bound enforcement:
//
//  1. Default-deny when Principal.Namespace is empty — a principal without a
//     server-issued namespace is never allowed. This is fail-closed: every
//     authenticated principal must carry a namespace (the authenticator normalizes
//     empty to namespace.Default).
//
//  2. The operation's required scope (same as ScopeAuthorizer).
//
//  3. When the route layer resolved ResourceNamespace (the target resource's
//     namespace), it must equal Principal.Namespace — defense in depth against
//     cross-namespace access. ResourceNamespace is optional: MOST management
//     endpoints that cannot resolve the resource namespace without a
//     chicken-and-egg store lookup leave it empty and rely on the
//     namespace-scoped store read (Inject-in-context → cross-namespace read
//     resolves to not-found → 404) as the authoritative IDOR defense (see
//     module_management.go handleExecution).

type NamespaceAwareAuthorizer struct{}

// Authorize returns Allow iff the principal carries a non-empty namespace, holds
// the operation's required scope, and (when set) the resource namespace matches
// the principal's namespace. Otherwise Deny.
func (NamespaceAwareAuthorizer) Authorize(_ context.Context, req AuthorizationRequest) (Decision, error) {
	if req.Principal.Namespace == "" {
		return DecisionDeny, nil
	}
	scope := scopeForOperation(req.Operation)
	if scope == "" {
		return DecisionDeny, nil
	}
	if !principalAllowsOperation(req.Principal, req.Operation, scope) {
		return DecisionDeny, nil
	}
	if !principalAllowsWorkflow(req) {
		return DecisionDeny, nil
	}
	if req.ResourceNamespace != "" && req.ResourceNamespace != req.Principal.Namespace {
		return DecisionDeny, nil
	}
	return DecisionAllow, nil
}

// principalAllowsWorkflow enforces Principal.AllowedWorkflows for the
// operations the route layer can decide before a handler runs. It is shared by
// both shipped authorizers so the restriction cannot drift between them.
//
// Two rules apply to a restricted principal:
//
//  1. Creating a workflow or compiling an inline definition is refused outright.
//     Without this, a restricted token could mint a new workflow ID and then
//     address it, escaping the allow-list entirely.
//  2. A request that names a workflow (the route resolver's WorkflowID) must
//     name one on the list. The resolver for execution routes deliberately
//     leaves WorkflowID empty, so their enforcement happens in the handler
//     after the execution is loaded (fail-closed 404, matching IDOR defense).
func principalAllowsWorkflow(req AuthorizationRequest) bool {
	if !req.Principal.restrictedToWorkflows() {
		return true
	}
	switch req.Operation {
	case OpWorkflowRegister, OpWorkflowCreate:
		return false
	}
	if req.WorkflowID != "" && !req.Principal.AllowsWorkflow(req.WorkflowID) {
		return false
	}
	return true
}

// scopeImpliedBy reports whether one of principal's legacy scopes grants
// requiredScope. The table is intentionally one-way: a granular scope never
// grants its legacy parent, so a token issued read-only cannot mutate.
func scopeImpliedBy(principal Principal, requiredScope string) bool {
	for _, legacy := range impliedScopes[requiredScope] {
		if principal.HasScope(legacy) {
			return true
		}
	}
	return false
}

func principalAllowsOperation(principal Principal, operation, requiredScope string) bool {
	// An operation that discloses only the caller's own credential is granted by
	// authentication itself; the wrapper already authenticated before reaching
	// an Authorizer. See ScopeAuthenticatedOnly.
	if requiredScope == ScopeAuthenticatedOnly {
		return true
	}
	if !principal.HasScope(requiredScope) && !scopeImpliedBy(principal, requiredScope) {
		// The enrollment-issued runner surface keeps its own explicit operation
		// list. It is deliberately not part of impliedScopes: runner.resource
		// must never widen into a general execution grant.
		if !principal.HasScope(ScopeRunnerResource) {
			return false
		}
		switch operation {
		case OpSupplyRead, OpArtifactRead, OpExecutionSeed:
			return true
		default:
			return false
		}
	}
	// Drain/resume act on a runner that may serve several tenants. Keep this
	// additive scope in the shared authorization decision (rather than only in
	// the handler) so deny auditing and the no-directory-lookup guarantee follow
	// the same path as every other protected management operation. The handler
	// repeats the check as defense in depth for custom Authorizer implementations.
	switch operation {
	case OpManagementRunnerDrain, OpManagementRunnerResume:
		return principal.HasScope(ScopeManagementRunnerControlGlobal)
	default:
		return true
	}
}

// PrincipalAuthenticator verifies a credential and returns a trusted Principal.
// It replaces the bare WorkflowAuthenticator for the G1 authz path: the
// authenticator must return the principal, not just nil/error, so the
// authorizer and audit log have a verified identity.
type PrincipalAuthenticator interface {
	Authenticate(r *http.Request) (Principal, error)
}

// principalEntry is the server-configured identity bound to one bearer token.
// The token itself is never stored; only its sha256 is retained as the map key
// (see BearerPrincipalAuth). The namespace is server-issued and authoritative —
// callers cannot self-report namespace.
type principalEntry struct {
	subject          string
	namespaceID      string
	scopes           []string
	allowedWorkflows []string
}

// TokenPrincipalMapping binds one static bearer token to a server-issued
// (subject, namespace, scopes) triple. Used by NewBearerPrincipalAuthMulti to
// build a multi-namespace token registry (design §2.3 scheme A). The token must
// have at least 128 bits of entropy.
type TokenPrincipalMapping struct {
	Token     string
	Subject   string
	Namespace string
	Scopes    []string
	// AllowedWorkflows optionally confines this token to a fixed set of
	// workflow IDs. It is server-issued configuration, never caller input. An
	// empty list means unrestricted, preserving every existing token's access.
	AllowedWorkflows []string
}

// BearerPrincipalAuth maps static bearer tokens to verified principals. It
// supports multi-namespace operation: a registry of token-hash → principalEntry
// lets each token bind to its own (subject, namespace, scopes). The token
// comparison is sha256-keyed: the plaintext token is never retained in memory
// after construction, and token values are never logged (security policy §7
// password blacklist). The subject, namespace, and scopes are configured
// server-side, so a caller cannot self-report them — this is the IDOR defense
// (security policy §1a: identity must come from the server, never the client).
type BearerPrincipalAuth struct {
	// principalByHash maps token-hash → principalEntry. For the single-token
	// constructor the map has one entry. A map lookup by sha256 is not
	// constant-time across entries, but it reveals only the authentication
	// outcome (valid/invalid), not per-token timing that would aid enumeration
	// of which token matched.
	principalByHash map[[32]byte]principalEntry
}

// NewBearerPrincipalAuth creates a BearerPrincipalAuth that accepts the given
// single token and maps it to the given subject + scopes under the default
// namespace. This preserves G1 single-namespace backwards compatibility: when no
// multi-namespace token registry is configured, every authenticated caller is in
// namespace.Default. The token must have at least 128 bits of entropy.
func NewBearerPrincipalAuth(token, subject string, scopes []string) *BearerPrincipalAuth {
	return NewBearerPrincipalAuthMulti([]TokenPrincipalMapping{{
		Token: token, Subject: subject, Namespace: string(namespace.Default), Scopes: scopes,
	}})
}

// NewBearerPrincipalAuthMulti creates a BearerPrincipalAuth from a multi-token
// registry. Each mapping binds one token to its own (subject, namespace, scopes).
// At least one mapping is required; a duplicate token is rejected. An empty
// Namespace in a mapping is normalized to namespace.Default so the principal
// always carries a non-empty, key-safe namespace (required by NamespaceAwareAuthorizer
// and every downstream namespace-scoped store read).
func NewBearerPrincipalAuthMulti(mappings []TokenPrincipalMapping) *BearerPrincipalAuth {
	byHash := make(map[[32]byte]principalEntry, len(mappings))
	for _, m := range mappings {
		t := m.Namespace
		if t == "" {
			t = string(namespace.Default)
		}
		entry := principalEntry{
			subject:          m.Subject,
			namespaceID:      t,
			scopes:           m.Scopes,
			allowedWorkflows: m.AllowedWorkflows,
		}
		h := sha256.Sum256([]byte(m.Token))
		// Reject duplicate tokens at construction rather than silently shadowing
		// one principal with another.
		if _, exists := byHash[h]; exists {
			panic("apiserver: duplicate auth token in BearerPrincipalAuth registry")
		}
		byHash[h] = entry
	}
	return &BearerPrincipalAuth{principalByHash: byHash}
}

// Authenticate returns the Principal bound to the request's bearer token, or
// ErrWorkflowUnauthenticated. The returned Principal carries the server-issued
// Namespace so downstream namespace-scoped store reads and audit are consistent.
// A wrong token yields the same error as a missing one — no existence leak.
func (a *BearerPrincipalAuth) Authenticate(r *http.Request) (Principal, error) {
	hdr := r.Header.Get("Authorization")
	if !strings.HasPrefix(hdr, "Bearer ") {
		return Principal{}, ErrWorkflowUnauthenticated
	}
	token := strings.TrimPrefix(hdr, "Bearer ")
	if token == "" {
		return Principal{}, ErrWorkflowUnauthenticated
	}
	candidate := sha256.Sum256([]byte(token))
	entry, ok := a.principalByHash[candidate]
	if !ok {
		return Principal{}, ErrWorkflowUnauthenticated
	}
	return copyPrincipal(Principal{
		Subject:          entry.subject,
		Namespace:        entry.namespaceID,
		Scopes:           entry.scopes,
		AllowedWorkflows: entry.allowedWorkflows,
	}), nil
}

// AuthenticateRequest implements WorkflowAuthenticator so the same multi-token
// registry can gate the outer management middleware while the route-level authz
// wrapper supplies the principal, scopes, and namespace. It delegates to
// Authenticate and returns only the authentication error, so plaintext tokens
// are never retained and the outcome is simply valid/invalid.
func (a *BearerPrincipalAuth) AuthenticateRequest(r *http.Request) error {
	_, err := a.Authenticate(r)
	return err
}

// disabledPrincipalAuth is the dev authenticator that returns an anonymous
// principal with the wildcard scope. It must NOT be the production default.
type disabledPrincipalAuth struct{}

func (disabledPrincipalAuth) Authenticate(*http.Request) (Principal, error) {
	return Principal{Subject: "anonymous", Scopes: []string{"*"}}, nil
}

// DisabledPrincipalAuth returns the dev anonymous authenticator. It must not
// be used in production; Config.RequireWorkflowAuth enforces a real one.
func DisabledPrincipalAuth() PrincipalAuthenticator { return disabledPrincipalAuth{} }

// AuditEvent is one append-only audit record. Sensitive fields (token, full
// signal payload, approval data) must never appear here.
type AuditEvent struct {
	RequestID   string
	Principal   string
	Namespace   string
	Operation   string
	Resource    string
	WorkflowID  string
	ExecutionID string
	Decision    Decision
	Reason      string // deny reason code, not free text
	Outcome     string // admitted/denied/reconciled
	Phase       string // immutable audit phase: admission/outcome (T9)
	TraceID     string
	Timestamp   time.Time
	// Receipt correlation (T4 dead-letter receipt projector; T9 outcome
	// phase). Populated only by the receipt projection path; admission and
	// reconcile outcome rows leave them empty. ReceiptAuditID is the Redis
	// receipt audit_id and the projector's idempotency key.
	NodeID         string
	ActivationID   string
	EntryID        string
	ReceiptAuditID string
	// Revision is the resource version a mutation produced. Zero means "not
	// applicable" (reads, denials) or "not yet known" (admission row written
	// before the handler). Only the outcome row carries the resulting revision.
	// The resource CONTENT is never recorded here — only the version number.
	Revision uint64
}

// AuditSink is an append-only projection of authorization + mutation events.
// For G1 the in-memory/stdout sink is the projection; a durable sink (SQL) is
// the authoritative reconcile target and must be configured in production.
// A failing sink must fail-closed for mutations (admission written before the
// operation, outcome appended after).
type AuditSink interface {
	Append(ctx context.Context, ev AuditEvent) error
}

// InMemoryAuditSink is a dev/test audit sink that records events in memory.
// It is not authoritative and must not be the sole record in production.
type InMemoryAuditSink struct {
	mu     sync.Mutex
	events []AuditEvent
}

// NewInMemoryAuditSink returns an empty in-memory audit sink.
func NewInMemoryAuditSink() *InMemoryAuditSink { return &InMemoryAuditSink{} }

func (s *InMemoryAuditSink) Append(_ context.Context, ev AuditEvent) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, ev)
	return nil
}

// Events returns a copy of the recorded audit events.
func (s *InMemoryAuditSink) Events() []AuditEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]AuditEvent, len(s.events))
	copy(out, s.events)
	return out
}

// ErrAuditUnavailable is returned when the audit sink cannot accept an event.
// Mutations must fail-closed when the admission audit cannot be persisted.
var ErrAuditUnavailable = errors.New("apiserver: audit sink unavailable")

// authzContextKey carries the resolved Principal + AuthorizationRequest
// through the handler chain so handlers don't re-resolve operation/resource.
type authzContextKey struct{}

// principalFromRequest returns the Principal stored by the authz middleware.
func principalFromRequest(r *http.Request) (Principal, bool) {
	return principalFromContext(r.Context())
}

// principalFromContext is principalFromRequest for a handler that carries the
// request context but not the request itself (e.g. a helper invoked after the
// handler has handed ctx onward). The value is only ever written by the authz
// wrapper after it authenticated the caller.
func principalFromContext(ctx context.Context) (Principal, bool) {
	if ctx == nil {
		return Principal{}, false
	}
	p, ok := ctx.Value(authzContextKey{}).(Principal)
	return p, ok
}

// newRequestID returns a request id from the inbound header or a generated
// value. It is bounded in length and used only for audit correlation — never
// trusted as an identity.
func newRequestID(r *http.Request) string {
	if id := r.Header.Get("X-Request-ID"); id != "" {
		if len(id) > 128 {
			id = id[:128]
		}
		return id
	}
	return fmt.Sprintf("req-%d", time.Now().UnixNano())
}
