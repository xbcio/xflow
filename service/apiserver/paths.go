package apiserver

// User-facing HTTP path constants. These are the spec §7 target shapes;
// some are not yet registered — they are pending §9 route-migration targets,
// not dead constants in the ActivatePath sense. The §2.2 dead-constant guard
// (every exported constant must have a matching mux registration) lands in a
// later task; until then, treat a constant here as a contract, not proof of
// registration.
//
// runner-face paths live in service/protocol, not here.
const (
	// PathWorkflows serves both POST (register a definition) and GET (the
	// offset-paginated page list, spec §3.3) — the two are disambiguated by
	// method, not by a separate path constant. Both hang off the principal's
	// own namespace; neither reads a namespace from the request.
	PathWorkflows           = "/v1/workflows"
	PathWorkflowByID        = "/v1/workflows/{id}"
	PathWorkflowExecute     = "/v1/workflows/execute"
	PathWorkflowExecuteByID = "/v1/workflows/{id}/execute"
	// PathWorkflowValidate is the read-only design-time check: it compiles the
	// submitted definition and reports compile errors, ParamSpec findings and
	// warnings without writing to the registry or creating an execution. It is
	// a literal segment at the depth where {id} lives, so Go 1.22's mux prefers
	// it over any hypothetical workflow id "validate".
	PathWorkflowValidate = "/v1/workflows/validate"
	// PathWorkflowVersions lists one workflow's version history (the versioning
	// design §2.2): the current version first, then retired versions
	// newest-retirement first. Rows are labels — version, definition hash,
	// registry revision, current/archived — and deliberately carry no
	// definition body, for the same reason a workflow list row does not.
	PathWorkflowVersions = "/v1/workflows/{id}/versions"
	// PathWorkflowVersionByID reads one version of a workflow: the current
	// version resolves to the live record, a retired one to the payload
	// captured when it was retired (versioning design §2.2). It is where the
	// definition the version list deliberately omits is read back, one version
	// at a time.
	PathWorkflowVersionByID = "/v1/workflows/{id}/versions/{version}"
	// PathWorkflowRollback installs a retired version as the workflow's current
	// record under the same id, atomically (versioning design §2.4). It is a
	// definition update — that is what a rollback changes — so its operation is
	// the same workflowdefinition.update PUT /v1/workflows/{id} carries.
	PathWorkflowRollback = "/v1/workflows/{id}/rollback"
	// Drafts are proposed definitions awaiting review (ADR-D4). The collection
	// serves POST (create a pending-review draft) and GET (list), and the
	// by-id route serves GET (detail). The three transitions are separate
	// paths because each has its own scope decision and its own refusal:
	// approve/reject require workflow.draft.approve, publish requires
	// workflow.write. A draft has no existence apart from its workflow, so
	// every route is scoped under the workflow id it proposes a definition for.
	PathWorkflowDrafts       = "/v1/workflows/{id}/drafts"
	PathWorkflowDraftByID    = "/v1/workflows/{id}/drafts/{draft_id}"
	PathWorkflowDraftApprove = "/v1/workflows/{id}/drafts/{draft_id}/approve"
	PathWorkflowDraftReject  = "/v1/workflows/{id}/drafts/{draft_id}/reject"
	PathWorkflowDraftPublish = "/v1/workflows/{id}/drafts/{draft_id}/publish"
	// PathWorkflowConcurrencyReset is the operator reset for one workflow's
	// concurrency state: the slot holders and queue members keyed by the
	// caller's namespace plus the workflow NAME. The segment is {name}, not
	// {id}, because concurrency is keyed by name — a run is admitted under the
	// definition name, and the reset must address the same key. The namespace
	// is never in the path or body: it comes from the authenticated principal
	// (IDOR), so a caller can only ever reach its own namespace's state.
	PathWorkflowConcurrencyReset = "/v1/workflows/{name}/concurrency/reset"

	// PathExecutions serves both POST (the entry-seed endpoint, runner protocol
	// face, spec §0.1) and GET (the offset-paginated execution collection read,
	// spec §3.3) — the two are disambiguated by method, not by a separate path
	// constant. The two are not merely different verbs on one resource: POST is a runner admission mutation (OpExecutionSeed) and
	// GET is a tenant-scoped read (OpExecutionRead), and the authz wrapper takes
	// that distinction from the registered pattern rather than from the request.
	PathExecutions = "/v1/executions"
	// PathExecutionStats is the bounded status aggregate over the caller's own
	// namespace: counts per lifecycle status for a required [created_after,
	// created_before) window, plus an optional UTC-aligned histogram. It is a
	// literal segment at the depth where {id} lives, and Go 1.22's mux prefers
	// the literal, so no execution may be addressed by the id "stats".
	PathExecutionStats = "/v1/executions/stats"
	PathExecutionByID  = "/v1/executions/{id}"
	// PathExecutionChildren is the parent→children read: live backend children
	// merged with the durable SQL projection, de-duplicated and paged. It is a
	// read (OpExecutionRead) and enforces the same AllowedWorkflows filter as
	// the parent inspect.
	PathExecutionChildren   = "/v1/executions/{id}/children"
	PathExecutionCancel     = "/v1/executions/{id}/cancel"
	PathExecutionPause      = "/v1/executions/{id}/pause"
	PathExecutionResume     = "/v1/executions/{id}/resume"
	PathExecutionRerun      = "/v1/executions/{id}/rerun"
	PathExecutionSignals    = "/v1/executions/{id}/signals"
	PathExecutionSignalByID = "/v1/executions/{id}/signals/{name}"
	// PathExecutionCallbacks mints a signed, one-time resume callback URL for a
	// waiting node. It is authenticated (execution.signal) and scoped to the
	// caller's namespace; the mint response carries a bearer-like token that
	// must never be logged.
	PathExecutionCallbacks = "/v1/executions/{id}/callbacks"
	// PathResumeCallback is the public one-time consume route. It is mounted
	// OUTSIDE the authz wrapper because the signed token is its authentication,
	// mirroring PathWebhookEntry; the token is single-use through
	// engine.ResumeNonceStore.
	PathResumeCallback = "/v1/callbacks/resume/{token}"
	PathExecutionWait  = "/v1/executions/{id}/wait"
	// PathExecutionEvents is the resumable Server-Sent Events stream of node
	// and execution lifecycle events. It is a read (OpExecutionRead) and is
	// deliberately not part of the execute admission pool; it has its own
	// connection guard.
	PathExecutionEvents = "/v1/executions/{id}/events"

	// PathOverview is the tenant dashboard read: 24h/7d KPIs, a 24-bucket
	// status histogram, the top failing workflows, and (only for a caller that
	// also holds management.runner.list) a cluster segment. It is a literal
	// top-level path, not a sub-resource of /v1/executions, because it composes
	// several execution aggregates into one cached response.
	PathOverview = "/v1/overview"

	// Schedules are the runtime overlays on a workflow's cron and timer trigger
	// nodes: what an operator may retime or pause WITHOUT registering a new
	// workflow version. They live under the workflow because a schedule has no
	// existence apart from the node that declares it — there is no /v1/schedules
	// collection, and no way to address one without naming its workflow. The
	// {node} segment is the trigger node's name, the same identity the
	// definition and the entry unit use.
	//
	// PathWorkflowScheduleByNode serves GET (one schedule) and PATCH (write its
	// overlay); the verbs that are not the overlay itself — pause, resume,
	// backfill, dropping the overlay — are separate paths, because each is a
	// distinct operation with its own scope decision in the audit trail.
	PathWorkflowSchedules        = "/v1/workflows/{id}/schedules"
	PathWorkflowScheduleByNode   = "/v1/workflows/{id}/schedules/{node}"
	PathWorkflowScheduleOverride = "/v1/workflows/{id}/schedules/{node}/override"
	PathWorkflowSchedulePause    = "/v1/workflows/{id}/schedules/{node}/pause"
	PathWorkflowScheduleResume   = "/v1/workflows/{id}/schedules/{node}/resume"
	PathWorkflowScheduleBackfill = "/v1/workflows/{id}/schedules/{node}/backfill"

	// PathNodeTypes lists the NodeFormSchema of every node type registered in
	// the server process; PathNodeTypeByType serves one (?version= selects a
	// version, latest when omitted).
	PathNodeTypes      = "/v1/node-types"
	PathNodeTypeByType = "/v1/node-types/{type}"

	// PathWorkflowSchema is the static, read-only JSON Schema for
	// types.WorkflowDef, served for agent discovery.
	PathWorkflowSchema = "/v1/schemas/workflow.json"
	// PathExpressionsReference is the static, read-only reference for the
	// expression language: syntax, context roots, and callable functions.
	PathExpressionsReference = "/v1/expressions/reference"

	// PathCurrentUser reports the caller's own verified identity (subject,
	// namespace, scopes). It is registered only on the principal-auth path: the
	// response is a verified subject, and a server without a
	// PrincipalAuthenticator has none to report.
	PathCurrentUser = "/v1/current-user"

	PathSupplyByName     = "/v1/supplies/{name}"
	PathArtifactByDigest = "/v1/artifacts/{digest}"
	// PathArtifacts is the upload route (POST). Registered under the same
	// conditions as PathArtifactByDigest.
	PathArtifacts = "/v1/artifacts"

	// PathWebhookEntry is the server-hosted webhook entry route. The workflow
	// id and entry unit are in the PATH rather than in a header or a query so
	// the sender's URL is the whole address of one entry — the shape every
	// webhook provider's configuration form expects. The HTTP method is NOT part
	// of the pattern: it belongs to the entry's own webhook node (its `method`
	// parameter), so the mux cannot select on it and the handler compares.
	//
	// It is registered OUTSIDE the authz wrapper on purpose: the authentication
	// for this route is the per-entry HMAC signature, which is what an external
	// sender can actually produce. See module_webhook.go.
	PathWebhookEntry = "/v1/hooks/{namespace}/{workflow_id}/{entry_unit}"

	PathManagementLeader     = "/v1/management/leader"
	PathManagementRunners    = "/v1/management/runners"
	PathManagementRunnerByID = "/v1/management/runners/{id}"
	// PathManagementRunnerRevokeIdentity kills one runner's issued identity
	// (T6). It reuses the {id} wildcard name PathManagementRunnerByID already
	// uses, rather than {runnerID} — the two are read by different mux
	// registrations, and the wildcard NAME in the registration pattern must
	// match r.PathValue's argument byte-for-byte or PathValue silently returns
	// "" with no compile error, no panic, and no log.
	PathManagementRunnerRevokeIdentity = "/v1/management/runners/{id}/revoke-identity"
	// Drain / resume are platform-operator controls. They deliberately do not
	// imply remote process shutdown or force cancellation of leased tasks.
	PathManagementRunnerDrain  = "/v1/management/runners/{id}/drain"
	PathManagementRunnerResume = "/v1/management/runners/{id}/resume"
	PathManagementExecByID     = "/v1/management/executions/{id}"
	PathManagementDeadLetters  = "/v1/management/dead-letters/{execID}"
	PathManagementDLReplay     = "/v1/management/dead-letters/{execID}/replay"

	PathManagementRunnerPools          = "/v1/management/runner-pools"
	PathManagementRunnerPoolByID       = "/v1/management/runner-pools/{id}"
	PathManagementRunnerPoolTokens     = "/v1/management/runner-pools/{id}/tokens"
	PathManagementRunnerPoolTokenByID  = "/v1/management/runner-pools/{id}/tokens/{token_id}"
	PathManagementRunnerPoolTokenAudit = "/v1/management/runner-pools/{id}/tokens/{token_id}/audit"
	PathManagementRunnerPoolRunners    = "/v1/management/runner-pools/{id}/runners"

	PathHealthz = "/healthz"
	PathReadyz  = "/readyz"
)

// UserFacingPaths enumerates every user-facing HTTP path this server exposes.
// Go cannot reflect over constants, so the enumerable form is what both the
// §2.2 dead-constant guard and the §10 contract guard read. Adding a constant
// above without adding it here is the same defect class the guards exist to
// catch, so keep the two in lockstep.
//
// runner-face paths are deliberately absent: per spec §10 the OpenAPI contract
// describes only the user face. POST /v1/executions (entry-seed) is a runner
// protocol-face endpoint (§0.1) and is likewise absent — its bare 409 body
// shape is a load-bearing offset-safety contract, not an OpenAPI schema.
//
// PathExecutions IS listed, and the asymmetry with the paragraph above is the
// point: the constant is shared by two methods, and membership here is decided
// per path. The POST on it stays out of the contract (runner protocol face, as
// just described); the GET on it is the offset-paginated collection read, which
// is as user-facing as GET /v1/workflows and MUST appear in the contract. The
// contract's operations decide, not this list — this list only says the path is
// part of the user face.
var UserFacingPaths = []string{
	PathWorkflows,
	PathWorkflowByID,
	PathWorkflowExecute,
	PathWorkflowExecuteByID,
	PathWorkflowValidate,
	PathWorkflowVersions,
	PathWorkflowVersionByID,
	PathWorkflowRollback,
	PathWorkflowDrafts,
	PathWorkflowDraftByID,
	PathWorkflowDraftApprove,
	PathWorkflowDraftReject,
	PathWorkflowDraftPublish,
	PathWorkflowConcurrencyReset,

	PathWorkflowSchedules,
	PathWorkflowScheduleByNode,
	PathWorkflowScheduleOverride,
	PathWorkflowSchedulePause,
	PathWorkflowScheduleResume,
	PathWorkflowScheduleBackfill,

	PathOverview,

	PathExecutions,
	PathExecutionStats,
	PathExecutionByID,
	PathExecutionChildren,
	PathExecutionCancel,
	PathExecutionPause,
	PathExecutionResume,
	PathExecutionRerun,
	PathExecutionSignals,
	PathExecutionSignalByID,
	PathExecutionCallbacks,
	PathResumeCallback,
	PathExecutionWait,
	PathExecutionEvents,

	PathNodeTypes,
	PathNodeTypeByType,

	PathWorkflowSchema,
	PathExpressionsReference,

	PathCurrentUser,

	PathSupplyByName,
	PathArtifactByDigest,
	PathArtifacts,

	PathWebhookEntry,

	PathManagementLeader,
	PathManagementRunners,
	PathManagementRunnerByID,
	PathManagementRunnerRevokeIdentity,
	PathManagementRunnerDrain,
	PathManagementRunnerResume,
	PathManagementExecByID,
	PathManagementDeadLetters,
	PathManagementDLReplay,

	PathManagementRunnerPools,
	PathManagementRunnerPoolByID,
	PathManagementRunnerPoolTokens,
	PathManagementRunnerPoolTokenByID,
	PathManagementRunnerPoolTokenAudit,
	PathManagementRunnerPoolRunners,

	PathHealthz,
	PathReadyz,
}
