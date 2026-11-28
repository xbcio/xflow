package store

import (
	"time"

	"github.com/xbcio/xflow/types"
)

// ExecutionRecord holds the persistent state of a workflow execution. It is a
// domain record: ORM schema concerns (table name, GORM tags) live in
// store/sqlstore's internal dbExecution type, not here.
type ExecutionRecord struct {
	ID          uint64
	ExecutionID types.ExecutionID
	// Namespace is the server-issued isolation scope this execution belongs to.
	// It comes from the request context (namespace.FromContext) at the moment
	// the execution is created; it is never a client-supplied value and is only
	// ever read back as a read-scope, never as an authorization token.
	//
	// The empty string means UNATTRIBUTED, and it is not equivalent to "the
	// default namespace". Two things produce it: a writer that did not set the
	// field, and every row written before the column existed (db/xflow_schema.sql
	// adds it NOT NULL DEFAULT '' precisely so the migration is a pure ADD
	// COLUMN). ListExecutions and CountExecutions reject an empty scope outright
	// and never match an empty value, so an unattributed row is invisible to
	// every namespace — deliberately: it is better to under-report an execution
	// than to show one tenant another tenant's row.
	Namespace string
	// WorkflowID is the server-assigned id of the workflow this execution ran,
	// taken from the definition attached to the submission context at creation
	// time. It is an identity, not a display string: WorkflowName is the latter
	// and two namespaces can hold the same name.
	//
	// The empty string means UNATTRIBUTED, and — exactly like Namespace — it is
	// not equivalent to "some workflow". Two things produce it: an inline
	// definition that carries no id, and every row written before the column
	// existed (db/xflow_schema.sql adds it NOT NULL DEFAULT '' so the migration
	// is a pure ADD COLUMN). ListExecutions only matches a non-empty
	// WorkflowID filter by exact equality, so an unattributed row is invisible
	// to every workflow filter — deliberately: it is better to under-report an
	// execution than to attribute it to a workflow it may not have run.
	WorkflowID   types.WorkflowID
	WorkflowName string
	// ParentExecutionID is the execution this one derives from: a sub-workflow
	// child's parent, or the source of a rerun. Empty for a root execution.
	// Together with ParentNode and RerunFrom it is the durable parent→children
	// index, which outlives the live backend's transient child set.
	ParentExecutionID types.ExecutionID
	// ParentNode is the parent execution's node that started this child, set
	// only on a sub-workflow child.
	ParentNode string
	// RerunFrom is the node a rerun starts at, set only on a rerun-derived
	// execution.
	RerunFrom   string
	WorkflowDef []byte
	Params      []byte
	// PatchedNodes is the JSON array of ancestor node names whose results a
	// rerun was GIVEN instead of copying from the parent. It is written once at
	// creation and never rewritten; NULL/empty means "no patched rerun". It is
	// stored as JSON because the list is an immutable audit fact whose shape
	// belongs to the domain record, not to a separate child table.
	PatchedNodes []byte
	Runtime      []byte
	TraceID      string
	SpanID       string
	Status       types.ExecutionStatus
	Error        string
	// TriggerKind records the server-derived path that started the execution
	// (types.TriggerKind*). Empty is UNKNOWN — a row written before the column
	// existed, or a creation path with no source to record — and is never
	// rendered as a specific kind.
	TriggerKind string
	// NodeTotal is the number of nodes the execution's graph contained, stamped
	// once at creation so a list row can render node progress without reading
	// the workflow_def JSON blob. 0 means UNKNOWN (a pre-column row or a seed
	// with no graph), not "a graph with no nodes".
	NodeTotal int
	// FinishedAt is the moment the execution FIRST reached a terminal status —
	// write-once, exactly like NodeRecord.FinishedAt: a duplicate terminal write
	// (or a retry that arrives after completion) never moves it, and a
	// non-terminal transition never sets it. nil means the fact never happened:
	// a live execution, or a row written before the column existed.
	FinishedAt *time.Time
	CreatedAt  time.Time
	UpdatedAt  time.Time
}

// NodeRecord holds the persistent state of a single node within an execution.
// Domain record; ORM schema lives in store/sqlstore.dbNode.
type NodeRecord struct {
	ID          uint64
	ExecutionID types.ExecutionID
	NodeName    string
	NodeType    string
	Status      types.NodeStatus
	LeaseID     string
	LeaseToken  string
	Attempt     int
	Output      []byte
	Port        string
	// ErrorKind, ErrorCode and Retryable are the node failure's machine-readable
	// classification, projected from the engine snapshot exactly as they are
	// stored there. Retryable is a pointer because nil ("never classified") is
	// a different fact from false ("classified non-retryable"); SQL persists it
	// as a nullable column and the memstore keeps the pointer tri-state.
	ErrorKind    types.ErrorKind
	ErrorCode    string
	Retryable    *bool
	SignalName   string
	SignalConfig []byte
	Timeout      *time.Time
	// StartedAt / FinishedAt are the node's timing facts, captured by the state
	// layer: the issue time of the first lease and the moment the node first
	// reached a terminal status. They are write-once — an upsert never replaces
	// a non-NULL value — because a retry must not move the start line and a
	// duplicate terminal write must not move the end line. nil means the fact
	// never happened: a skipped or seeded node never started, a live one has
	// not finished, and rows written before the columns existed carry NULL.
	StartedAt  *time.Time
	FinishedAt *time.Time
	CreatedAt  time.Time
	UpdatedAt  time.Time
}

// SignalRecord holds a signal payload delivered to a workflow execution.
// Domain record; ORM schema lives in store/sqlstore.dbSignal.
type SignalRecord struct {
	ID          uint64
	ExecutionID types.ExecutionID
	SignalName  string
	Payload     []byte
	Status      types.SignalStatus
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

// WorkflowDraftStatus is the review lifecycle of a WorkflowDraftRecord.
//
// The transitions are deliberately one-way and narrow: a draft is created
// pending_review, a reviewer may move it to approved or rejected, and only an
// approved draft may be published. There is no path back from published, and a
// rejected draft is never resurrected — a new draft is created instead, which
// keeps the review history append-only in practice.
type WorkflowDraftStatus string

const (
	WorkflowDraftStatusPendingReview WorkflowDraftStatus = "pending_review"
	WorkflowDraftStatusApproved      WorkflowDraftStatus = "approved"
	WorkflowDraftStatusRejected      WorkflowDraftStatus = "rejected"
	WorkflowDraftStatusPublished     WorkflowDraftStatus = "published"
)

// IsValid reports whether s is one of the four declared statuses. An empty
// status is NOT valid on read-back: a stored row always carries one, and a
// store that returned "" would hide a corrupted row behind a permissive filter.
func (s WorkflowDraftStatus) IsValid() bool {
	switch s {
	case WorkflowDraftStatusPendingReview, WorkflowDraftStatusApproved,
		WorkflowDraftStatusRejected, WorkflowDraftStatusPublished:
		return true
	}
	return false
}

// WorkflowDraftRecord is one proposed workflow definition awaiting review.
//
// It is a domain record: ORM schema concerns live in store/sqlstore's dbWorkflowDraft.
// The JSON columns are kept as raw bytes for the same reason ExecutionRecord
// keeps WorkflowDef as bytes — the store is not the authority on their shape,
// and the API layer decodes and re-validates them at the boundary.
//
// The definition is stored even when it is invalid? No: the API rejects an
// invalid definition before creating a draft, so a stored draft always has a
// validation_report that says valid=true. The report is retained anyway because
// it is the evidence of WHAT was checked at submission time, and a later
// validator change must not silently reinterpret an approved draft.
type WorkflowDraftRecord struct {
	ID        uint64
	DraftID   string
	Namespace string
	// WorkflowID is the workflow the draft proposes a definition for. It is
	// the path id the caller addressed; publishing installs the definition
	// under this identity rather than minting a new one.
	WorkflowID types.WorkflowID
	Status     WorkflowDraftStatus
	// Definition is the submitted WorkflowDef JSON.
	Definition []byte
	// EditorMetadata is the optional WorkflowEditorMetadata JSON.
	EditorMetadata []byte
	// ValidationReport is the validation response JSON captured when the draft
	// was submitted.
	ValidationReport []byte
	// Author is the principal subject that created the draft.
	Author string
	// Comment is the author's submission note.
	Comment string
	// Reviewer and ReviewComment are set by the approve/reject transition.
	Reviewer      string
	ReviewComment string
	// ReviewedAt is when the approve/reject decision landed. nil until then.
	ReviewedAt *time.Time
	// PublishedVersion is the version label the definition was published as.
	PublishedVersion string
	// PublishedAt is when the publish transition landed. nil until then.
	PublishedAt *time.Time
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

// AuditRecord holds one append-only authorization / mutation audit event.
// It is the durable projection of the in-process authz decision: identity
// (subject/namespace), operation, resource ids, decision, reason, outcome, and
// trace correlation. It must NEVER carry secrets (tokens, payloads,
// credentials). The authoritative operation receipts (Redis) are reconciled
// against the audit log; the audit log is not itself the source of truth
// for execution state.
//
// The receipt-correlation fields (NodeID, ActivationID, EntryID,
// ReceiptAuditID) are populated only by the dead-letter receipt projector
// (T4) and, later, T9's general outcome-phase worker. Admission/outcome
// audit rows leave them empty. ReceiptAuditID is the Redis receipt's
// audit_id (requestID:ts_ms); it is the idempotency key for receipt
// projection — the projector skips appending when a row with the same
// ReceiptAuditID already exists, so a retry after a lost SQL write does not
// duplicate the projection. The Redis receipt remains authoritative; this
// row is the durable secondary projection reconciled against it.
//
// Domain record; ORM schema lives in store/sqlstore.dbAuditEvent.
type AuditRecord struct {
	ID          uint64
	SeqID       uint64 // monotonic cursor key: maps to xflow_audit_events.id (AUTO_INCREMENT)
	RequestID   string
	Principal   string
	Namespace   string
	Operation   string
	Resource    string
	WorkflowID  string
	ExecutionID string
	Decision    string
	Reason      string
	Outcome     string // admitted / denied / reconciled
	TraceID     string
	Timestamp   time.Time
	// Phase is the immutable audit phase this row records: "admission"
	// (pre-handler fail-closed admission audit), "outcome" (post-handler
	// reconciled/failed outcome, written inline or by the T9 reconcile
	// worker), or "receipt" (T4 dead-letter replay receipt projection).
	// The (Namespace, RequestID, Phase) triple is the reconcile worker's
	// idempotency key: at most one outcome row per admitted request.
	Phase          string
	NodeID         string // receipt correlation: node name (dead-letter replay)
	ActivationID   string // receipt correlation: activation id
	EntryID        string // receipt correlation: dead-letter entry id
	ReceiptAuditID string // receipt correlation: Redis receipt audit_id (idempotency key)
	// Revision is the resource version this row refers to — for a supply write,
	// the revision the content ended up at. Zero means "not applicable" or
	// "not yet known" (an admission row is written before the handler runs).
	// The audited CONTENT is never recorded, only its version.
	Revision uint64
}
