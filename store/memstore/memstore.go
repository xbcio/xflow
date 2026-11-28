package memstore

import (
	"context"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/store"
	"github.com/xbcio/xflow/types"
)

// Store is an in-memory implementation of store.Store and
// store.Transactor for testing.
type Store struct {
	mu         sync.Mutex
	executions map[types.ExecutionID]*store.ExecutionRecord
	nodes      map[string]*store.NodeRecord     // key: "execID/nodeName"
	signals    map[string]*signalEntry          // key: "execID/signalName"
	supplies   map[string]*store.SupplyResource // key: "namespace/name"
	// scheduleOverrides keyed by "namespace/workflowID/node" — see
	// scheduleOverrideKey.
	scheduleOverrides map[string]*store.ScheduleOverride
	// workflowDrafts keyed by "namespace/workflowID/draftID" — see
	// workflowDraftKey.
	workflowDrafts map[string]*store.WorkflowDraftRecord
	audit          []*store.AuditRecord
	nextID         uint64
}

type signalEntry struct {
	record *store.SignalRecord
	status types.SignalStatus // "active", "consumed", "revoked"
}

// compile-time interface checks
var (
	_ store.Store                 = (*Store)(nil)
	_ store.Transactor            = (*Store)(nil)
	_ store.AuditReconciler       = (*Store)(nil)
	_ store.ScopedAuditReconciler = (*Store)(nil)
	_ store.Supplies              = (*Store)(nil)
	_ store.ScheduleOverrideStore = (*Store)(nil)
	_ store.WorkflowDraftStore    = (*Store)(nil)
	_ store.LatestExecutionReader = (*Store)(nil)
)

// New creates a new in-memory store.
var _ store.ChildExecutionReader = (*Store)(nil)

func New() *Store {
	return &Store{
		executions:        make(map[types.ExecutionID]*store.ExecutionRecord),
		nodes:             make(map[string]*store.NodeRecord),
		signals:           make(map[string]*signalEntry),
		supplies:          make(map[string]*store.SupplyResource),
		scheduleOverrides: make(map[string]*store.ScheduleOverride),
		workflowDrafts:    make(map[string]*store.WorkflowDraftRecord),
	}
}

// Transaction runs fn against this store, rolling back all writes if fn returns
// an error. It is a test-grade approximation: state is snapshotted before fn and
// restored on error. Unlike a real DB it does not isolate concurrent callers, so
// tests should not run overlapping transactions on the same Store.
func (s *Store) Transaction(_ context.Context, fn func(st store.Set) error) error {
	s.mu.Lock()
	snapExec := cloneExecutions(s.executions)
	snapNodes := cloneNodes(s.nodes)
	snapSignals := cloneSignals(s.signals)
	snapSupplies := cloneSupplies(s.supplies)
	snapOverrides := cloneScheduleOverrides(s.scheduleOverrides)
	snapDrafts := cloneWorkflowDrafts(s.workflowDrafts)
	snapAudit := cloneAudit(s.audit)
	snapID := s.nextID
	s.mu.Unlock()

	bundle := store.Set{Execution: s, Node: s, Signal: s, Audit: s}
	if err := fn(bundle); err != nil {
		s.mu.Lock()
		s.executions = snapExec
		s.nodes = snapNodes
		s.signals = snapSignals
		s.supplies = snapSupplies
		s.scheduleOverrides = snapOverrides
		s.workflowDrafts = snapDrafts
		s.audit = snapAudit
		s.nextID = snapID
		s.mu.Unlock()
		return err
	}
	return nil
}

func cloneExecutions(m map[types.ExecutionID]*store.ExecutionRecord) map[types.ExecutionID]*store.ExecutionRecord {
	out := make(map[types.ExecutionID]*store.ExecutionRecord, len(m))
	for k, v := range m {
		cp := *v
		out[k] = &cp
	}
	return out
}

func cloneNodes(m map[string]*store.NodeRecord) map[string]*store.NodeRecord {
	out := make(map[string]*store.NodeRecord, len(m))
	for k, v := range m {
		cp := *v
		cp.Retryable = copyBool(v.Retryable)
		out[k] = &cp
	}
	return out
}

func cloneSignals(m map[string]*signalEntry) map[string]*signalEntry {
	out := make(map[string]*signalEntry, len(m))
	for k, v := range m {
		recCp := *v.record
		out[k] = &signalEntry{record: &recCp, status: v.status}
	}
	return out
}

func cloneAudit(in []*store.AuditRecord) []*store.AuditRecord {
	if in == nil {
		return nil
	}
	out := make([]*store.AuditRecord, len(in))
	for i, v := range in {
		cp := *v
		out[i] = &cp
	}
	return out
}

func (s *Store) nextAutoID() uint64 {
	s.nextID++
	return s.nextID
}

func nodeKey(id types.ExecutionID, name string) string {
	return string(id) + "/" + name
}

func signalKey(id types.ExecutionID, name string) string {
	return string(id) + "/" + name
}

// ---------------------------------------------------------------------------
// Executions
// ---------------------------------------------------------------------------

func (s *Store) CreateExecution(_ context.Context, rec *store.ExecutionRecord) error {
	if err := store.ValidateExecutionWorkflowID(string(rec.WorkflowID)); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	rec.ID = s.nextAutoID()
	cp := *rec
	s.executions[rec.ExecutionID] = &cp
	return nil
}

func (s *Store) UpdateExecutionStatus(_ context.Context, id types.ExecutionID, status types.ExecutionStatus, errMsg string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.executions[id]
	if !ok {
		return store.ErrNotFound
	}
	rec.Status = status
	rec.Error = errMsg
	rec.UpdatedAt = time.Now()
	// Write-once, like the SQL backend's COALESCE: the first terminal instant
	// wins, a duplicate terminal write never moves it, and a non-terminal
	// transition never sets it.
	if store.IsTerminalExecutionStatus(status) && rec.FinishedAt == nil {
		finished := rec.UpdatedAt
		rec.FinishedAt = &finished
	}
	return nil
}

func (s *Store) GetExecution(_ context.Context, id types.ExecutionID) (*store.ExecutionRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.executions[id]
	if !ok {
		return nil, store.ErrNotFound
	}
	cp := *rec
	return &cp, nil
}

// ListExecutions returns one page of ns's executions, newest first. It mirrors
// store/sqlstore's query exactly, including the fail-closed scope check: the
// two backends are contract-tested against each other by
// store/storetest.ExecutionsContract, and "the memstore is the loose one" is
// how a cross-tenant listing would first appear.
func (s *Store) ListExecutions(_ context.Context, ns namespace.Namespace, filter store.ExecutionFilter, opts store.ListOptions) ([]*store.ExecutionRecord, error) {
	scope, err := s.scopedExecutions(ns, filter)
	if err != nil {
		return nil, err
	}
	page := paginate(scope, opts)
	// Non-nil even when empty: the API spec requires `list: []`, not null.
	out := make([]*store.ExecutionRecord, 0, len(page))
	for _, rec := range page {
		cp := *rec
		out = append(out, &cp)
	}
	return out, nil
}

// CountExecutions returns the size of the whole filtered set in ns — the same
// set ListExecutions pages through, so a page and its total cannot disagree.
func (s *Store) CountExecutions(_ context.Context, ns namespace.Namespace, filter store.ExecutionFilter) (int64, error) {
	scope, err := s.scopedExecutions(ns, filter)
	if err != nil {
		return 0, err
	}
	return int64(len(scope)), nil
}

// ListChildExecutions returns one page of an execution's children in the
// caller's namespace, newest first. It mirrors sqlstore's query: the namespace
// scope is required and exact, parent_execution_id is exact equality, and an
// empty parent id never widens to every execution.
func (s *Store) ListChildExecutions(_ context.Context, ns namespace.Namespace, parentID types.ExecutionID, page, pageSize int) ([]*store.ExecutionRecord, int64, error) {
	if err := store.ValidateNamespaceScope(ns); err != nil {
		return nil, 0, err
	}
	if parentID == "" {
		return []*store.ExecutionRecord{}, 0, nil
	}
	s.mu.Lock()
	scope := make([]*store.ExecutionRecord, 0)
	for _, rec := range s.executions {
		if rec.Namespace != string(ns) || rec.ParentExecutionID != parentID {
			continue
		}
		cp := *rec
		scope = append(scope, &cp)
	}
	s.mu.Unlock()
	sortExecutionsNewestFirst(scope)
	total := int64(len(scope))
	if pageSize <= 0 {
		return scope, total, nil
	}
	if page < 1 {
		page = 1
	}
	offset := (page - 1) * pageSize
	if offset >= len(scope) {
		return []*store.ExecutionRecord{}, total, nil
	}
	end := offset + pageSize
	if end > len(scope) {
		end = len(scope)
	}
	return scope[offset:end], total, nil
}

// LatestExecutions implements store.LatestExecutionReader for the in-memory
// backend. It applies the same fail-closed scope check as ListExecutions, then
// scans once for every requested workflow; the set is small enough that a
// second index would be cost without benefit.
//
// The ordering is deliberately NOT sortExecutionsNewestFirst: that helper
// orders listings by the auto-increment id (the pagination tiebreak), while
// this contract breaks CreatedAt ties by ExecutionID ascending. Both are total;
// they are simply two different documented orders, and the shared contract
// pins this one.
func (s *Store) LatestExecutions(_ context.Context, ns namespace.Namespace, workflowIDs []types.WorkflowID) (map[types.WorkflowID]*store.ExecutionRecord, error) {
	if err := store.ValidateNamespaceScope(ns); err != nil {
		return nil, err
	}
	out := make(map[types.WorkflowID]*store.ExecutionRecord, len(workflowIDs))
	if len(workflowIDs) == 0 {
		return out, nil
	}
	// Drop ids that cannot name a stored workflow before scanning: an empty id
	// would only select unattributed rows, and an over-long one exceeds the
	// persisted column. Both answers are "no execution", not an error.
	wanted := make(map[types.WorkflowID]struct{}, len(workflowIDs))
	for _, id := range workflowIDs {
		if id == "" || store.ValidateExecutionWorkflowID(string(id)) != nil {
			continue
		}
		wanted[id] = struct{}{}
	}
	if len(wanted) == 0 {
		return out, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, rec := range s.executions {
		if rec.Namespace != string(ns) {
			continue
		}
		if _, ok := wanted[rec.WorkflowID]; !ok {
			continue
		}
		cur, ok := out[rec.WorkflowID]
		if !ok || executionIsNewer(rec, cur) {
			cp := *rec
			out[rec.WorkflowID] = &cp
		}
	}
	return out, nil
}

// executionIsNewer reports whether a wins LatestExecutions' order against b:
// CreatedAt descending, then ExecutionID ascending. The tie-break is a total
// order because execution ids are unique, which is what makes repeated reads
// return the same row.
func executionIsNewer(a, b *store.ExecutionRecord) bool {
	if !a.CreatedAt.Equal(b.CreatedAt) {
		return a.CreatedAt.After(b.CreatedAt)
	}
	return a.ExecutionID < b.ExecutionID
}

// scopedExecutions applies the scope and filter, in the same order and with the
// same failures as the SQL backend. Scope validation comes first and is
// unconditional: a malformed namespace must not reach the matcher, so that no
// future filter can be the thing that accidentally makes an empty scope match.
func (s *Store) scopedExecutions(ns namespace.Namespace, filter store.ExecutionFilter) ([]*store.ExecutionRecord, error) {
	if err := store.ValidateNamespaceScope(ns); err != nil {
		return nil, err
	}
	if err := filter.Validate(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var scope []*store.ExecutionRecord
	for _, rec := range s.executions {
		if !executionMatchesFilter(rec, ns, filter) {
			continue
		}
		scope = append(scope, rec)
	}
	sortExecutionsNewestFirst(scope)
	return scope, nil
}

// executionMatchesFilter is the one definition of "this row is in scope" for
// the in-memory backend: the namespace equality and every optional filter, in
// the same order and with the same fail-closed rules as the SQL query builder.
// scopedExecutions and the overview aggregations all call it, so a listing page
// and the counters computed over the same filter cannot disagree.
func executionMatchesFilter(rec *store.ExecutionRecord, ns namespace.Namespace, filter store.ExecutionFilter) bool {
	// Exact equality against a scope that is known non-empty, so a record
	// with an empty namespace can never be selected.
	if rec.Namespace != string(ns) {
		return false
	}
	if statuses := filter.StatusSet(); len(statuses) > 0 {
		matched := false
		for _, status := range statuses {
			if rec.Status == status {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	// Prefix match on EITHER identity column: the execution id or the workflow
	// id it was submitted under. Validate() already restricted the prefix to the
	// id alphabet, so a plain strings.HasPrefix is exactly the
	// `LIKE 'x%' ESCAPE '!'` the SQL backend runs on both columns.
	if filter.Query != "" &&
		!strings.HasPrefix(string(rec.ExecutionID), filter.Query) &&
		!strings.HasPrefix(string(rec.WorkflowID), filter.Query) {
		return false
	}
	// Exact equality against a value the caller asked for. An unattributed
	// record (WorkflowID "") therefore matches no non-empty filter, the same
	// fail-closed rule the namespace comparison above applies.
	if filter.WorkflowID != "" && rec.WorkflowID != filter.WorkflowID {
		return false
	}
	if !filter.CreatedAfter.IsZero() && !rec.CreatedAt.After(filter.CreatedAfter) {
		return false
	}
	if !filter.CreatedBefore.IsZero() && !rec.CreatedAt.Before(filter.CreatedBefore) {
		return false
	}
	return true
}

// sortExecutionsNewestFirst is store.ExecutionOrder in Go: created_at
// descending, then id descending. The id tiebreak is load-bearing, not
// decoration — see the comment on store.ExecutionOrder. Without it, records
// created within the same clock tick come back in map iteration order, which
// differs between calls, and a paginated walk would then repeat one row and
// drop another.
func sortExecutionsNewestFirst(recs []*store.ExecutionRecord) {
	sort.Slice(recs, func(i, j int) bool {
		a, b := recs[i], recs[j]
		if !a.CreatedAt.Equal(b.CreatedAt) {
			return a.CreatedAt.After(b.CreatedAt)
		}
		return a.ID > b.ID
	})
}

// ---------------------------------------------------------------------------
// Nodes
// ---------------------------------------------------------------------------

func (s *Store) UpsertNode(_ context.Context, rec *store.NodeRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := nodeKey(rec.ExecutionID, rec.NodeName)
	existing, ok := s.nodes[key]
	if ok {
		existing.NodeType = rec.NodeType
		existing.Status = rec.Status
		// Match sqlstore's ON CONFLICT update list: lease and attempt fields
		// must be refreshed so the memstore reflects the same lifecycle as the
		// SQL projection. Previously these were skipped, masking lease/attempt
		// bugs in tests that run against the memstore.
		existing.LeaseID = rec.LeaseID
		existing.LeaseToken = rec.LeaseToken
		existing.Attempt = rec.Attempt
		existing.Output = rec.Output
		existing.Port = rec.Port
		existing.ErrorKind = rec.ErrorKind
		existing.ErrorCode = rec.ErrorCode
		existing.Retryable = copyBool(rec.Retryable)
		existing.SignalName = rec.SignalName
		existing.SignalConfig = rec.SignalConfig
		existing.Timeout = rec.Timeout
		// Timing is write-once, matching sqlstore's COALESCE assignment: a retry
		// must not move the start line and a duplicate terminal write must not
		// move the end line. nil on the incoming record is "no new fact", never
		// "clear the fact".
		if existing.StartedAt == nil && rec.StartedAt != nil {
			existing.StartedAt = copyTime(rec.StartedAt)
		}
		if existing.FinishedAt == nil && rec.FinishedAt != nil {
			existing.FinishedAt = copyTime(rec.FinishedAt)
		}
		existing.UpdatedAt = time.Now()
	} else {
		rec.ID = s.nextAutoID()
		now := time.Now()
		rec.CreatedAt = now
		rec.UpdatedAt = now
		cp := *rec
		cp.StartedAt = copyTime(rec.StartedAt)
		cp.FinishedAt = copyTime(rec.FinishedAt)
		cp.Retryable = copyBool(rec.Retryable)
		s.nodes[key] = &cp
	}
	return nil
}

// copyTime detaches a shared *time.Time from the caller's record. The memstore
// otherwise hands out shallow copies, so a caller that later mutates the value
// it passed to UpsertNode would rewrite stored history.
func copyTime(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	cp := *t
	return &cp
}

// copyBool detaches a tri-state classification pointer from the caller's value,
// for the same reason copyTime detaches a timestamp: the store hands out
// shallow copies and must not let a caller mutate stored history.
func copyBool(v *bool) *bool {
	if v == nil {
		return nil
	}
	cp := *v
	return &cp
}

func (s *Store) GetNode(_ context.Context, id types.ExecutionID, name string) (*store.NodeRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.nodes[nodeKey(id, name)]
	if !ok {
		return nil, store.ErrNotFound
	}
	cp := *rec
	cp.StartedAt = copyTime(rec.StartedAt)
	cp.FinishedAt = copyTime(rec.FinishedAt)
	cp.Retryable = copyBool(rec.Retryable)
	return &cp, nil
}

func (s *Store) ListNodes(_ context.Context, id types.ExecutionID, opts store.ListOptions) ([]*store.NodeRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var all []*store.NodeRecord
	for _, rec := range s.nodes {
		if rec.ExecutionID == id {
			cp := *rec
			cp.Retryable = copyBool(rec.Retryable)
			all = append(all, &cp)
		}
	}
	return paginate(all, opts), nil
}

func (s *Store) ListSuspendedBySignal(_ context.Context, id types.ExecutionID, signal string) ([]*store.NodeRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var result []*store.NodeRecord
	for _, rec := range s.nodes {
		if rec.ExecutionID == id && rec.Status == types.NodeStatusSuspended && rec.SignalName == signal {
			cp := *rec
			cp.Retryable = copyBool(rec.Retryable)
			result = append(result, &cp)
		}
	}
	return result, nil
}

func (s *Store) ListExpiredSuspensions(_ context.Context, now time.Time, opts store.ListOptions) ([]*store.NodeRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var all []*store.NodeRecord
	for _, rec := range s.nodes {
		if rec.Status == types.NodeStatusSuspended && rec.Timeout != nil && !rec.Timeout.After(now) {
			cp := *rec
			cp.Retryable = copyBool(rec.Retryable)
			all = append(all, &cp)
		}
	}
	return paginate(all, opts), nil
}

// ---------------------------------------------------------------------------
// Signals
// ---------------------------------------------------------------------------

func (s *Store) SaveSignal(_ context.Context, rec *store.SignalRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := signalKey(rec.ExecutionID, rec.SignalName)
	now := time.Now()
	if existing, ok := s.signals[key]; ok {
		existing.record.Payload = rec.Payload
		existing.record.UpdatedAt = now
		existing.status = types.SignalStatusActive
	} else {
		rec.ID = s.nextAutoID()
		rec.CreatedAt = now
		rec.UpdatedAt = now
		cp := *rec
		s.signals[key] = &signalEntry{record: &cp, status: types.SignalStatusActive}
	}
	return nil
}

func (s *Store) ConsumeSignal(_ context.Context, id types.ExecutionID, name string) (*store.SignalRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := signalKey(id, name)
	entry, ok := s.signals[key]
	if !ok || entry.status != types.SignalStatusActive {
		return nil, store.ErrNotFound
	}
	entry.status = types.SignalStatusConsumed
	entry.record.UpdatedAt = time.Now()
	cp := *entry.record
	return &cp, nil
}

func (s *Store) RevokeSignal(_ context.Context, id types.ExecutionID, name string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := signalKey(id, name)
	entry, ok := s.signals[key]
	if !ok || entry.status != types.SignalStatusActive {
		return false, nil
	}
	entry.status = types.SignalStatusRevoked
	entry.record.UpdatedAt = time.Now()
	return true, nil
}

func (s *Store) CountSignalsByNames(_ context.Context, id types.ExecutionID, names []string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	nameSet := make(map[string]struct{}, len(names))
	for _, n := range names {
		nameSet[n] = struct{}{}
	}
	count := 0
	for _, entry := range s.signals {
		if entry.record.ExecutionID == id && entry.status == types.SignalStatusActive {
			if _, ok := nameSet[entry.record.SignalName]; ok {
				count++
			}
		}
	}
	return count, nil
}

func (s *Store) ListSignalsByNames(_ context.Context, id types.ExecutionID, names []string, opts store.ListOptions) ([]*store.SignalRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(names) == 0 {
		return nil, nil
	}
	nameSet := make(map[string]struct{}, len(names))
	for _, n := range names {
		nameSet[n] = struct{}{}
	}
	var all []*store.SignalRecord
	for _, entry := range s.signals {
		if entry.record.ExecutionID == id && entry.status == types.SignalStatusActive {
			if _, ok := nameSet[entry.record.SignalName]; ok {
				cp := *entry.record
				all = append(all, &cp)
			}
		}
	}
	return paginate(all, opts), nil
}

// ---------------------------------------------------------------------------
// Audit
// ---------------------------------------------------------------------------

// AppendAudit records one append-only audit event. The in-memory store is a
// test-grade projection; production uses the SQL sink.
func (s *Store) AppendAudit(_ context.Context, rec *store.AuditRecord) error {
	if rec == nil {
		return store.ErrNotFound
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	rec.ID = s.nextAutoID()
	rec.SeqID = rec.ID
	cp := *rec
	s.audit = append(s.audit, &cp)
	return nil
}

// ListUnreconciledAdmissions returns admitted mutation audit rows (phase=
// "admission", outcome="admitted") older than `before` for which no
// outcome-phase row exists for the same (namespace, request_id). In-memory
// mirror of the SQL provider's pending scan; used by the T9 reconcile worker
// unit tests. Rows are returned oldest-first. When afterSeqID > 0 only rows
// with ID > afterSeqID are considered (cursor pagination).
func (s *Store) ListUnreconciledAdmissions(_ context.Context, before time.Time, afterSeqID uint64, limit int) ([]*store.AuditRecord, error) {
	return s.listUnreconciled(before, afterSeqID, limit, nil)
}

// ListUnreconciledAdmissionsIn is ListUnreconciledAdmissions restricted to the
// rows of an owned namespace set (store.ScopedAuditReconciler). An empty owned
// set matches nothing. The outcome check keeps its (namespace, request_id)
// correlation, so a request id reused in another namespace never settles this
// scope's admission.
func (s *Store) ListUnreconciledAdmissionsIn(_ context.Context, owned []namespace.Namespace, before time.Time, afterSeqID uint64, limit int) ([]*store.AuditRecord, error) {
	inScope := auditScopeMatcher(owned)
	if inScope == nil {
		return nil, nil
	}
	return s.listUnreconciled(before, afterSeqID, limit, inScope)
}

// auditScopeMatcher turns an owned set into a row-namespace predicate using the
// shared store.AuditScopeValues rule (empty-namespace rows belong to the
// default namespace). nil means the set matches nothing.
func auditScopeMatcher(owned []namespace.Namespace) func(string) bool {
	values := store.AuditScopeValues(owned)
	if len(values) == 0 {
		return nil
	}
	set := make(map[string]struct{}, len(values))
	for _, v := range values {
		set[v] = struct{}{}
	}
	return func(ns string) bool {
		_, ok := set[ns]
		return ok
	}
}

// listUnreconciled is the shared scan. inScope == nil means every namespace.
func (s *Store) listUnreconciled(before time.Time, afterSeqID uint64, limit int, inScope func(string) bool) ([]*store.AuditRecord, error) {
	if limit <= 0 {
		limit = 256
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// Index existing outcome rows by (namespace, request_id) for the NOT EXISTS
	// filter.
	hasOutcome := make(map[string]bool, len(s.audit))
	for _, r := range s.audit {
		if r.Phase == store.AuditPhaseOutcome && r.RequestID != "" {
			hasOutcome[r.Namespace+"|"+r.RequestID] = true
		}
	}
	var out []*store.AuditRecord
	for _, r := range s.audit {
		if afterSeqID > 0 && r.SeqID <= afterSeqID {
			continue
		}
		if inScope != nil && !inScope(r.Namespace) {
			continue
		}
		if r.Phase != store.AuditPhaseAdmission || r.Outcome != store.AuditOutcomeAdmitted {
			continue
		}
		// The in-memory store has no separate created_at; use the event
		// timestamp. A zero timestamp (never set) is treated as old enough so
		// tests that build records directly can reconcile immediately.
		if !r.Timestamp.IsZero() && !r.Timestamp.Before(before) {
			continue
		}
		if r.RequestID != "" && hasOutcome[r.Namespace+"|"+r.RequestID] {
			continue
		}
		cp := *r
		out = append(out, &cp)
		if len(out) >= limit {
			break
		}
	}
	return out, nil
}

// AppendOutcomeIfAbsent idempotently appends an outcome-phase row. In-memory
// mirror of the SQL provider's check-then-append + unique phase_key index:
// the mutex makes the check-then-append atomic, so a concurrent worker or a
// leader switch can never append a duplicate outcome. Returns appended=false
// when an outcome row already exists for the same (namespace, request_id).
func (s *Store) AppendOutcomeIfAbsent(_ context.Context, rec *store.AuditRecord) (bool, error) {
	if rec == nil {
		return false, store.ErrNotFound
	}
	rec.Phase = store.AuditPhaseOutcome
	s.mu.Lock()
	defer s.mu.Unlock()
	if rec.RequestID != "" && rec.Namespace != "" {
		key := rec.Namespace + "|" + rec.RequestID
		for _, r := range s.audit {
			if r.Phase == store.AuditPhaseOutcome && r.Namespace+"|"+r.RequestID == key {
				return false, nil
			}
		}
	}
	rec.ID = s.nextAutoID()
	rec.SeqID = rec.ID
	cp := *rec
	s.audit = append(s.audit, &cp)
	return true, nil
}

// CountUnreconciledAdmissions returns the total count of pending admissions
// older than `before` and the timestamp of the oldest one (full-table backlog
// metrics, independent of the cursor). When no pending rows exist, pending=0
// and oldest is the zero time.
func (s *Store) CountUnreconciledAdmissions(_ context.Context, before time.Time) (int, time.Time, error) {
	return s.countUnreconciled(before, nil)
}

// CountUnreconciledAdmissionsIn is CountUnreconciledAdmissions restricted to
// the rows of an owned namespace set (store.ScopedAuditReconciler). An empty
// owned set reports zero pending and the zero time.
func (s *Store) CountUnreconciledAdmissionsIn(_ context.Context, owned []namespace.Namespace, before time.Time) (int, time.Time, error) {
	inScope := auditScopeMatcher(owned)
	if inScope == nil {
		return 0, time.Time{}, nil
	}
	return s.countUnreconciled(before, inScope)
}

// countUnreconciled is the shared count. inScope == nil means every namespace.
func (s *Store) countUnreconciled(before time.Time, inScope func(string) bool) (int, time.Time, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	hasOutcome := make(map[string]bool, len(s.audit))
	for _, r := range s.audit {
		if r.Phase == store.AuditPhaseOutcome && r.RequestID != "" {
			hasOutcome[r.Namespace+"|"+r.RequestID] = true
		}
	}
	var count int
	var oldest time.Time
	for _, r := range s.audit {
		if r.Phase != store.AuditPhaseAdmission || r.Outcome != store.AuditOutcomeAdmitted {
			continue
		}
		if inScope != nil && !inScope(r.Namespace) {
			continue
		}
		if !r.Timestamp.IsZero() && !r.Timestamp.Before(before) {
			continue
		}
		if r.RequestID != "" && hasOutcome[r.Namespace+"|"+r.RequestID] {
			continue
		}
		count++
		if oldest.IsZero() || (!r.Timestamp.IsZero() && r.Timestamp.Before(oldest)) {
			oldest = r.Timestamp
		}
	}
	return count, oldest, nil
}

// AuditRecords returns a copy of the recorded audit events (test helper).
func (s *Store) AuditRecords() []*store.AuditRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*store.AuditRecord, len(s.audit))
	for i, v := range s.audit {
		cp := *v
		out[i] = &cp
	}
	return out
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

// paginate applies the ListOptions offset/limit to a slice of records. It
// normalizes opts first so a negative offset or limit never panics. It is
// generic over the record type so both node and signal listings share one
// implementation.
func paginate[T any](records []T, opts store.ListOptions) []T {
	opts = opts.Normalized()
	if opts.Offset >= len(records) {
		return nil
	}
	records = records[opts.Offset:]
	if opts.Limit > 0 && opts.Limit < len(records) {
		records = records[:opts.Limit]
	}
	return records
}
