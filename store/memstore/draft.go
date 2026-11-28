package memstore

import (
	"context"
	"errors"
	"sort"
	"time"

	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/store"
	"github.com/xbcio/xflow/types"
)

var _ store.WorkflowDraftStore = (*Store)(nil)

// workflowDraftKey is (namespace, workflow, draft id) flattened. The "/"
// separator matches the other composite keys in this package; the store refuses
// a namespace containing it (store.ValidateNamespaceScope), so the three parts
// cannot be confused for one another.
func workflowDraftKey(ns namespace.Namespace, workflowID types.WorkflowID, draftID string) string {
	return string(ns) + "/" + string(workflowID) + "/" + draftID
}

// cloneWorkflowDraft copies a row including its byte slices and optional
// timestamps, so neither a caller's write nor a reader's mutation can reach the
// stored row through an aliased slice or pointer.
func cloneWorkflowDraft(rec *store.WorkflowDraftRecord) *store.WorkflowDraftRecord {
	cp := *rec
	cp.Definition = append([]byte(nil), rec.Definition...)
	cp.EditorMetadata = append([]byte(nil), rec.EditorMetadata...)
	cp.ValidationReport = append([]byte(nil), rec.ValidationReport...)
	cp.ReviewedAt = cloneTimePtr(rec.ReviewedAt)
	cp.PublishedAt = cloneTimePtr(rec.PublishedAt)
	return &cp
}

func cloneTimePtr(v *time.Time) *time.Time {
	if v == nil {
		return nil
	}
	cp := *v
	return &cp
}

func cloneWorkflowDrafts(m map[string]*store.WorkflowDraftRecord) map[string]*store.WorkflowDraftRecord {
	out := make(map[string]*store.WorkflowDraftRecord, len(m))
	for k, v := range m {
		out[k] = cloneWorkflowDraft(v)
	}
	return out
}

func (s *Store) CreateWorkflowDraft(_ context.Context, rec *store.WorkflowDraftRecord) error {
	if rec == nil {
		return errors.New("memstore: create workflow draft: nil record")
	}
	if err := store.ValidateNamespaceScopeString(rec.Namespace); err != nil {
		return err
	}
	if rec.DraftID == "" {
		return errors.New("memstore: create workflow draft: empty draft id")
	}
	if rec.Status == "" {
		rec.Status = store.WorkflowDraftStatusPendingReview
	}
	if !rec.Status.IsValid() {
		return errors.New("memstore: create workflow draft: invalid status")
	}
	now := time.Now().UTC()
	if rec.CreatedAt.IsZero() {
		rec.CreatedAt = now
	}
	if rec.UpdatedAt.IsZero() {
		rec.UpdatedAt = now
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	key := workflowDraftKey(namespace.Namespace(rec.Namespace), rec.WorkflowID, rec.DraftID)
	if _, exists := s.workflowDrafts[key]; exists {
		return store.ErrWorkflowDraftConflict
	}
	stored := cloneWorkflowDraft(rec)
	stored.ID = s.nextAutoID()
	s.workflowDrafts[key] = stored
	rec.ID = stored.ID
	return nil
}

func (s *Store) GetWorkflowDraft(_ context.Context, ns namespace.Namespace, workflowID types.WorkflowID, draftID string) (*store.WorkflowDraftRecord, error) {
	if err := store.ValidateNamespaceScope(ns); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.workflowDrafts[workflowDraftKey(ns, workflowID, draftID)]
	if !ok {
		return nil, store.ErrWorkflowDraftNotFound
	}
	return cloneWorkflowDraft(rec), nil
}

func (s *Store) ListWorkflowDrafts(_ context.Context, ns namespace.Namespace, workflowID types.WorkflowID, status store.WorkflowDraftStatus, opts store.ListOptions) ([]*store.WorkflowDraftRecord, int64, error) {
	if err := store.ValidateNamespaceScope(ns); err != nil {
		return nil, 0, err
	}
	if status != "" && !status.IsValid() {
		return nil, 0, errors.New("memstore: list workflow drafts: invalid status")
	}
	s.mu.Lock()
	all := make([]*store.WorkflowDraftRecord, 0, len(s.workflowDrafts))
	for _, rec := range s.workflowDrafts {
		if rec.Namespace != string(ns) || rec.WorkflowID != workflowID {
			continue
		}
		if status != "" && rec.Status != status {
			continue
		}
		all = append(all, cloneWorkflowDraft(rec))
	}
	s.mu.Unlock()
	sort.Slice(all, func(i, j int) bool {
		if all[i].CreatedAt.Equal(all[j].CreatedAt) {
			return all[i].DraftID > all[j].DraftID
		}
		return all[i].CreatedAt.After(all[j].CreatedAt)
	})
	total := int64(len(all))
	normalized := opts.Normalized()
	if normalized.Offset >= len(all) {
		return []*store.WorkflowDraftRecord{}, total, nil
	}
	all = all[normalized.Offset:]
	if normalized.Limit > 0 && normalized.Limit < len(all) {
		all = all[:normalized.Limit]
	}
	return all, total, nil
}

func (s *Store) ReviewWorkflowDraft(_ context.Context, ns namespace.Namespace, workflowID types.WorkflowID, draftID string, nextStatus store.WorkflowDraftStatus, reviewer, comment string, reviewedAt time.Time) (*store.WorkflowDraftRecord, error) {
	if err := store.ValidateNamespaceScope(ns); err != nil {
		return nil, err
	}
	if nextStatus != store.WorkflowDraftStatusApproved && nextStatus != store.WorkflowDraftStatusRejected {
		return nil, store.ErrWorkflowDraftConflict
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	key := workflowDraftKey(ns, workflowID, draftID)
	cur, ok := s.workflowDrafts[key]
	if !ok {
		return nil, store.ErrWorkflowDraftNotFound
	}
	if cur.Status != store.WorkflowDraftStatusPendingReview {
		return nil, store.ErrWorkflowDraftConflict
	}
	if reviewedAt.IsZero() {
		reviewedAt = time.Now().UTC()
	}
	next := cloneWorkflowDraft(cur)
	next.Status = nextStatus
	next.Reviewer = reviewer
	next.ReviewComment = comment
	next.ReviewedAt = &reviewedAt
	next.UpdatedAt = time.Now().UTC()
	s.workflowDrafts[key] = next
	return cloneWorkflowDraft(next), nil
}

func (s *Store) MarkWorkflowDraftPublished(_ context.Context, ns namespace.Namespace, workflowID types.WorkflowID, draftID, publishedVersion string, publishedAt time.Time) (*store.WorkflowDraftRecord, error) {
	if err := store.ValidateNamespaceScope(ns); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	key := workflowDraftKey(ns, workflowID, draftID)
	cur, ok := s.workflowDrafts[key]
	if !ok {
		return nil, store.ErrWorkflowDraftNotFound
	}
	if cur.Status != store.WorkflowDraftStatusApproved {
		return nil, store.ErrWorkflowDraftConflict
	}
	if publishedAt.IsZero() {
		publishedAt = time.Now().UTC()
	}
	next := cloneWorkflowDraft(cur)
	next.Status = store.WorkflowDraftStatusPublished
	next.PublishedVersion = publishedVersion
	next.PublishedAt = &publishedAt
	next.UpdatedAt = time.Now().UTC()
	s.workflowDrafts[key] = next
	return cloneWorkflowDraft(next), nil
}
