package sqlstore

import (
	"context"
	"errors"
	"fmt"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/store"
	"github.com/xbcio/xflow/types"
)

// workflowDraftRepo implements store.WorkflowDraftStore.
type workflowDraftRepo struct {
	db *gorm.DB
}

var _ store.WorkflowDraftStore = (*workflowDraftRepo)(nil)

func (r *workflowDraftRepo) CreateWorkflowDraft(ctx context.Context, rec *store.WorkflowDraftRecord) error {
	if rec == nil {
		return errors.New("sqlstore: create workflow draft: nil record")
	}
	if err := store.ValidateNamespaceScopeString(rec.Namespace); err != nil {
		return err
	}
	if rec.DraftID == "" {
		return errors.New("sqlstore: create workflow draft: empty draft id")
	}
	now := time.Now().UTC()
	if rec.Status == "" {
		rec.Status = store.WorkflowDraftStatusPendingReview
	}
	if !rec.Status.IsValid() {
		return fmt.Errorf("sqlstore: create workflow draft: invalid status %q", rec.Status)
	}
	if rec.CreatedAt.IsZero() {
		rec.CreatedAt = now
	}
	if rec.UpdatedAt.IsZero() {
		rec.UpdatedAt = now
	}
	row := dbWorkflowDraftFromRecord(rec)
	if err := r.db.WithContext(ctx).Create(row).Error; err != nil {
		return wrapDBErr("create workflow draft", err)
	}
	rec.ID = row.ID
	return nil
}

func (r *workflowDraftRepo) GetWorkflowDraft(ctx context.Context, ns namespace.Namespace, workflowID types.WorkflowID, draftID string) (*store.WorkflowDraftRecord, error) {
	if err := store.ValidateNamespaceScope(ns); err != nil {
		return nil, err
	}
	var row dbWorkflowDraft
	err := r.db.WithContext(ctx).
		Where("namespace = ? AND workflow_id = ? AND draft_id = ?", string(ns), string(workflowID), draftID).
		First(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, store.ErrWorkflowDraftNotFound
	}
	if err := wrapDBErr("get workflow draft", err); err != nil {
		return nil, err
	}
	return fromDBWorkflowDraft(&row), nil
}

func (r *workflowDraftRepo) ListWorkflowDrafts(ctx context.Context, ns namespace.Namespace, workflowID types.WorkflowID, status store.WorkflowDraftStatus, opts store.ListOptions) ([]*store.WorkflowDraftRecord, int64, error) {
	if err := store.ValidateNamespaceScope(ns); err != nil {
		return nil, 0, err
	}
	if status != "" && !status.IsValid() {
		return nil, 0, fmt.Errorf("sqlstore: list workflow drafts: invalid status %q", status)
	}
	scoped := func() *gorm.DB {
		q := r.db.WithContext(ctx).
			Model(&dbWorkflowDraft{}).
			Where("namespace = ? AND workflow_id = ?", string(ns), string(workflowID))
		if status != "" {
			q = q.Where("status = ?", string(status))
		}
		return q
	}
	var total int64
	if err := wrapDBErr("count workflow drafts", scoped().Count(&total).Error); err != nil {
		return nil, 0, err
	}
	normalized := opts.Normalized()
	var rows []dbWorkflowDraft
	q := scoped().Order("created_at DESC").Order("id DESC")
	if normalized.Limit > 0 {
		q = q.Limit(normalized.Limit)
	}
	if normalized.Offset > 0 {
		q = q.Offset(normalized.Offset)
	}
	if err := wrapDBErr("list workflow drafts", q.Find(&rows).Error); err != nil {
		return nil, 0, err
	}
	out := make([]*store.WorkflowDraftRecord, 0, len(rows))
	for i := range rows {
		out = append(out, fromDBWorkflowDraft(&rows[i]))
	}
	return out, total, nil
}

// ReviewWorkflowDraft performs the pending_review -> approved|rejected
// transition inside a transaction with a row lock. The status check and the
// write therefore cannot interleave with a second reviewer: the loser sees the
// committed terminal status and gets ErrWorkflowDraftConflict rather than
// overwriting the first decision.
func (r *workflowDraftRepo) ReviewWorkflowDraft(ctx context.Context, ns namespace.Namespace, workflowID types.WorkflowID, draftID string, nextStatus store.WorkflowDraftStatus, reviewer, comment string, reviewedAt time.Time) (*store.WorkflowDraftRecord, error) {
	if err := store.ValidateNamespaceScope(ns); err != nil {
		return nil, err
	}
	if nextStatus != store.WorkflowDraftStatusApproved && nextStatus != store.WorkflowDraftStatusRejected {
		return nil, store.ErrWorkflowDraftConflict
	}
	ctx = namespace.WithNamespace(ctx, ns)
	var out *store.WorkflowDraftRecord
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var cur dbWorkflowDraft
		err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("namespace = ? AND workflow_id = ? AND draft_id = ?", string(ns), string(workflowID), draftID).
			First(&cur).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return store.ErrWorkflowDraftNotFound
		}
		if err != nil {
			return err
		}
		if cur.Status != store.WorkflowDraftStatusPendingReview {
			return store.ErrWorkflowDraftConflict
		}
		if reviewedAt.IsZero() {
			reviewedAt = time.Now().UTC()
		}
		if err := tx.Model(&dbWorkflowDraft{}).Where("id = ?", cur.ID).Updates(map[string]any{
			"status":         string(nextStatus),
			"reviewer":       reviewer,
			"review_comment": comment,
			"reviewed_at":    reviewedAt,
		}).Error; err != nil {
			return err
		}
		var stored dbWorkflowDraft
		if err := tx.Where("id = ?", cur.ID).First(&stored).Error; err != nil {
			return err
		}
		out = fromDBWorkflowDraft(&stored)
		return nil
	})
	if errors.Is(err, store.ErrWorkflowDraftNotFound) || errors.Is(err, store.ErrWorkflowDraftConflict) {
		return nil, err
	}
	if err := wrapDBErr("review workflow draft", err); err != nil {
		return nil, err
	}
	return out, nil
}

// MarkWorkflowDraftPublished performs the approved -> published transition
// inside a transaction with a row lock, for the same reason Review does.
func (r *workflowDraftRepo) MarkWorkflowDraftPublished(ctx context.Context, ns namespace.Namespace, workflowID types.WorkflowID, draftID, publishedVersion string, publishedAt time.Time) (*store.WorkflowDraftRecord, error) {
	if err := store.ValidateNamespaceScope(ns); err != nil {
		return nil, err
	}
	ctx = namespace.WithNamespace(ctx, ns)
	var out *store.WorkflowDraftRecord
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var cur dbWorkflowDraft
		err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("namespace = ? AND workflow_id = ? AND draft_id = ?", string(ns), string(workflowID), draftID).
			First(&cur).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return store.ErrWorkflowDraftNotFound
		}
		if err != nil {
			return err
		}
		if cur.Status != store.WorkflowDraftStatusApproved {
			return store.ErrWorkflowDraftConflict
		}
		if publishedAt.IsZero() {
			publishedAt = time.Now().UTC()
		}
		if err := tx.Model(&dbWorkflowDraft{}).Where("id = ?", cur.ID).Updates(map[string]any{
			"status":            string(store.WorkflowDraftStatusPublished),
			"published_version": publishedVersion,
			"published_at":      publishedAt,
		}).Error; err != nil {
			return err
		}
		var stored dbWorkflowDraft
		if err := tx.Where("id = ?", cur.ID).First(&stored).Error; err != nil {
			return err
		}
		out = fromDBWorkflowDraft(&stored)
		return nil
	})
	if errors.Is(err, store.ErrWorkflowDraftNotFound) || errors.Is(err, store.ErrWorkflowDraftConflict) {
		return nil, err
	}
	if err := wrapDBErr("publish workflow draft", err); err != nil {
		return nil, err
	}
	return out, nil
}
