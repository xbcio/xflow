package storetest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/store"
	"github.com/xbcio/xflow/types"
)

// WorkflowDraftContract exercises one backend's store.WorkflowDraftStore.
//
// nsPrefix disambiguates rows between backends and reruns against a persistent
// database, matching the other contracts in this package.
//
// What it pins, and why each is a contract rather than an implementation
// detail:
//
//   - Namespace is a required scope, not a filter: an empty one is refused with
//     ErrInvalidNamespace rather than widened to every tenant.
//   - Absence is one sentinel. Both backends return store.ErrWorkflowDraftNotFound
//     (which also matches store.ErrNotFound), never a bare nil,nil, so the API
//     layer has a single 404 shape.
//   - The review transitions are atomic and one-way. Once a draft is approved,
//     a second decision conflicts instead of overwriting the first reviewer's
//     record; publishing is accepted only from approved.
//   - The list is newest-first, status-filterable, paginated, and its total is
//     the whole filtered set — the page and the count cannot disagree about
//     which rows are in scope.
func WorkflowDraftContract(t *testing.T, s store.WorkflowDraftStore, nsPrefix string) {
	t.Helper()
	ctx := context.Background()
	nsA := namespace.Namespace(nsPrefix + "-a")
	nsB := namespace.Namespace(nsPrefix + "-b")
	const wfA types.WorkflowID = "wf-contract-a"
	const wfB types.WorkflowID = "wf-contract-b"
	draftA := nsPrefix + "-draft-a"
	draftB := nsPrefix + "-draft-b"
	draftC := nsPrefix + "-draft-c"

	base := time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC)
	def := []byte(`{"name":"draft-check","version":"v1","nodes":[]}`)
	meta := []byte(`{"viewport":{"x":1,"y":2}}`)
	report := []byte(`{"valid":true,"compile_errors":[],"param_issues":[],"warnings":[],"summary":{"node_count":0}}`)

	create := func(ns namespace.Namespace, workflowID types.WorkflowID, draftID, author string, createdAt time.Time) *store.WorkflowDraftRecord {
		t.Helper()
		rec := &store.WorkflowDraftRecord{
			DraftID:          draftID,
			Namespace:        string(ns),
			WorkflowID:       workflowID,
			Status:           store.WorkflowDraftStatusPendingReview,
			Definition:       def,
			EditorMetadata:   meta,
			ValidationReport: report,
			Author:           author,
			Comment:          "please review " + draftID,
			CreatedAt:        createdAt,
			UpdatedAt:        createdAt,
		}
		if err := s.CreateWorkflowDraft(ctx, rec); err != nil {
			t.Fatalf("CreateWorkflowDraft(%s): %v", draftID, err)
		}
		return rec
	}

	t.Run("refuses an invalid scope", func(t *testing.T) {
		if _, err := s.GetWorkflowDraft(ctx, "", wfA, draftA); !errors.Is(err, store.ErrInvalidNamespace) {
			t.Fatalf("GetWorkflowDraft(\"\") error = %v, want ErrInvalidNamespace", err)
		}
		if _, _, err := s.ListWorkflowDrafts(ctx, "", wfA, "", store.DefaultListOptions()); !errors.Is(err, store.ErrInvalidNamespace) {
			t.Fatalf("ListWorkflowDrafts(\"\") error = %v, want ErrInvalidNamespace", err)
		}
		if err := s.CreateWorkflowDraft(ctx, &store.WorkflowDraftRecord{
			DraftID: nsPrefix + "-invalid", Namespace: "", WorkflowID: wfA,
		}); !errors.Is(err, store.ErrInvalidNamespace) {
			t.Fatalf("CreateWorkflowDraft(\"\") error = %v, want ErrInvalidNamespace", err)
		}
		if _, err := s.ReviewWorkflowDraft(ctx, "", wfA, draftA, store.WorkflowDraftStatusApproved, "r", "", base); !errors.Is(err, store.ErrInvalidNamespace) {
			t.Fatalf("ReviewWorkflowDraft(\"\") error = %v, want ErrInvalidNamespace", err)
		}
		if _, err := s.MarkWorkflowDraftPublished(ctx, "", wfA, draftA, "v1", base); !errors.Is(err, store.ErrInvalidNamespace) {
			t.Fatalf("MarkWorkflowDraftPublished(\"\") error = %v, want ErrInvalidNamespace", err)
		}
	})

	t.Run("absent draft is not found", func(t *testing.T) {
		if _, err := s.GetWorkflowDraft(ctx, nsA, wfA, "never-written"); !errors.Is(err, store.ErrWorkflowDraftNotFound) {
			t.Fatalf("GetWorkflowDraft error = %v, want ErrWorkflowDraftNotFound", err)
		}
		if _, err := s.GetWorkflowDraft(ctx, nsA, wfA, "never-written"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("GetWorkflowDraft error = %v, want it to match store.ErrNotFound", err)
		}
		if _, err := s.ReviewWorkflowDraft(ctx, nsA, wfA, "never-written", store.WorkflowDraftStatusApproved, "r", "", base); !errors.Is(err, store.ErrWorkflowDraftNotFound) {
			t.Fatalf("ReviewWorkflowDraft error = %v, want ErrWorkflowDraftNotFound", err)
		}
		if _, err := s.MarkWorkflowDraftPublished(ctx, nsA, wfA, "never-written", "v1", base); !errors.Is(err, store.ErrWorkflowDraftNotFound) {
			t.Fatalf("MarkWorkflowDraftPublished error = %v, want ErrWorkflowDraftNotFound", err)
		}
	})

	create(nsA, wfA, draftA, "author@example", base)
	create(nsA, wfA, draftB, "author@example", base.Add(time.Minute))
	create(nsA, wfA, draftC, "author@example", base.Add(2*time.Minute))
	// Another workflow and another namespace hold their own rows and must never
	// leak into wfA's listing.
	create(nsB, wfA, nsPrefix+"-other-ns", "author@example", base.Add(3*time.Minute))
	create(nsA, wfB, nsPrefix+"-other-wf", "author@example", base.Add(4*time.Minute))

	t.Run("create round-trips every field", func(t *testing.T) {
		got, err := s.GetWorkflowDraft(ctx, nsA, wfA, draftA)
		if err != nil {
			t.Fatalf("GetWorkflowDraft: %v", err)
		}
		if got.DraftID != draftA || got.WorkflowID != wfA || got.Namespace != string(nsA) {
			t.Fatalf("identity round-trip = %+v", got)
		}
		if got.Status != store.WorkflowDraftStatusPendingReview {
			t.Fatalf("Status = %q, want pending_review", got.Status)
		}
		if string(got.Definition) != string(def) {
			t.Fatalf("Definition = %s, want %s", got.Definition, def)
		}
		if string(got.EditorMetadata) != string(meta) {
			t.Fatalf("EditorMetadata = %s, want %s", got.EditorMetadata, meta)
		}
		if string(got.ValidationReport) != string(report) {
			t.Fatalf("ValidationReport = %s, want %s", got.ValidationReport, report)
		}
		if got.Author != "author@example" || got.Comment != "please review "+draftA {
			t.Fatalf("author/comment = %q/%q", got.Author, got.Comment)
		}
		if got.CreatedAt.IsZero() || got.UpdatedAt.IsZero() {
			t.Fatalf("timestamps were not set: %+v", got)
		}
		if got.ReviewedAt != nil || got.PublishedAt != nil {
			t.Fatalf("untransited timestamps came back non-nil: reviewed=%v published=%v", got.ReviewedAt, got.PublishedAt)
		}
		if got.ID == 0 {
			t.Fatal("the store did not echo the row's auto-increment id")
		}
		// A returned record is detached: mutating it must not reach the store.
		got.Comment = "mutated"
		again, err := s.GetWorkflowDraft(ctx, nsA, wfA, draftA)
		if err != nil {
			t.Fatalf("GetWorkflowDraft after mutation: %v", err)
		}
		if again.Comment != "please review "+draftA {
			t.Fatalf("a caller's mutation reached the stored row: comment = %q", again.Comment)
		}
	})

	t.Run("listing is newest-first, scoped and filterable", func(t *testing.T) {
		drafts, total, err := s.ListWorkflowDrafts(ctx, nsA, wfA, "", store.DefaultListOptions())
		if err != nil {
			t.Fatalf("ListWorkflowDrafts: %v", err)
		}
		if total != 3 || len(drafts) != 3 {
			t.Fatalf("total/len = %d/%d, want 3/3", total, len(drafts))
		}
		for i, want := range []string{draftC, draftB, draftA} {
			if drafts[i].DraftID != want {
				t.Fatalf("drafts[%d] = %q, want %q (newest first)", i, drafts[i].DraftID, want)
			}
		}

		// Pagination keeps the total at the whole filtered set.
		page, total, err := s.ListWorkflowDrafts(ctx, nsA, wfA, "", store.ListOptions{Limit: 1, Offset: 1})
		if err != nil {
			t.Fatalf("ListWorkflowDrafts page: %v", err)
		}
		if total != 3 || len(page) != 1 || page[0].DraftID != draftB {
			t.Fatalf("page = %d rows (first %q), total %d; want 1 row %q, total 3", len(page), firstDraftID(page), total, draftB)
		}

		// A status filter that matches nothing is an empty page, not an error.
		empty, total, err := s.ListWorkflowDrafts(ctx, nsA, wfA, store.WorkflowDraftStatusApproved, store.DefaultListOptions())
		if err != nil {
			t.Fatalf("ListWorkflowDrafts(approved): %v", err)
		}
		if total != 0 || len(empty) != 0 {
			t.Fatalf("approved filter = %d rows/%d total, want 0/0", len(empty), total)
		}

		// An unknown status is refused rather than silently matching nothing.
		if _, _, err := s.ListWorkflowDrafts(ctx, nsA, wfA, store.WorkflowDraftStatus("bogus"), store.DefaultListOptions()); err == nil {
			t.Fatal("ListWorkflowDrafts accepted an unknown status")
		}

		// Isolation: other workflow and other namespace see only their own row.
		if got, total, err := s.ListWorkflowDrafts(ctx, nsA, wfB, "", store.DefaultListOptions()); err != nil || total != 1 || len(got) != 1 {
			t.Fatalf("wfB list = %d/%d (err %v), want 1/1", len(got), total, err)
		}
		if got, total, err := s.ListWorkflowDrafts(ctx, nsB, wfA, "", store.DefaultListOptions()); err != nil || total != 1 || len(got) != 1 {
			t.Fatalf("nsB list = %d/%d (err %v), want 1/1", len(got), total, err)
		}
		if _, err := s.GetWorkflowDraft(ctx, nsB, wfA, draftA); !errors.Is(err, store.ErrWorkflowDraftNotFound) {
			t.Fatalf("cross-namespace Get error = %v, want ErrWorkflowDraftNotFound", err)
		}
		if _, err := s.GetWorkflowDraft(ctx, nsA, wfB, draftA); !errors.Is(err, store.ErrWorkflowDraftNotFound) {
			t.Fatalf("cross-workflow Get error = %v, want ErrWorkflowDraftNotFound", err)
		}
	})

	t.Run("review is a one-way atomic decision", func(t *testing.T) {
		reviewedAt := base.Add(10 * time.Minute)
		approved, err := s.ReviewWorkflowDraft(ctx, nsA, wfA, draftA, store.WorkflowDraftStatusApproved, "reviewer@example", "looks good", reviewedAt)
		if err != nil {
			t.Fatalf("ReviewWorkflowDraft(approve): %v", err)
		}
		if approved.Status != store.WorkflowDraftStatusApproved {
			t.Fatalf("Status = %q, want approved", approved.Status)
		}
		if approved.Reviewer != "reviewer@example" || approved.ReviewComment != "looks good" {
			t.Fatalf("reviewer/comment = %q/%q", approved.Reviewer, approved.ReviewComment)
		}
		if approved.ReviewedAt == nil || !approved.ReviewedAt.Equal(reviewedAt) {
			t.Fatalf("ReviewedAt = %v, want %v", approved.ReviewedAt, reviewedAt)
		}

		// A second decision cannot overwrite the first.
		if _, err := s.ReviewWorkflowDraft(ctx, nsA, wfA, draftA, store.WorkflowDraftStatusRejected, "other@example", "too late", reviewedAt.Add(time.Minute)); !errors.Is(err, store.ErrWorkflowDraftConflict) {
			t.Fatalf("second review error = %v, want ErrWorkflowDraftConflict", err)
		}
		unchanged, err := s.GetWorkflowDraft(ctx, nsA, wfA, draftA)
		if err != nil {
			t.Fatalf("GetWorkflowDraft after refused review: %v", err)
		}
		if unchanged.Status != store.WorkflowDraftStatusApproved || unchanged.Reviewer != "reviewer@example" {
			t.Fatalf("a refused review changed the row: %+v", unchanged)
		}

		// Only approved|rejected are valid review targets.
		if _, err := s.ReviewWorkflowDraft(ctx, nsA, wfA, draftB, store.WorkflowDraftStatusPendingReview, "r", "", base); !errors.Is(err, store.ErrWorkflowDraftConflict) {
			t.Fatalf("review to pending_review error = %v, want ErrWorkflowDraftConflict", err)
		}
		if _, err := s.ReviewWorkflowDraft(ctx, nsA, wfA, draftB, store.WorkflowDraftStatusPublished, "r", "", base); !errors.Is(err, store.ErrWorkflowDraftConflict) {
			t.Fatalf("review to published error = %v, want ErrWorkflowDraftConflict", err)
		}

		// Rejection is its own terminal decision.
		rejected, err := s.ReviewWorkflowDraft(ctx, nsA, wfA, draftB, store.WorkflowDraftStatusRejected, "reviewer@example", "needs work", reviewedAt)
		if err != nil {
			t.Fatalf("ReviewWorkflowDraft(reject): %v", err)
		}
		if rejected.Status != store.WorkflowDraftStatusRejected {
			t.Fatalf("Status = %q, want rejected", rejected.Status)
		}
	})

	t.Run("publish accepts only an approved draft", func(t *testing.T) {
		publishedAt := base.Add(20 * time.Minute)
		if _, err := s.MarkWorkflowDraftPublished(ctx, nsA, wfA, draftB, "v2", publishedAt); !errors.Is(err, store.ErrWorkflowDraftConflict) {
			t.Fatalf("publish rejected draft error = %v, want ErrWorkflowDraftConflict", err)
		}
		if _, err := s.MarkWorkflowDraftPublished(ctx, nsA, wfA, draftC, "v3", publishedAt); !errors.Is(err, store.ErrWorkflowDraftConflict) {
			t.Fatalf("publish pending draft error = %v, want ErrWorkflowDraftConflict", err)
		}

		published, err := s.MarkWorkflowDraftPublished(ctx, nsA, wfA, draftA, "v7", publishedAt)
		if err != nil {
			t.Fatalf("MarkWorkflowDraftPublished: %v", err)
		}
		if published.Status != store.WorkflowDraftStatusPublished {
			t.Fatalf("Status = %q, want published", published.Status)
		}
		if published.PublishedVersion != "v7" {
			t.Fatalf("PublishedVersion = %q, want v7", published.PublishedVersion)
		}
		if published.PublishedAt == nil || !published.PublishedAt.Equal(publishedAt) {
			t.Fatalf("PublishedAt = %v, want %v", published.PublishedAt, publishedAt)
		}
		if _, err := s.MarkWorkflowDraftPublished(ctx, nsA, wfA, draftA, "v8", publishedAt.Add(time.Minute)); !errors.Is(err, store.ErrWorkflowDraftConflict) {
			t.Fatalf("second publish error = %v, want ErrWorkflowDraftConflict", err)
		}
		if _, err := s.ReviewWorkflowDraft(ctx, nsA, wfA, draftA, store.WorkflowDraftStatusRejected, "r", "", publishedAt); !errors.Is(err, store.ErrWorkflowDraftConflict) {
			t.Fatalf("review of a published draft error = %v, want ErrWorkflowDraftConflict", err)
		}

		// The status filter now sees the published row.
		drafts, total, err := s.ListWorkflowDrafts(ctx, nsA, wfA, store.WorkflowDraftStatusPublished, store.DefaultListOptions())
		if err != nil {
			t.Fatalf("ListWorkflowDrafts(published): %v", err)
		}
		if total != 1 || len(drafts) != 1 || drafts[0].DraftID != draftA {
			t.Fatalf("published filter = %+v (total %d), want the single draft %q", drafts, total, draftA)
		}
	})

	// firstDraftID is a small helper that keeps failure messages readable.
}

func firstDraftID(drafts []*store.WorkflowDraftRecord) string {
	if len(drafts) == 0 {
		return ""
	}
	return drafts[0].DraftID
}
