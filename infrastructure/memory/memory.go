package memory

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"time"

	"docproc/domain"
	"docproc/usecase"
)

type Repository struct {
	mu        sync.Mutex
	batches   map[string][]string
	documents map[string]*storedDocument
	callbacks map[string]domain.CallbackRequest
	nextBatch uint64
	nextDoc   uint64
}

type storedDocument struct {
	domain.Document
	nextRetryAt time.Time
}

var _ usecase.Repository = (*Repository)(nil)

func New() *Repository {
	return &Repository{
		batches:   make(map[string][]string),
		documents: make(map[string]*storedDocument),
		callbacks: make(map[string]domain.CallbackRequest),
	}
}

func (r *Repository) CreateBatch(ctx context.Context, batchNo string, docs []domain.Document) (*domain.Batch, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	seen := make(map[string]struct{}, len(docs))
	for _, doc := range docs {
		if _, ok := seen[doc.DocumentNo]; ok {
			return nil, fmt.Errorf("document number %q: %w", doc.DocumentNo, domain.ErrDuplicateDocument)
		}
		seen[doc.DocumentNo] = struct{}{}
	}

	stored := make([]storedDocument, len(docs))
	created := make([]domain.Document, len(docs))
	for i, doc := range docs {
		stored[i].Document = domain.Document{DocumentNo: doc.DocumentNo, Payload: slices.Clone(doc.Payload), Status: domain.StatusPending}
		created[i] = stored[i].Document
		created[i].Payload = slices.Clone(stored[i].Payload)
	}

	if err := r.lock(ctx); err != nil {
		return nil, err
	}
	defer r.mu.Unlock()
	if _, ok := r.batches[batchNo]; ok {
		return nil, domain.ErrBatchExists
	}
	r.nextBatch++
	batchID := strconv.FormatUint(r.nextBatch, 10)
	ids := make([]string, len(stored))
	for i := range stored {
		r.nextDoc++
		id := strconv.FormatUint(r.nextDoc, 10)
		ids[i] = id
		stored[i].ID, stored[i].BatchID = id, batchID
		created[i].ID, created[i].BatchID = id, batchID
		r.documents[id] = &stored[i]
	}
	r.batches[batchNo] = ids
	return &domain.Batch{ID: batchID, BatchNo: batchNo, Documents: created}, nil
}

func (r *Repository) PendingDocumentIDs(ctx context.Context, batchNo string) ([]string, error) {
	if err := r.lock(ctx); err != nil {
		return nil, err
	}
	defer r.mu.Unlock()
	documentIDs, ok := r.batches[batchNo]
	if !ok {
		return nil, domain.ErrBatchNotFound
	}
	var ids []string
	for _, id := range documentIDs {
		if doc := r.documents[id]; doc.Status == domain.StatusPending && doc.AttemptCount < domain.MaxAttempts {
			ids = append(ids, id)
		}
	}
	return ids, ctx.Err()
}

func (r *Repository) ClaimPending(ctx context.Context, documentID string) (domain.Document, bool, error) {
	if err := r.lock(ctx); err != nil {
		return domain.Document{}, false, err
	}
	doc, ok := r.documents[documentID]
	if !ok {
		r.mu.Unlock()
		return domain.Document{}, false, domain.ErrDocumentNotFound
	}
	if doc.Status != domain.StatusPending || doc.AttemptCount >= domain.MaxAttempts {
		r.mu.Unlock()
		return domain.Document{}, false, nil
	}
	doc.Status = domain.StatusProcessing
	doc.AttemptCount++
	claimed := doc.Document
	r.mu.Unlock()

	claimed.Payload = slices.Clone(claimed.Payload)
	return claimed, true, nil
}

func (r *Repository) MarkSubmitFailed(ctx context.Context, documentID string, attempt int, cause error, retryAt time.Time) error {
	if err := r.lock(ctx); err != nil {
		return err
	}
	defer r.mu.Unlock()
	doc, ok := r.documents[documentID]
	if !ok {
		return domain.ErrDocumentNotFound
	}
	if doc.Status == domain.StatusProcessing && doc.AttemptCount == attempt {
		doc.Status = domain.StatusFailed
		doc.LastError = cause
		doc.nextRetryAt = retryAt
	}
	return nil
}

func (r *Repository) ApplyCallback(ctx context.Context, cb domain.CallbackRequest, schedule usecase.RetrySchedule) error {
	if err := r.lock(ctx); err != nil {
		return err
	}
	defer r.mu.Unlock()
	if _, duplicate := r.callbacks[cb.CallbackID]; duplicate {
		return nil
	}
	doc, ok := r.documents[cb.DocumentID]
	if !ok {
		return domain.ErrDocumentNotFound
	}
	switch cb.Status {
	case domain.StatusSuccess:
		if doc.Status == domain.StatusProcessing || doc.Status == domain.StatusFailed {
			doc.Status = domain.StatusSuccess
			doc.LastError = nil
			doc.nextRetryAt = time.Time{}
		}
	case domain.StatusFailed:
		if doc.Status == domain.StatusProcessing {
			doc.Status = domain.StatusFailed
			doc.LastError = errors.New(cb.Message)
			doc.nextRetryAt = schedule.ForAttempt(doc.AttemptCount)
		}
	default:
		return domain.ErrInvalidInput
	}
	r.callbacks[cb.CallbackID] = cb
	return nil
}

func (r *Repository) RetryFailed(ctx context.Context, batchNo string, now time.Time) (int, error) {
	if err := r.lock(ctx); err != nil {
		return 0, err
	}
	defer r.mu.Unlock()
	documentIDs, ok := r.batches[batchNo]
	if !ok {
		return 0, domain.ErrBatchNotFound
	}
	var retried int
	for _, id := range documentIDs {
		doc := r.documents[id]
		if doc.Status == domain.StatusFailed && doc.AttemptCount < domain.MaxAttempts &&
			(doc.nextRetryAt.IsZero() || !doc.nextRetryAt.After(now)) {
			doc.Status = domain.StatusPending
			doc.nextRetryAt = time.Time{}
			retried++
		}
	}
	return retried, nil
}

func (r *Repository) Snapshot(ctx context.Context, batchNo string) (usecase.BatchSnapshot, error) {
	if err := r.lock(ctx); err != nil {
		return usecase.BatchSnapshot{}, err
	}
	defer r.mu.Unlock()
	documentIDs, ok := r.batches[batchNo]
	if !ok {
		return usecase.BatchSnapshot{}, domain.ErrBatchNotFound
	}
	v := usecase.BatchSnapshot{Total: len(documentIDs)}
	for _, id := range documentIDs {
		doc := r.documents[id]
		v.Attempted = v.Attempted || doc.AttemptCount > 0
		switch doc.Status {
		case domain.StatusPending:
			v.Pending++
		case domain.StatusProcessing:
			v.Processing++
		case domain.StatusSuccess:
			v.Success++
		case domain.StatusFailed:
			v.Failed++
			v.Retryable = v.Retryable || doc.AttemptCount < domain.MaxAttempts
		}
	}
	return v, ctx.Err()
}

func (r *Repository) lock(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	r.mu.Lock()
	if err := ctx.Err(); err != nil {
		r.mu.Unlock()
		return err
	}
	return nil
}
