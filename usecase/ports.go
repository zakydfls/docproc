package usecase

import (
	"context"
	"time"

	"docproc/domain"
)

type PrincipalClient interface {
	Submit(ctx context.Context, doc domain.Document) error
}

type BatchSnapshot struct {
	Total,
	Pending,
	Processing,
	Success,
	Failed int
	Attempted,
	Retryable bool
}

type Repository interface {
	CreateBatch(ctx context.Context, batchNo string, docs []domain.Document) (*domain.Batch, error)
	PendingDocumentIDs(ctx context.Context, batchNo string) ([]string, error)
	// Dokumen yang ada tetapi tidak bisa diklaim mengembalikan false, bukan error.
	ClaimPending(ctx context.Context, documentID string) (domain.Document, bool, error)
	MarkSubmitFailed(ctx context.Context, documentID string, attempt int, cause error, retryAt time.Time) error
	ApplyCallback(ctx context.Context, cb domain.CallbackRequest, schedule RetrySchedule) error
	RetryFailed(ctx context.Context, batchNo string, now time.Time) (int, error)
	Snapshot(ctx context.Context, batchNo string) (BatchSnapshot, error)
}
