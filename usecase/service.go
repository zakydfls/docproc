package usecase

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"docproc/domain"
)

const MaxConcurrent = 3

const (
	submitTimeout  = 30 * time.Second
	cleanupTimeout = 5 * time.Second

	maxBatchNoLen    = 64
	maxDocumentNoLen = 64
	maxCallbackIDLen = 128
)

type Service struct {
	repo           Repository
	client         PrincipalClient
	slots          chan struct{}
	logger         *slog.Logger
	retryBaseDelay time.Duration
}

func NewService(repo Repository, client PrincipalClient, options ...ServiceOption) *Service {
	config := serviceConfig{logger: slog.New(slog.DiscardHandler), retryBaseDelay: time.Second}
	for _, option := range options {
		option(&config)
	}
	return &Service{
		repo:           repo,
		client:         client,
		slots:          make(chan struct{}, MaxConcurrent),
		logger:         config.logger,
		retryBaseDelay: config.retryBaseDelay,
	}
}

func (s *Service) CreateBatch(ctx context.Context, batchNo string, docs []domain.Document) (*domain.Batch, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !validIdentifier(batchNo, maxBatchNoLen) {
		return nil, fmt.Errorf("batch number must be 1–%d characters: %w", maxBatchNoLen, domain.ErrInvalidInput)
	}
	for i, doc := range docs {
		if !validIdentifier(doc.DocumentNo, maxDocumentNoLen) {
			return nil, fmt.Errorf("document %d number must be 1–%d characters: %w", i, maxDocumentNoLen, domain.ErrInvalidInput)
		}
	}
	batch, err := s.repo.CreateBatch(ctx, batchNo, docs)
	if err != nil {
		return nil, fmt.Errorf("create batch %q: %w", batchNo, err)
	}
	s.logger.LogAttrs(ctx, slog.LevelInfo, "batch_created", slog.String("batch_no", batchNo), slog.Int("document_count", len(docs)))
	return batch, nil
}

func (s *Service) ProcessBatch(ctx context.Context, batchNo string) error {
	ids, err := s.repo.PendingDocumentIDs(ctx, batchNo)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("list pending documents for batch %q: %w", batchNo, err)
	}
	if len(ids) == 0 {
		return ctx.Err()
	}

	jobs := make(chan string)
	var workers sync.WaitGroup
	var recordError sync.Once
	var firstError error
	for range min(MaxConcurrent, len(ids)) {
		workers.Go(func() {
			for id := range jobs {
				if ctx.Err() != nil {
					return
				}
				if _, err := s.processDocument(ctx, id); err != nil {
					recordError.Do(func() { firstError = err })
				}
			}
		})
	}

send:
	for _, id := range ids {
		select {
		case jobs <- id:
		case <-ctx.Done():
			break send
		}
	}
	close(jobs)
	workers.Wait()
	if err := ctx.Err(); err != nil {
		return err
	}
	return firstError
}

func (s *Service) ProcessDocument(ctx context.Context, documentID string) error {
	cause, err := s.processDocument(ctx, documentID)
	if cause != nil {
		submitErr := fmt.Errorf("submit document %q: %w", documentID, cause)
		if err != nil {
			return errors.Join(submitErr, err)
		}
		return submitErr
	}
	if err != nil {
		return err
	}
	return ctx.Err()
}

func (s *Service) processDocument(ctx context.Context, documentID string) (submitErr, err error) {
	attempt, cause, err := s.claimAndSubmit(ctx, documentID)
	if err != nil || cause == nil {
		if err != nil {
			s.logFailure(ctx, "document_claim_failed", err, slog.String("document_id", documentID))
		} else if attempt > 0 {
			s.logger.LogAttrs(ctx, slog.LevelDebug, "submit_accepted", slog.String("document_id", documentID), slog.Int("attempt", attempt))
		}
		return nil, err
	}
	// Catat kegagalan submit agar dokumen tidak macet di PROCESSING saat cancel.
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()
	retryAt := s.retryAt(time.Now(), attempt)
	if err := s.repo.MarkSubmitFailed(cleanupCtx, documentID, attempt, cause, retryAt); err != nil {
		s.logFailure(cleanupCtx, "submit_outcome_persist_failed", err, slog.String("document_id", documentID), slog.Int("attempt", attempt))
		return cause, fmt.Errorf("record failed submit for document %q (attempt %d): %w", documentID, attempt, err)
	}
	s.logFailure(cleanupCtx, "submit_failed", cause, slog.String("document_id", documentID), slog.Int("attempt", attempt))
	return cause, nil
}

func (s *Service) claimAndSubmit(ctx context.Context, documentID string) (attempt int, submitErr, err error) {
	// Ambil slot sebelum klaim agar dokumen antre tetap PENDING saat cancel.
	select {
	case <-ctx.Done():
		return 0, nil, ctx.Err()
	case s.slots <- struct{}{}:
	}
	defer func() { <-s.slots }()
	if err := ctx.Err(); err != nil {
		return 0, nil, err
	}
	doc, claimed, err := s.repo.ClaimPending(ctx, documentID)
	if err != nil {
		return 0, nil, fmt.Errorf("claim document %q: %w", documentID, err)
	}
	if !claimed {
		return 0, nil, nil
	}

	submitCtx, cancel := context.WithTimeout(ctx, submitTimeout)
	defer cancel()
	return doc.AttemptCount, s.client.Submit(submitCtx, doc), nil
}

func (s *Service) HandleCallback(ctx context.Context, cb domain.CallbackRequest) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !validIdentifier(cb.CallbackID, maxCallbackIDLen) {
		return fmt.Errorf("callback ID must be 1–%d characters: %w", maxCallbackIDLen, domain.ErrInvalidInput)
	}
	if cb.Status != domain.StatusSuccess && cb.Status != domain.StatusFailed {
		return fmt.Errorf("callback status %q must be %s or %s: %w", cb.Status, domain.StatusSuccess, domain.StatusFailed, domain.ErrInvalidInput)
	}
	if !utf8.ValidString(cb.Message) || strings.ContainsRune(cb.Message, '\x00') {
		return fmt.Errorf("callback message must be UTF-8 without NUL: %w", domain.ErrInvalidInput)
	}
	var schedule RetrySchedule
	if cb.Status == domain.StatusFailed {
		now := time.Now()
		for i := range schedule {
			schedule[i] = s.retryAt(now, i+1)
		}
	}
	if err := s.repo.ApplyCallback(ctx, cb, schedule); err != nil {
		s.logFailure(ctx, "callback_failed", err, slog.String("document_id", cb.DocumentID), slog.String("callback_id", cb.CallbackID))
		return fmt.Errorf("apply callback %q to document %q: %w", cb.CallbackID, cb.DocumentID, err)
	}
	s.logger.LogAttrs(ctx, slog.LevelInfo, "callback_handled",
		slog.String("document_id", cb.DocumentID), slog.String("callback_id", cb.CallbackID), slog.String("reported_status", string(cb.Status)))
	return nil
}

func (s *Service) RetryFailed(ctx context.Context, batchNo string) (int, error) {
	count, err := s.repo.RetryFailed(ctx, batchNo, time.Now())
	if err != nil {
		return 0, fmt.Errorf("retry failed documents for batch %q: %w", batchNo, err)
	}
	if count > 0 {
		s.logger.LogAttrs(ctx, slog.LevelInfo, "retry_queued", slog.String("batch_no", batchNo), slog.Int("document_count", count))
	}
	return count, nil
}

func (s *Service) GetBatchStatus(ctx context.Context, batchNo string) (*domain.BatchStatus, error) {
	v, err := s.repo.Snapshot(ctx, batchNo)
	if err != nil {
		return nil, fmt.Errorf("get status for batch %q: %w", batchNo, err)
	}
	done := v.Pending == 0 && v.Processing == 0 && !v.Retryable
	status := domain.BatchPending
	if done {
		status = domain.BatchCompleted
	} else if v.Attempted {
		status = domain.BatchInProgress
	}
	return &domain.BatchStatus{
		BatchNo: batchNo,
		Total:   v.Total,
		Counts: map[domain.DocStatus]int{
			domain.StatusPending:    v.Pending,
			domain.StatusProcessing: v.Processing,
			domain.StatusSuccess:    v.Success,
			domain.StatusFailed:     v.Failed,
		},
		Done:   done,
		Status: status,
	}, nil
}

func validIdentifier(s string, max int) bool {
	return s != "" && utf8.ValidString(s) && utf8.RuneCountInString(s) <= max && !strings.ContainsRune(s, '\x00')
}
