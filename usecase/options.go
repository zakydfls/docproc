package usecase

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"time"

	"docproc/domain"
)

const maxRetryDelay = 30 * time.Second

type serviceConfig struct {
	logger         *slog.Logger
	retryBaseDelay time.Duration
}

type ServiceOption func(*serviceConfig)

func WithLogger(logger *slog.Logger) ServiceOption {
	return func(config *serviceConfig) {
		if logger != nil {
			config.logger = logger
		}
	}
}

func WithRetryBaseDelay(delay time.Duration) ServiceOption {
	return func(config *serviceConfig) {
		config.retryBaseDelay = min(max(delay, 0), maxRetryDelay)
	}
}

// Jadwal per percobaan agar callback tidak perlu membaca attempt sebelum update.
type RetrySchedule [domain.MaxAttempts - 1]time.Time

func (s RetrySchedule) ForAttempt(attempt int) time.Time {
	if attempt < 1 || attempt > len(s) {
		return time.Time{}
	}
	return s[attempt-1]
}

func (s *Service) retryAt(now time.Time, attempt int) time.Time {
	if attempt < 1 || attempt >= domain.MaxAttempts || s.retryBaseDelay == 0 {
		return time.Time{}
	}
	window := min(s.retryBaseDelay<<(attempt-1), maxRetryDelay)
	delay := window - time.Duration(rand.Int64N(int64(window/2)+1))
	return now.Add(delay)
}

func (s *Service) logFailure(ctx context.Context, event string, err error, attrs ...slog.Attr) {
	if !s.logger.Enabled(ctx, slog.LevelWarn) {
		return
	}
	kind := "operation_error"
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		kind = "deadline_exceeded"
	case errors.Is(err, context.Canceled):
		kind = "canceled"
	case errors.Is(err, domain.ErrDocumentNotFound):
		kind = "document_not_found"
	case errors.Is(err, domain.ErrInvalidInput):
		kind = "invalid_input"
	}
	s.logger.LogAttrs(ctx, slog.LevelWarn, event, append(attrs, slog.String("error_kind", kind))...)
}
