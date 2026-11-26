package usecase_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"

	"docproc/domain"
	"docproc/infrastructure/memory"
	"docproc/usecase"
)

type submitFunc func(context.Context, domain.Document) error

func (f submitFunc) Submit(ctx context.Context, doc domain.Document) error {
	return f(ctx, doc)
}

func TestServiceStructuredLogging(t *testing.T) {
	const (
		payload = "private document payload"
		message = "private callback message"
		detail  = "private principal response"
	)
	ctx := t.Context()
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	svc := usecase.NewService(memory.New(), submitFunc(func(context.Context, domain.Document) error {
		return errors.New(detail)
	}), usecase.WithLogger(logger), usecase.WithRetryBaseDelay(0))
	batch, err := svc.CreateBatch(ctx, "log-batch", []domain.Document{{DocumentNo: "doc", Payload: []byte(payload)}})
	if err != nil {
		t.Fatal(err)
	}
	docID := batch.Documents[0].ID
	if err := svc.ProcessBatch(ctx, batch.BatchNo); err != nil {
		t.Fatal(err)
	}
	if n, err := svc.RetryFailed(ctx, batch.BatchNo); err != nil || n != 1 {
		t.Fatalf("retry = %d, %v; want 1, nil", n, err)
	}
	if err := svc.ProcessBatch(ctx, batch.BatchNo); err != nil {
		t.Fatal(err)
	}
	if err := svc.HandleCallback(ctx, domain.CallbackRequest{
		CallbackID: "event-1", DocumentID: docID, Status: domain.StatusSuccess, Message: message,
	}); err != nil {
		t.Fatal(err)
	}

	for _, secret := range []string{payload, detail, message} {
		if strings.Contains(logs.String(), secret) {
			t.Fatal("service logged sensitive data")
		}
	}
	decoder := json.NewDecoder(&logs)
	events := make(map[string]map[string]any)
	for {
		var event map[string]any
		err := decoder.Decode(&event)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		name, _ := event["msg"].(string)
		events[name] = event
	}
	for name, fields := range map[string]map[string]any{
		"batch_created":    {"batch_no": "log-batch", "document_count": float64(1)},
		"submit_failed":    {"document_id": docID, "attempt": float64(2), "error_kind": "operation_error", "level": "WARN"},
		"retry_queued":     {"batch_no": "log-batch", "document_count": float64(1)},
		"callback_handled": {"document_id": docID, "callback_id": "event-1", "reported_status": "SUCCESS"},
	} {
		for key, want := range fields {
			if got := events[name][key]; got != want {
				t.Errorf("%s.%s = %v, want %v", name, key, got, want)
			}
		}
	}
}
