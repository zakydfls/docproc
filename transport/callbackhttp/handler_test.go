package callbackhttp_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"docproc/domain"
	"docproc/infrastructure/memory"
	"docproc/transport/callbackhttp"
	"docproc/usecase"
)

type acceptingPrincipal struct{}

func (acceptingPrincipal) Submit(context.Context, domain.Document) error { return nil }

type callbackFunc func(context.Context, domain.CallbackRequest) error

func (f callbackFunc) HandleCallback(ctx context.Context, cb domain.CallbackRequest) error {
	return f(ctx, cb)
}

func startHTTP(t *testing.T, handler callbackhttp.CallbackHandler) (*httptest.Server, *http.Client) {
	t.Helper()
	server := httptest.NewServer(callbackhttp.NewHandler(handler))
	t.Cleanup(server.Close)
	client := server.Client()
	client.Timeout = 5 * time.Second
	return server, client
}

func callHTTP(t *testing.T, server *httptest.Server, client *http.Client, method, contentType, body string) (int, http.Header, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, server.URL+"/callbacks", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", contentType)
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	return res.StatusCode, res.Header, string(data)
}

func TestCallbackLifecycle(t *testing.T) {
	ctx := t.Context()
	svc := usecase.NewService(memory.New(), acceptingPrincipal{}, usecase.WithRetryBaseDelay(0))
	server, client := startHTTP(t, svc)
	batch, err := svc.CreateBatch(ctx, "http-batch", []domain.Document{{DocumentNo: "doc-1"}})
	if err != nil {
		t.Fatal(err)
	}
	docID := batch.Documents[0].ID
	process := func() {
		t.Helper()
		if err := svc.ProcessBatch(ctx, batch.BatchNo); err != nil {
			t.Fatal(err)
		}
	}
	post := func(id string, status domain.DocStatus) {
		t.Helper()
		body, err := json.Marshal(map[string]string{
			"callback_id": id,
			"document_id": docID,
			"status":      string(status),
			"message":     "principal result",
		})
		if err != nil {
			t.Fatal(err)
		}
		if code, _, body := callHTTP(t, server, client, http.MethodPost, "application/json; charset=utf-8", string(body)); code != http.StatusNoContent || body != "" {
			t.Fatalf("callback %s: HTTP %d %q, want 204 with empty body", id, code, body)
		}
	}

	process()
	post("initial-failure", domain.StatusFailed)
	if count, err := svc.RetryFailed(ctx, batch.BatchNo); err != nil || count != 1 {
		t.Fatalf("retry = %d, %v; want 1, nil", count, err)
	}
	process()
	post("initial-failure", domain.StatusFailed)
	status, err := svc.GetBatchStatus(ctx, batch.BatchNo)
	if err != nil || status.Counts[domain.StatusProcessing] != 1 || status.Counts[domain.StatusFailed] != 0 {
		t.Fatalf("duplicate changed retried document: %+v, %v", status, err)
	}

	post("success", domain.StatusSuccess)
	post("late-failure", domain.StatusFailed)
	status, err = svc.GetBatchStatus(ctx, batch.BatchNo)
	if err != nil || !status.Done || status.Status != domain.BatchCompleted || status.Counts[domain.StatusSuccess] != 1 {
		t.Fatalf("completed batch = %+v, %v", status, err)
	}
}

func TestCallbackRejectsInvalidRequests(t *testing.T) {
	svc := usecase.NewService(memory.New(), acceptingPrincipal{})
	server, client := startHTTP(t, svc)
	const jsonType = "application/json"
	const valid = `{"callback_id":"event","document_id":"1","status":"SUCCESS"}`
	for _, tc := range []struct {
		name, method, contentType, body string
		want                            int
	}{
		{"wrong method", http.MethodGet, jsonType, valid, http.StatusMethodNotAllowed},
		{"wrong media type", http.MethodPost, "text/plain", valid, http.StatusUnsupportedMediaType},
		{"malformed JSON", http.MethodPost, jsonType, `{"callback_id":`, http.StatusBadRequest},
		{"multiple JSON values", http.MethodPost, jsonType, valid + `{}`, http.StatusBadRequest},
		{"unknown field", http.MethodPost, jsonType, strings.Replace(valid, `"status"`, `"unexpected"`, 1), http.StatusBadRequest},
		{"blank document ID", http.MethodPost, jsonType, strings.Replace(valid, `"1"`, `" "`, 1), http.StatusBadRequest},
		{"missing callback ID", http.MethodPost, jsonType, `{"document_id":"1","status":"SUCCESS"}`, http.StatusBadRequest},
		{"invalid status", http.MethodPost, jsonType, strings.Replace(valid, `"SUCCESS"`, `"PENDING"`, 1), http.StatusBadRequest},
		{"NUL in callback message", http.MethodPost, jsonType, `{"callback_id":"event","document_id":"1","status":"SUCCESS","message":"a\u0000b"}`, http.StatusBadRequest},
		{"body too large", http.MethodPost, jsonType, valid + strings.Repeat(" ", 64<<10), http.StatusRequestEntityTooLarge},
		{"unknown document", http.MethodPost, jsonType, valid, http.StatusNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, headers, body := callHTTP(t, server, client, tc.method, tc.contentType, tc.body)
			if code != tc.want {
				t.Fatalf("HTTP %d %q, want %d", code, body, tc.want)
			}
			if tc.want == http.StatusMethodNotAllowed && headers.Get("Allow") != http.MethodPost {
				t.Errorf("Allow = %q, want POST", headers.Get("Allow"))
			}
		})
	}
}

func TestCallbackMapsServiceErrorsWithoutLeakingDetails(t *testing.T) {
	const detail = "private storage details"
	for _, tc := range []struct {
		cause error
		want  int
	}{
		{errors.New(detail), http.StatusInternalServerError},
		{context.DeadlineExceeded, http.StatusServiceUnavailable},
	} {
		t.Run(http.StatusText(tc.want), func(t *testing.T) {
			server, client := startHTTP(t, callbackFunc(func(context.Context, domain.CallbackRequest) error {
				return fmt.Errorf("%s: %w", detail, tc.cause)
			}))
			code, _, body := callHTTP(t, server, client, http.MethodPost, "application/json", `{"callback_id":"event","document_id":"1","status":"SUCCESS"}`)
			if code != tc.want || strings.Contains(body, detail) {
				t.Fatalf("HTTP %d %q, want %d without storage details", code, body, tc.want)
			}
		})
	}
}
