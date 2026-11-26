package callbackhttp

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strings"

	"docproc/domain"
)

const maxBodyBytes = 64 << 10

type CallbackHandler interface {
	HandleCallback(context.Context, domain.CallbackRequest) error
}

type callbackRequest struct {
	CallbackID string           `json:"callback_id"`
	DocumentID string           `json:"document_id"`
	Status     domain.DocStatus `json:"status"`
	Message    string           `json:"message"`
}

func NewHandler(callbacks CallbackHandler) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /callbacks", func(w http.ResponseWriter, r *http.Request) {
		mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if err != nil || mediaType != "application/json" {
			http.Error(w, "expected Content-Type: application/json", http.StatusUnsupportedMediaType)
			return
		}

		r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
		decoder := json.NewDecoder(r.Body)
		decoder.DisallowUnknownFields()
		var req callbackRequest
		if err := decoder.Decode(&req); err != nil {
			writeDecodeError(w, err)
			return
		}
		if err := decoder.Decode(new(json.RawMessage)); err != io.EOF {
			writeDecodeError(w, err)
			return
		}
		if strings.TrimSpace(req.CallbackID) == "" || strings.TrimSpace(req.DocumentID) == "" {
			http.Error(w, "callback_id and document_id are required", http.StatusBadRequest)
			return
		}

		err = callbacks.HandleCallback(r.Context(), domain.CallbackRequest{
			CallbackID: req.CallbackID,
			DocumentID: req.DocumentID,
			Status:     req.Status,
			Message:    req.Message,
		})
		switch {
		case err == nil:
			w.WriteHeader(http.StatusNoContent)
		case errors.Is(err, domain.ErrInvalidInput):
			http.Error(w, "invalid callback", http.StatusBadRequest)
		case errors.Is(err, domain.ErrDocumentNotFound):
			http.Error(w, "document not found", http.StatusNotFound)
		case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
			http.Error(w, "callback temporarily unavailable", http.StatusServiceUnavailable)
		default:
			http.Error(w, "could not apply callback", http.StatusInternalServerError)
		}
	})
	return mux
}

func writeDecodeError(w http.ResponseWriter, err error) {
	var limit *http.MaxBytesError
	if errors.As(err, &limit) {
		http.Error(w, "callback body exceeds 64 KiB", http.StatusRequestEntityTooLarge)
		return
	}
	http.Error(w, "expected one valid JSON callback", http.StatusBadRequest)
}
