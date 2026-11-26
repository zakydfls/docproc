package domain

type DocStatus string

const (
	StatusPending    DocStatus = "PENDING"
	StatusProcessing DocStatus = "PROCESSING"
	StatusSuccess    DocStatus = "SUCCESS"
	StatusFailed     DocStatus = "FAILED"

	MaxAttempts = 3
)

type BatchState string

const (
	BatchPending    BatchState = "PENDING"
	BatchInProgress BatchState = "IN_PROGRESS"
	BatchCompleted  BatchState = "COMPLETED"
)

type sentinelError string

func (e sentinelError) Error() string { return string(e) }

const (
	ErrBatchNotFound     sentinelError = "batch not found"
	ErrDocumentNotFound  sentinelError = "document not found"
	ErrBatchExists       sentinelError = "batch already exists"
	ErrDuplicateDocument sentinelError = "duplicate document number in batch"
	ErrInvalidInput      sentinelError = "invalid input"
)

var _ error = ErrBatchNotFound

type Document struct {
	ID           string
	BatchID      string
	DocumentNo   string
	Payload      []byte
	Status       DocStatus
	AttemptCount int
	LastError    error
}

type Batch struct {
	ID        string
	BatchNo   string
	Documents []Document
}

type BatchStatus struct {
	BatchNo string
	Total   int
	Counts  map[DocStatus]int
	Done    bool
	Status  BatchState
}

type CallbackRequest struct {
	CallbackID string
	DocumentID string
	Status     DocStatus
	Message    string
}
