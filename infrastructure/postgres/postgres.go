package postgres

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"docproc/domain"
	"docproc/usecase"

	"github.com/jackc/pgx/v5/pgconn"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type Repository struct {
	db *gorm.DB
}

func New(db *gorm.DB) *Repository {
	return &Repository{db: db.Session(&gorm.Session{SkipDefaultTransaction: true})}
}

var _ usecase.Repository = (*Repository)(nil)

type postgresBatchRow struct {
	ID             int64
	BatchNo        string
	TotalDocuments int
}

func (postgresBatchRow) TableName() string { return "batches" }

type postgresDocumentRow struct {
	ID           int64
	BatchID      int64
	DocumentNo   string
	Payload      postgresPayload  `gorm:"type:jsonb"`
	Status       domain.DocStatus `gorm:"<-:update"`
	AttemptCount int              `gorm:"<-:update"`
	LastError    sql.NullString   `gorm:"<-:update"`
}

func (postgresDocumentRow) TableName() string { return "documents" }

type postgresCallbackRow struct {
	ID         int64
	DocumentID int64
	CallbackID string
	Status     domain.DocStatus
	Payload    callbackPayload `gorm:"serializer:json;type:jsonb"`
}

func (postgresCallbackRow) TableName() string { return "document_callbacks" }

type callbackPayload struct {
	Message string `json:"message"`
}

type postgresPayload []byte

func (p postgresPayload) Value() (driver.Value, error) {
	if p == nil {
		return "null", nil
	}
	encoded := make([]byte, 1, base64.StdEncoding.EncodedLen(len(p))+2)
	encoded[0] = '"'
	encoded = base64.StdEncoding.AppendEncode(encoded, p)
	encoded = append(encoded, '"')
	return string(encoded), nil
}

func (p *postgresPayload) Scan(src any) error {
	switch value := src.(type) {
	case []byte:
		return json.Unmarshal(value, (*[]byte)(p))
	case string:
		return json.Unmarshal([]byte(value), (*[]byte)(p))
	default:
		return fmt.Errorf("unexpected JSONB payload type %T", src)
	}
}

func (r *Repository) CreateBatch(ctx context.Context, batchNo string, docs []domain.Document) (*domain.Batch, error) {
	batch := postgresBatchRow{BatchNo: batchNo, TotalDocuments: len(docs)}
	rows := make([]postgresDocumentRow, len(docs))
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Create(&batch).Error; err != nil {
			if errors.Is(err, gorm.ErrDuplicatedKey) || postgresConstraint(err, "23505", "batches_batch_no_key") {
				return domain.ErrBatchExists
			}
			return err
		}
		if len(rows) == 0 {
			return nil
		}
		for i, doc := range docs {
			rows[i] = postgresDocumentRow{BatchID: batch.ID, DocumentNo: doc.DocumentNo, Payload: postgresPayload(doc.Payload)}
		}
		if err := tx.CreateInBatches(&rows, 1000).Error; err != nil {
			if errors.Is(err, gorm.ErrDuplicatedKey) || postgresConstraint(err, "23505", "documents_batch_id_document_no_key") {
				return domain.ErrDuplicateDocument
			}
			return err
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("create batch %q: %w", batchNo, err)
	}
	batchID := strconv.FormatInt(batch.ID, 10)
	created := make([]domain.Document, len(rows))
	for i, row := range rows {
		created[i] = domain.Document{
			ID:         strconv.FormatInt(row.ID, 10),
			BatchID:    batchID,
			DocumentNo: row.DocumentNo,
			Payload:    slices.Clone(docs[i].Payload),
			Status:     domain.StatusPending,
		}
	}
	return &domain.Batch{ID: batchID, BatchNo: batchNo, Documents: created}, nil
}

func (r *Repository) PendingDocumentIDs(ctx context.Context, batchNo string) ([]string, error) {
	var ids []int64
	// ID 0 membedakan batch kosong atau selesai dari batch yang tidak ada.
	err := r.db.WithContext(ctx).Table("batches AS b").
		Joins(`LEFT JOIN documents AS d ON d.batch_id = b.id
		    AND d.status = ? AND d.attempt_count < d.max_attempts`, domain.StatusPending).
		Where("b.batch_no = ?", batchNo).
		Order("d.id").
		Pluck("COALESCE(d.id, 0)", &ids).Error
	if err != nil {
		return nil, fmt.Errorf("list pending documents in batch %q: %w", batchNo, err)
	}
	if len(ids) == 0 {
		return nil, domain.ErrBatchNotFound
	}
	if ids[0] == 0 {
		return nil, nil
	}
	pending := make([]string, len(ids))
	for i, id := range ids {
		pending[i] = strconv.FormatInt(id, 10)
	}
	return pending, nil
}

func (r *Repository) ClaimPending(ctx context.Context, documentID string) (domain.Document, bool, error) {
	id := postgresID(documentID)
	if id == 0 {
		return domain.Document{}, false, domain.ErrDocumentNotFound
	}
	var row postgresDocumentRow
	const query = `
		WITH candidate AS (
		    SELECT id FROM documents
		    WHERE id = ? AND status = 'PENDING' AND attempt_count < max_attempts
		    ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED
		)
		UPDATE documents AS d
		SET status = 'PROCESSING', attempt_count = d.attempt_count + 1, updated_at = now()
		FROM candidate AS c
		WHERE d.id = c.id
		RETURNING d.id, d.batch_id, d.document_no, d.payload, d.status, d.attempt_count, d.last_error`
	db := r.db.WithContext(ctx)
	result := db.Raw(query, id).Scan(&row)
	if result.Error != nil {
		return domain.Document{}, false, fmt.Errorf("claim document %q: %w", documentID, result.Error)
	}
	if result.RowsAffected == 0 {
		return domain.Document{}, false, postgresDocumentExists(db, id)
	}
	doc := domain.Document{
		ID:           documentID,
		BatchID:      strconv.FormatInt(row.BatchID, 10),
		DocumentNo:   row.DocumentNo,
		Payload:      []byte(row.Payload),
		Status:       row.Status,
		AttemptCount: row.AttemptCount,
	}
	if row.LastError.Valid {
		doc.LastError = errors.New(row.LastError.String)
	}
	return doc, true, nil
}

func (r *Repository) MarkSubmitFailed(ctx context.Context, documentID string, attempt int, cause error, retryAt time.Time) error {
	id := postgresID(documentID)
	if id == 0 {
		return domain.ErrDocumentNotFound
	}
	var message any
	if cause != nil {
		message = strings.ToValidUTF8(strings.ReplaceAll(cause.Error(), "\x00", "\uFFFD"), "\uFFFD")
	}
	db := r.db.WithContext(ctx)
	result := db.Model(&postgresDocumentRow{}).
		Where("id = ? AND status = ? AND attempt_count = ?", id, domain.StatusProcessing, attempt).
		UpdateColumns(map[string]any{
			"status":        domain.StatusFailed,
			"last_error":    message,
			"next_retry_at": nullableRetryAt(retryAt),
			"updated_at":    gorm.Expr("now()"),
		})
	if result.Error != nil {
		return fmt.Errorf("mark submit failed for document %q: %w", documentID, result.Error)
	}
	if result.RowsAffected == 0 {
		return postgresDocumentExists(db, id)
	}
	return nil
}

func (r *Repository) ApplyCallback(ctx context.Context, cb domain.CallbackRequest, schedule usecase.RetrySchedule) error {
	id := postgresID(cb.DocumentID)
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		event := postgresCallbackRow{
			DocumentID: id,
			CallbackID: cb.CallbackID,
			Status:     cb.Status,
			Payload:    callbackPayload{Message: cb.Message},
		}
		result := tx.Clauses(clause.OnConflict{
			Columns:   []clause.Column{{Name: "callback_id"}},
			DoNothing: true,
		}).Create(&event)
		if result.Error != nil {
			if errors.Is(result.Error, gorm.ErrForeignKeyViolated) ||
				postgresConstraint(result.Error, "23503", "document_callbacks_document_id_fkey") {
				return domain.ErrDocumentNotFound
			}
			if errors.Is(result.Error, gorm.ErrCheckConstraintViolated) ||
				postgresConstraint(result.Error, "23514", "document_callbacks_status_check") {
				return domain.ErrInvalidInput
			}
			return result.Error
		}
		if result.RowsAffected == 0 {
			return nil
		}
		docs := tx.Model(&postgresDocumentRow{}).Where("id = ?", id)
		var message any = cb.Message
		var retryAt any
		if cb.Status == domain.StatusSuccess {
			docs = docs.Where("status IN (?, ?)", domain.StatusProcessing, domain.StatusFailed)
			message = nil
		} else {
			docs = docs.Where("status = ?", domain.StatusProcessing)
			retryAt = gorm.Expr("CASE attempt_count WHEN 1 THEN CAST(? AS timestamptz) WHEN 2 THEN CAST(? AS timestamptz) END",
				nullableRetryAt(schedule.ForAttempt(1)), nullableRetryAt(schedule.ForAttempt(2)))
		}
		return docs.UpdateColumns(map[string]any{
			"status":        cb.Status,
			"last_error":    message,
			"next_retry_at": retryAt,
			"updated_at":    gorm.Expr("now()"),
		}).Error
	})
	if err != nil {
		return fmt.Errorf("apply callback %q: %w", cb.CallbackID, err)
	}
	return nil
}

func (r *Repository) RetryFailed(ctx context.Context, batchNo string, now time.Time) (int, error) {
	db := r.db.WithContext(ctx)
	batch := db.Model(&postgresBatchRow{}).Select("id").Where("batch_no = ?", batchNo)
	result := db.Model(&postgresDocumentRow{}).
		Where("batch_id = (?)", batch).
		Where("status = ? AND attempt_count < max_attempts", domain.StatusFailed).
		Where("(next_retry_at IS NULL OR next_retry_at <= ?)", now).
		UpdateColumns(map[string]any{
			"status":        domain.StatusPending,
			"next_retry_at": nil,
			"updated_at":    gorm.Expr("now()"),
		})
	if result.Error != nil {
		return 0, fmt.Errorf("retry failed documents in batch %q: %w", batchNo, result.Error)
	}
	if result.RowsAffected != 0 {
		return int(result.RowsAffected), nil
	}
	var batchID int64
	found := batch.Find(&batchID)
	if found.Error != nil {
		return 0, fmt.Errorf("look up batch %q: %w", batchNo, found.Error)
	}
	if found.RowsAffected == 0 {
		return 0, domain.ErrBatchNotFound
	}
	return 0, nil
}

func (r *Repository) Snapshot(ctx context.Context, batchNo string) (usecase.BatchSnapshot, error) {
	var snapshot usecase.BatchSnapshot
	const counts = `
		b.total_documents AS total,
		count(*) FILTER (WHERE d.status = ?) AS pending,
		count(*) FILTER (WHERE d.status = ?) AS processing,
		count(*) FILTER (WHERE d.status = ?) AS success,
		count(*) FILTER (WHERE d.status = ?) AS failed,
		COALESCE(bool_or(d.attempt_count > 0), false) AS attempted,
		COALESCE(bool_or(d.status = ? AND d.attempt_count < d.max_attempts), false) AS retryable`
	result := r.db.WithContext(ctx).Table("batches AS b").
		Select(counts, domain.StatusPending, domain.StatusProcessing, domain.StatusSuccess, domain.StatusFailed, domain.StatusFailed).
		Joins("LEFT JOIN documents AS d ON d.batch_id = b.id").
		Where("b.batch_no = ?", batchNo).
		Group("b.id").
		Scan(&snapshot)
	if result.Error != nil {
		return usecase.BatchSnapshot{}, fmt.Errorf("snapshot batch %q: %w", batchNo, result.Error)
	}
	if result.RowsAffected == 0 {
		return usecase.BatchSnapshot{}, domain.ErrBatchNotFound
	}
	return snapshot, nil
}

func nullableRetryAt(retryAt time.Time) any {
	if retryAt.IsZero() {
		return nil
	}
	return retryAt
}

func postgresID(s string) int64 {
	if len(s) == 0 || s[0] < '1' || s[0] > '9' {
		return 0
	}
	id, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0
	}
	return id
}

func postgresDocumentExists(db *gorm.DB, id int64) error {
	var foundID int64
	result := db.Model(&postgresDocumentRow{}).Select("id").Where("id = ?", id).Find(&foundID)
	if result.Error != nil {
		return fmt.Errorf("look up document %d: %w", id, result.Error)
	}
	if result.RowsAffected == 0 {
		return domain.ErrDocumentNotFound
	}
	return nil
}

func postgresConstraint(err error, code, name string) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == code && pgErr.ConstraintName == name
}
