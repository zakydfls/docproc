package postgres

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"docproc/domain"
	"docproc/usecase"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	gormpostgres "gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func openPostgresTest(t *testing.T) (context.Context, *gorm.DB, *Repository) {
	t.Helper()
	dsn := os.Getenv("DOCPROC_TEST_DSN")
	if dsn == "" {
		t.Skip("set DOCPROC_TEST_DSN to run PostgreSQL integration tests")
	}
	schemaSQL, err := os.ReadFile("../../db/schema.sql")
	if err != nil {
		t.Fatalf("read PostgreSQL test schema: %v", err)
	}
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parse PostgreSQL test DSN: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	t.Cleanup(cancel)
	admin := stdlib.OpenDB(*config)
	t.Cleanup(func() { _ = admin.Close() })
	schema := "docproc_test_" + strings.ToLower(rand.Text())
	quoted := pgx.Identifier{schema}.Sanitize()
	if _, err := admin.ExecContext(ctx, "CREATE SCHEMA "+quoted); err != nil {
		t.Fatalf("create isolated schema: %v", err)
	}
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := admin.ExecContext(cleanupCtx, "DROP SCHEMA "+quoted+" CASCADE"); err != nil {
			t.Errorf("drop test schema %s: %v", schema, err)
		}
	})

	isolated := config.Copy()
	isolated.RuntimeParams["search_path"] = schema
	pool := stdlib.OpenDB(*isolated)
	pool.SetMaxOpenConns(8)
	pool.SetMaxIdleConns(8)
	t.Cleanup(func() { _ = pool.Close() })
	if _, err := pool.ExecContext(ctx, string(schemaSQL)); err != nil {
		t.Fatalf("apply schema: %v", err)
	}
	db, err := gorm.Open(gormpostgres.New(gormpostgres.Config{Conn: pool}), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent),
	})
	if err != nil {
		t.Fatalf("open GORM: %v", err)
	}
	return ctx, db, New(db)
}

type postgresTestPrincipalFunc func(context.Context, domain.Document) error

func (f postgresTestPrincipalFunc) Submit(ctx context.Context, doc domain.Document) error {
	return f(ctx, doc)
}

func TestPostgresBatchLifecycle(t *testing.T) {
	ctx, db, repo := openPostgresTest(t)
	raw := []byte{0xff, 0, 0x81}
	expectedRaw := slices.Clone(raw)
	failure := errors.New("Principal unavailable: \x00\xff")
	const storedFailure = "Principal unavailable: \uFFFD\uFFFD"
	var submitted atomic.Int64
	client := postgresTestPrincipalFunc(func(_ context.Context, doc domain.Document) error {
		submitted.Add(1)
		switch doc.DocumentNo {
		case "raw":
			if !slices.Equal(doc.Payload, expectedRaw) || doc.AttemptCount != 1 {
				t.Errorf("raw document submit: %+v", doc)
			}
		case "nil":
			if doc.Payload != nil {
				t.Errorf("nil payload was not preserved: %#v", doc.Payload)
			}
			if doc.AttemptCount == 1 {
				return failure
			}
			if doc.AttemptCount != 2 || doc.LastError == nil || doc.LastError.Error() != storedFailure {
				t.Errorf("retry document submit: %+v", doc)
			}
		case "empty":
			if doc.Payload == nil || len(doc.Payload) != 0 {
				t.Errorf("non-nil empty payload was not preserved: %#v", doc.Payload)
			}
			return failure
		default:
			t.Errorf("unexpected document: %+v", doc)
		}
		return nil
	})
	svc := usecase.NewService(repo, client, usecase.WithRetryBaseDelay(0))
	batch, err := svc.CreateBatch(ctx, "batch", []domain.Document{
		{DocumentNo: "raw", Payload: raw}, {DocumentNo: "nil"}, {DocumentNo: "empty", Payload: []byte{}},
	})
	if err != nil {
		t.Fatal(err)
	}
	raw[0] = 2
	batch.Documents[0].Payload[2] = 3
	rawID, nilID := batch.Documents[0].ID, batch.Documents[1].ID
	var payloads []string
	if err := db.WithContext(ctx).Raw(`SELECT payload::text FROM documents ORDER BY id`).Scan(&payloads).Error; err != nil {
		t.Fatal(err)
	}
	if want := []string{`"/wCB"`, `null`, `""`}; !slices.Equal(payloads, want) {
		t.Fatalf("stored JSONB payloads: %v; want %v", payloads, want)
	}

	process := func() {
		t.Helper()
		if err := svc.ProcessBatch(ctx, batch.BatchNo); err != nil {
			t.Fatal(err)
		}
	}
	retry := func(want int) {
		t.Helper()
		if got, err := svc.RetryFailed(ctx, batch.BatchNo); err != nil || got != want {
			t.Fatalf("retry returned %d, %v; want %d, nil", got, err, want)
		}
	}
	callback := func(event domain.CallbackRequest) {
		t.Helper()
		if err := svc.HandleCallback(ctx, event); err != nil {
			t.Fatal(err)
		}
	}
	process()
	callback(domain.CallbackRequest{CallbackID: "raw-success", DocumentID: rawID, Status: domain.StatusSuccess})
	callback(domain.CallbackRequest{CallbackID: "raw-late", DocumentID: rawID, Status: domain.StatusFailed, Message: "late failure"})
	retry(2)
	process()
	if err := repo.MarkSubmitFailed(ctx, nilID, 1, errors.New("stale submit"), time.Time{}); err != nil {
		t.Fatal(err)
	}
	if v, err := repo.Snapshot(ctx, batch.BatchNo); err != nil || v != (usecase.BatchSnapshot{
		Total: 3, Success: 1, Processing: 1, Failed: 1, Attempted: true, Retryable: true,
	}) {
		t.Fatalf("snapshot after stale submit: %+v, %v", v, err)
	}
	callback(domain.CallbackRequest{CallbackID: "nil-success", DocumentID: nilID, Status: domain.StatusSuccess})
	retry(1)
	process()
	retry(0)
	process()

	status, err := svc.GetBatchStatus(ctx, batch.BatchNo)
	if err != nil {
		t.Fatal(err)
	}
	if !status.Done || status.Status != domain.BatchCompleted || status.Total != 3 ||
		status.Counts[domain.StatusSuccess] != 2 || status.Counts[domain.StatusFailed] != 1 || submitted.Load() != 6 {
		t.Fatalf("final status %+v after %d submits", status, submitted.Load())
	}
	var storedTotal int
	if err := db.WithContext(ctx).Raw(`SELECT total_documents FROM batches WHERE batch_no = ?`, batch.BatchNo).Row().Scan(&storedTotal); err != nil || storedTotal != 3 {
		t.Fatalf("stored total after callbacks and retries = %d, %v; want 3, nil", storedTotal, err)
	}
	var auditMessage string
	if result := db.WithContext(ctx).Raw(`SELECT payload->>'message' FROM document_callbacks WHERE callback_id = ?`, "raw-late").Scan(&auditMessage); result.Error != nil || result.RowsAffected != 1 || auditMessage != "late failure" {
		t.Fatalf("ignored failure audit message = %q, rows = %d, error = %v", auditMessage, result.RowsAffected, result.Error)
	}
}

func TestPostgresRetryDeadlines(t *testing.T) {
	ctx, db, repo := openPostgresTest(t)
	batch, err := repo.CreateBatch(ctx, "backoff", []domain.Document{{DocumentNo: "repeat"}, {DocumentNo: "late-success"}})
	if err != nil {
		t.Fatal(err)
	}
	id, lateID := batch.Documents[0].ID, batch.Documents[1].ID
	first := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	second := first.Add(time.Minute)
	schedule := usecase.RetrySchedule{first, second}
	claim := func(id string, attempt int) {
		t.Helper()
		doc, ok, err := repo.ClaimPending(ctx, id)
		if err != nil || !ok || doc.AttemptCount != attempt {
			t.Fatalf("claim %s for attempt %d = %+v, %t, %v", id, attempt, doc, ok, err)
		}
	}
	retry := func(now time.Time, want int) {
		t.Helper()
		if got, err := repo.RetryFailed(ctx, batch.BatchNo, now); err != nil || got != want {
			t.Fatalf("retry at %v = %d, %v; want %d, nil", now, got, err, want)
		}
	}
	deadline := func(id string, want time.Time) {
		t.Helper()
		var got sql.NullTime
		err := db.WithContext(ctx).Raw(`SELECT next_retry_at FROM documents WHERE id = ?`, postgresID(id)).Row().Scan(&got)
		if err != nil || got.Valid != !want.IsZero() || (got.Valid && !got.Time.Equal(want)) {
			t.Fatalf("deadline for %s = %v, %v; want %v (zero means NULL)", id, got, err, want)
		}
	}
	callback := func(callbackID, documentID string, status domain.DocStatus, deadlines usecase.RetrySchedule) {
		t.Helper()
		if err := repo.ApplyCallback(ctx, domain.CallbackRequest{
			CallbackID: callbackID, DocumentID: documentID, Status: status,
		}, deadlines); err != nil {
			t.Fatalf("callback %s: %v", callbackID, err)
		}
	}

	claim(id, 1)
	claim(lateID, 1)
	failure := errors.New("submit failed")
	if err := repo.MarkSubmitFailed(ctx, id, 1, failure, first); err != nil {
		t.Fatal(err)
	}
	callback("late-failure", lateID, domain.StatusFailed, schedule)
	deadline(id, first)
	deadline(lateID, first)
	retry(first.Add(-time.Microsecond), 0)
	if v, err := repo.Snapshot(ctx, batch.BatchNo); err != nil || v.Failed != 2 || !v.Retryable {
		t.Fatalf("waiting failures should keep batch retryable: %+v, %v", v, err)
	}
	callback("late-success", lateID, domain.StatusSuccess, schedule)
	deadline(lateID, time.Time{})
	retry(first, 1)
	deadline(id, time.Time{})

	claim(id, 2)
	if err := repo.MarkSubmitFailed(ctx, id, 1, failure, first); err != nil {
		t.Fatal(err)
	}
	callback("late-failure", id, domain.StatusFailed, usecase.RetrySchedule{})
	callback("second-attempt", id, domain.StatusFailed, schedule)
	callback("ignored-failure", id, domain.StatusFailed, usecase.RetrySchedule{})
	deadline(id, second)
	retry(second.Add(-time.Microsecond), 0)
	retry(second, 1)
	deadline(id, time.Time{})

	claim(id, 3)
	callback("final-attempt", id, domain.StatusFailed, schedule)
	deadline(id, time.Time{})
	retry(second.Add(time.Hour), 0)
	if v, err := repo.Snapshot(ctx, batch.BatchNo); err != nil || v.Failed != 1 || v.Success != 1 || v.Retryable {
		t.Fatalf("exhausted failure should not keep batch retryable: %+v, %v", v, err)
	}
}

func TestPostgresConcurrentClaim(t *testing.T) {
	ctx, db, repo := openPostgresTest(t)
	batch, err := repo.CreateBatch(ctx, "claims", []domain.Document{{DocumentNo: "doc"}})
	if err != nil {
		t.Fatal(err)
	}
	id := batch.Documents[0].ID
	func() {
		lockCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		lock := db.WithContext(lockCtx).Begin()
		if lock.Error != nil {
			t.Fatal(lock.Error)
		}
		defer lock.Rollback()
		if err := lock.Exec(`SELECT id FROM documents WHERE id = ? FOR UPDATE`, postgresID(id)).Error; err != nil {
			t.Fatal(err)
		}
		if _, claimed, err := repo.ClaimPending(lockCtx, id); err != nil || claimed {
			t.Fatalf("locked row should be skipped, claimed = %t, error = %v", claimed, err)
		}
	}()

	var winners atomic.Int64
	competePostgres(16, func() {
		doc, claimed, err := repo.ClaimPending(ctx, id)
		if err != nil {
			t.Errorf("claim: %v", err)
		} else if claimed {
			winners.Add(1)
			if doc.AttemptCount != 1 || doc.Status != domain.StatusProcessing || doc.ID != id {
				t.Errorf("claimed document: %+v", doc)
			}
		}
	})
	if n := winners.Load(); n != 1 {
		t.Fatalf("claim winners = %d, want 1", n)
	}
}

func TestPostgresConcurrentCallback(t *testing.T) {
	ctx, db, repo := openPostgresTest(t)
	batch, err := repo.CreateBatch(ctx, "callbacks", []domain.Document{{DocumentNo: "one"}, {DocumentNo: "two"}})
	if err != nil {
		t.Fatal(err)
	}
	claim := func(id string) domain.Document {
		t.Helper()
		doc, ok, err := repo.ClaimPending(ctx, id)
		if err != nil || !ok {
			t.Fatalf("claim %s = %t, %v", id, ok, err)
		}
		return doc
	}
	id, otherID := batch.Documents[0].ID, batch.Documents[1].ID
	claim(id)
	claim(otherID)
	event := domain.CallbackRequest{CallbackID: "once", DocumentID: id, Status: domain.StatusFailed}
	competePostgres(16, func() {
		if err := repo.ApplyCallback(ctx, event, usecase.RetrySchedule{}); err != nil {
			t.Errorf("callback: %v", err)
		}
	})
	if n, err := repo.RetryFailed(ctx, batch.BatchNo, time.Now()); err != nil || n != 1 {
		t.Fatalf("retry after failure callback = %d, %v", n, err)
	}
	if doc := claim(id); doc.AttemptCount != 2 || doc.LastError == nil || doc.LastError.Error() != "" {
		t.Fatalf("retry did not preserve an empty failure message: %+v", doc)
	}
	for _, target := range []string{id, otherID, "not-an-id"} {
		event.DocumentID = target
		if err := repo.ApplyCallback(ctx, event, usecase.RetrySchedule{}); err != nil {
			t.Fatalf("duplicate callback for %q: %v", target, err)
		}
	}
	if v, err := repo.Snapshot(ctx, batch.BatchNo); err != nil || v.Processing != 2 || v.Failed != 0 {
		t.Fatalf("duplicate event changed state: %+v, %v", v, err)
	}
	var n int64
	if err := db.WithContext(ctx).Table("document_callbacks").Count(&n).Error; err != nil || n != 1 {
		t.Fatalf("audit count = %d, %v; want 1, nil", n, err)
	}
}

func TestPostgresAtomicCreateAndMissingRecords(t *testing.T) {
	ctx, _, repo := openPostgresTest(t)
	const batchNo = "reuse"
	_, err := repo.CreateBatch(ctx, batchNo, []domain.Document{{DocumentNo: "same"}, {DocumentNo: "same"}})
	if !errors.Is(err, domain.ErrDuplicateDocument) {
		t.Fatalf("duplicate document error = %v", err)
	}
	if _, err := repo.Snapshot(ctx, batchNo); !errors.Is(err, domain.ErrBatchNotFound) {
		t.Fatalf("failed create left a batch: %v", err)
	}
	if _, err := repo.PendingDocumentIDs(ctx, batchNo); !errors.Is(err, domain.ErrBatchNotFound) {
		t.Fatalf("pending lookup for missing batch = %v", err)
	}
	if _, err := repo.RetryFailed(ctx, batchNo, time.Now()); !errors.Is(err, domain.ErrBatchNotFound) {
		t.Fatalf("retry for missing batch = %v", err)
	}
	if _, err := repo.CreateBatch(ctx, batchNo, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.CreateBatch(ctx, batchNo, nil); !errors.Is(err, domain.ErrBatchExists) {
		t.Fatalf("duplicate batch error = %v", err)
	}
	if v, err := repo.Snapshot(ctx, batchNo); err != nil || v != (usecase.BatchSnapshot{}) {
		t.Fatalf("empty batch snapshot = %+v, %v", v, err)
	}
	if ids, err := repo.PendingDocumentIDs(ctx, batchNo); err != nil || len(ids) != 0 {
		t.Fatalf("empty batch pending documents = %v, %v", ids, err)
	}
	const missingID = "9223372036854775807"
	if _, _, err := repo.ClaimPending(ctx, missingID); !errors.Is(err, domain.ErrDocumentNotFound) {
		t.Fatalf("missing document claim = %v", err)
	}
	if err := repo.MarkSubmitFailed(ctx, missingID, 1, errors.New("submit failed"), time.Time{}); !errors.Is(err, domain.ErrDocumentNotFound) {
		t.Fatalf("missing document submit failure = %v", err)
	}
	if err := repo.ApplyCallback(ctx, domain.CallbackRequest{CallbackID: "new", DocumentID: missingID, Status: domain.StatusSuccess}, usecase.RetrySchedule{}); !errors.Is(err, domain.ErrDocumentNotFound) {
		t.Fatalf("missing document callback = %v", err)
	}
}

func competePostgres(n int, fn func()) {
	var calls sync.WaitGroup
	start := make(chan struct{})
	for range n {
		calls.Go(func() {
			<-start
			fn()
		})
	}
	close(start)
	calls.Wait()
}
