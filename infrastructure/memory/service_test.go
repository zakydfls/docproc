package memory

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"docproc/domain"
	"docproc/usecase"
)

type submitFunc func(context.Context, domain.Document) error

func (f submitFunc) Submit(ctx context.Context, doc domain.Document) error {
	return f(ctx, doc)
}

func acceptSubmit(context.Context, domain.Document) error { return nil }

func newImmediateRetryService(repo *Repository, client submitFunc) *usecase.Service {
	return usecase.NewService(repo, client, usecase.WithRetryBaseDelay(0))
}

func waitForSubmitRelease(ctx context.Context, release <-chan struct{}, err error) error {
	select {
	case <-release:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func testDocuments(n int) []domain.Document {
	docs := make([]domain.Document, n)
	for i := range docs {
		docs[i].DocumentNo = fmt.Sprintf("document-%d", i+1)
	}
	return docs
}

func requireNoError(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func createTestBatch(t testing.TB, svc *usecase.Service, batchNo string, docs []domain.Document) *domain.Batch {
	t.Helper()
	batch, err := svc.CreateBatch(context.Background(), batchNo, docs)
	if err != nil {
		t.Fatalf("create batch %q: %v", batchNo, err)
	}
	if batch == nil || len(batch.Documents) != len(docs) {
		t.Fatalf("create batch %q returned %+v, want %d documents", batchNo, batch, len(docs))
	}
	return batch
}

type testCounts struct{ pending, processing, success, failed int }

func requireBatchStatus(t *testing.T, svc *usecase.Service, batchNo string, status domain.BatchState, counts testCounts) {
	t.Helper()
	got, err := svc.GetBatchStatus(context.Background(), batchNo)
	if err != nil {
		t.Fatalf("get status for %q: %v", batchNo, err)
	}
	want := domain.BatchStatus{
		BatchNo: batchNo,
		Total:   counts.pending + counts.processing + counts.success + counts.failed,
		Counts: map[domain.DocStatus]int{
			domain.StatusPending:    counts.pending,
			domain.StatusProcessing: counts.processing,
			domain.StatusSuccess:    counts.success,
			domain.StatusFailed:     counts.failed,
		},
		Done:   status == domain.BatchCompleted,
		Status: status,
	}
	if got == nil || got.BatchNo != want.BatchNo || got.Total != want.Total || got.Done != want.Done ||
		got.Status != want.Status || !maps.Equal(got.Counts, want.Counts) {
		t.Fatalf("batch status = %+v, want %+v", got, want)
	}
}

func requireRetryCount(t *testing.T, svc *usecase.Service, batchNo string, want int) {
	t.Helper()
	got, err := svc.RetryFailed(context.Background(), batchNo)
	if err != nil || got != want {
		t.Fatalf("retry %q = (%d, %v), want (%d, nil)", batchNo, got, err, want)
	}
}

func requireCallbackAudit(t *testing.T, repo *Repository, events ...domain.CallbackRequest) {
	t.Helper()
	repo.mu.Lock()
	defer repo.mu.Unlock()
	if len(repo.callbacks) != len(events) {
		t.Fatalf("callback audit = %v, want %v", repo.callbacks, events)
	}
	for _, want := range events {
		if got := repo.callbacks[want.CallbackID]; got != want {
			t.Fatalf("callback audit[%q] = %+v, want %+v", want.CallbackID, got, want)
		}
	}
}

func storedRetryDeadline(repo *Repository, documentID string) time.Time {
	repo.mu.Lock()
	defer repo.mu.Unlock()
	return repo.documents[documentID].nextRetryAt
}

func TestProcessBatchSharesThreeSubmitSlots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const docsPerBatch = 10
		ctx := context.Background()
		release := make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()
		var calls, inflight, peak atomic.Int32
		svc := newImmediateRetryService(New(), submitFunc(func(ctx context.Context, _ domain.Document) error {
			n := inflight.Add(1)
			defer inflight.Add(-1)
			calls.Add(1)
			for old := peak.Load(); n > old && !peak.CompareAndSwap(old, n); old = peak.Load() {
			}
			return waitForSubmitRelease(ctx, release, nil)
		}))
		createTestBatch(t, svc, "first", testDocuments(docsPerBatch))
		createTestBatch(t, svc, "second", testDocuments(docsPerBatch))
		direct := createTestBatch(t, svc, "direct", testDocuments(1))

		results := make(chan error, 3)
		go func() { results <- svc.ProcessBatch(ctx, "first") }()
		synctest.Wait()
		if got := inflight.Load(); got != 3 {
			t.Fatalf("first batch has %d simultaneous submits, want 3", got)
		}

		go func() { results <- svc.ProcessBatch(ctx, "second") }()
		go func() { results <- svc.ProcessDocument(ctx, direct.Documents[0].ID) }()
		synctest.Wait()
		if got := calls.Load(); got != 3 {
			t.Fatalf("started %d submits before releasing the shared slots, want 3", got)
		}
		unblock()
		for range 3 {
			requireNoError(t, <-results)
		}
		if got := peak.Load(); got != 3 {
			t.Errorf("peak simultaneous submits = %d, want 3", got)
		}
		if got := calls.Load(); got != 2*docsPerBatch+1 {
			t.Errorf("total submits = %d, want %d", got, 2*docsPerBatch+1)
		}
		requireBatchStatus(t, svc, "first", domain.BatchInProgress, testCounts{processing: docsPerBatch})
		requireBatchStatus(t, svc, "second", domain.BatchInProgress, testCounts{processing: docsPerBatch})
		requireBatchStatus(t, svc, "direct", domain.BatchInProgress, testCounts{processing: 1})
	})
}

func TestRetryFailedStopsAfterThreeAttempts(t *testing.T) {
	const docs = 4
	ctx := context.Background()
	submitErr := errors.New("principal rejected submission")
	var mu sync.Mutex
	history := make(map[string][]int)
	svc := newImmediateRetryService(New(), submitFunc(func(_ context.Context, doc domain.Document) error {
		mu.Lock()
		history[doc.ID] = append(history[doc.ID], doc.AttemptCount)
		mu.Unlock()
		return submitErr
	}))
	batch := createTestBatch(t, svc, "retries", testDocuments(docs))
	requireBatchStatus(t, svc, batch.BatchNo, domain.BatchPending, testCounts{pending: docs})

	for attempt := 1; attempt <= 3; attempt++ {
		requireNoError(t, svc.ProcessBatch(ctx, batch.BatchNo))
		if attempt < 3 {
			requireBatchStatus(t, svc, batch.BatchNo, domain.BatchInProgress, testCounts{failed: docs})
			requireRetryCount(t, svc, batch.BatchNo, docs)
			requireBatchStatus(t, svc, batch.BatchNo, domain.BatchInProgress, testCounts{pending: docs})
		}
	}
	requireRetryCount(t, svc, batch.BatchNo, 0)
	requireNoError(t, svc.ProcessBatch(ctx, batch.BatchNo))
	requireBatchStatus(t, svc, batch.BatchNo, domain.BatchCompleted, testCounts{failed: docs})

	mu.Lock()
	defer mu.Unlock()
	for _, doc := range batch.Documents {
		if got := history[doc.ID]; !slices.Equal(got, []int{1, 2, 3}) {
			t.Errorf("document %s submit attempts = %v, want [1 2 3]", doc.ID, got)
		}
	}
}

func TestRetryFailedHonorsDefaultBackoff(t *testing.T) {
	for _, tc := range []struct {
		name     string
		callback bool
	}{
		{name: "submit error"},
		{name: "failed callback", callback: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const failureLatency = 3 * time.Second
				ctx := context.Background()
				repo := New()
				submitErr := errors.New("submission failed")
				var attempts []int
				svc := usecase.NewService(repo, submitFunc(func(_ context.Context, doc domain.Document) error {
					attempts = append(attempts, doc.AttemptCount)
					if tc.callback {
						return nil
					}
					time.Sleep(failureLatency)
					return submitErr
				}))
				batch := createTestBatch(t, svc, "backoff", testDocuments(1))
				id := batch.Documents[0].ID

				for attempt := 1; attempt <= domain.MaxAttempts; attempt++ {
					failedAt := time.Now().Add(failureLatency)
					err := svc.ProcessDocument(ctx, id)
					cb := domain.CallbackRequest{
						CallbackID: fmt.Sprintf("failure-%d", attempt),
						DocumentID: id,
						Status:     domain.StatusFailed,
					}
					if tc.callback {
						requireNoError(t, err)
						time.Sleep(failureLatency)
						requireNoError(t, svc.HandleCallback(ctx, cb))
					} else if !errors.Is(err, submitErr) {
						t.Fatalf("attempt %d: process error = %v, want %v", attempt, err, submitErr)
					}

					deadline := storedRetryDeadline(repo, id)
					if attempt == domain.MaxAttempts {
						if !deadline.IsZero() {
							t.Fatalf("final attempt has retry deadline %v", deadline)
						}
						break
					}
					window := time.Second << (attempt - 1)
					if delay := deadline.Sub(failedAt); delay < window/2 || delay > window {
						t.Fatalf("attempt %d: retry delay = %v, want in [%v, %v]", attempt, delay, window/2, window)
					}
					requireBatchStatus(t, svc, batch.BatchNo, domain.BatchInProgress, testCounts{failed: 1})
					requireRetryCount(t, svc, batch.BatchNo, 0)

					time.Sleep(time.Until(deadline) - time.Nanosecond)
					if tc.callback {
						requireNoError(t, svc.HandleCallback(ctx, cb))
					}
					cb.CallbackID = fmt.Sprintf("ignored-%d", attempt)
					requireNoError(t, svc.HandleCallback(ctx, cb))
					if got := storedRetryDeadline(repo, id); !got.Equal(deadline) {
						t.Fatalf("attempt %d: late failure changed retry deadline from %v to %v", attempt, deadline, got)
					}
					requireRetryCount(t, svc, batch.BatchNo, 0)
					requireNoError(t, svc.ProcessBatch(ctx, batch.BatchNo))
					if len(attempts) != attempt {
						t.Fatalf("attempt %d: submitted before retry deadline, history %v", attempt, attempts)
					}

					time.Sleep(time.Nanosecond)
					requireRetryCount(t, svc, batch.BatchNo, 1)
					if got := storedRetryDeadline(repo, id); !got.IsZero() {
						t.Fatalf("attempt %d: requeue left retry deadline %v", attempt, got)
					}
					requireBatchStatus(t, svc, batch.BatchNo, domain.BatchInProgress, testCounts{pending: 1})
				}

				requireBatchStatus(t, svc, batch.BatchNo, domain.BatchCompleted, testCounts{failed: 1})
				time.Sleep(5 * time.Second)
				requireRetryCount(t, svc, batch.BatchNo, 0)
				requireNoError(t, svc.ProcessBatch(ctx, batch.BatchNo))
				if !slices.Equal(attempts, []int{1, 2, 3}) {
					t.Fatalf("submit attempts = %v, want [1 2 3]", attempts)
				}
			})
		})
	}
}

func TestSuccessClearsRetryDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		repo := New()
		svc := usecase.NewService(repo, submitFunc(acceptSubmit))
		batch := createTestBatch(t, svc, "success-clears-deadline", testDocuments(1))
		id := batch.Documents[0].ID

		requireNoError(t, svc.ProcessDocument(ctx, id))
		requireNoError(t, svc.HandleCallback(ctx, domain.CallbackRequest{CallbackID: "failure", DocumentID: id, Status: domain.StatusFailed}))
		if deadline := storedRetryDeadline(repo, id); !deadline.After(time.Now()) {
			t.Fatalf("failed document has no future retry deadline: %v", deadline)
		}
		requireNoError(t, svc.HandleCallback(ctx, domain.CallbackRequest{CallbackID: "success", DocumentID: id, Status: domain.StatusSuccess}))
		if deadline := storedRetryDeadline(repo, id); !deadline.IsZero() {
			t.Fatalf("successful document retained retry deadline %v", deadline)
		}
		requireRetryCount(t, svc, batch.BatchNo, 0)
		requireBatchStatus(t, svc, batch.BatchNo, domain.BatchCompleted, testCounts{success: 1})
	})
}

func TestProcessDocumentClaimsOncePerAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const contenders = 16
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		submitErr := errors.New("principal rejected submission")
		gates := [...]chan struct{}{make(chan struct{}), make(chan struct{})}
		var calls atomic.Int32
		svc := newImmediateRetryService(New(), submitFunc(func(ctx context.Context, doc domain.Document) error {
			calls.Add(1)
			if doc.AttemptCount < 1 || doc.AttemptCount > len(gates) {
				return fmt.Errorf("unexpected attempt %d", doc.AttemptCount)
			}
			return waitForSubmitRelease(ctx, gates[doc.AttemptCount-1], submitErr)
		}))
		batch := createTestBatch(t, svc, "claims", testDocuments(1))
		docID := batch.Documents[0].ID

		for i, gate := range gates {
			start := make(chan struct{})
			results := make(chan error, contenders)
			for range contenders {
				go func() {
					<-start
					results <- svc.ProcessDocument(ctx, docID)
				}()
			}
			close(start)
			synctest.Wait()
			if got := calls.Load(); got != int32(i+1) {
				t.Fatalf("attempt %d: total submits while holding the claim = %d, want %d", i+1, got, i+1)
			}
			requireBatchStatus(t, svc, batch.BatchNo, domain.BatchInProgress, testCounts{processing: 1})
			close(gate)

			var submitFailures int
			for range contenders {
				switch err := <-results; {
				case err == nil:
				case err != submitErr && errors.Is(err, submitErr):
					submitFailures++
				default:
					t.Fatalf("attempt %d: unexpected process error %v", i+1, err)
				}
			}
			if got := calls.Load(); got != int32(i+1) || submitFailures != 1 {
				t.Fatalf("attempt %d: total submits = %d, returned submit failures = %d; want %d and 1", i+1, got, submitFailures, i+1)
			}
			requireBatchStatus(t, svc, batch.BatchNo, domain.BatchInProgress, testCounts{failed: 1})
			requireRetryCount(t, svc, batch.BatchNo, 1)
		}
	})
}

func TestHandleCallbackDeduplicatesConcurrentAndSequentialDeliveries(t *testing.T) {
	const parallel = 12
	ctx := context.Background()
	repo := New()
	svc := newImmediateRetryService(repo, submitFunc(acceptSubmit))
	batch := createTestBatch(t, svc, "duplicate-callbacks", testDocuments(1))
	cb := domain.CallbackRequest{
		CallbackID: "failed-event",
		DocumentID: batch.Documents[0].ID,
		Status:     domain.StatusFailed,
		Message:    "failed on the first attempt",
	}
	requireNoError(t, svc.ProcessBatch(ctx, batch.BatchNo))
	start := make(chan struct{})
	results := make(chan error, parallel)
	for range parallel {
		go func() {
			<-start
			results <- svc.HandleCallback(ctx, cb)
		}()
	}
	close(start)
	for range parallel {
		requireNoError(t, <-results)
	}
	requireBatchStatus(t, svc, batch.BatchNo, domain.BatchInProgress, testCounts{failed: 1})
	requireCallbackAudit(t, repo, cb)

	requireRetryCount(t, svc, batch.BatchNo, 1)
	requireNoError(t, svc.ProcessBatch(ctx, batch.BatchNo))
	for range 3 {
		requireNoError(t, svc.HandleCallback(ctx, cb))
	}
	requireBatchStatus(t, svc, batch.BatchNo, domain.BatchInProgress, testCounts{processing: 1})
	requireCallbackAudit(t, repo, cb)
}

func TestHandleCallbackSuccessRecoversFailureAndSurvivesLateFailure(t *testing.T) {
	ctx := context.Background()
	repo := New()
	svc := newImmediateRetryService(repo, submitFunc(acceptSubmit))
	batch := createTestBatch(t, svc, "transitions", testDocuments(1))
	docID := batch.Documents[0].ID
	failure := domain.CallbackRequest{CallbackID: "failure", DocumentID: docID, Status: domain.StatusFailed, Message: "failed"}
	success := domain.CallbackRequest{CallbackID: "success", DocumentID: docID, Status: domain.StatusSuccess}
	late := domain.CallbackRequest{CallbackID: "late-failure", DocumentID: docID, Status: domain.StatusFailed, Message: "late failure"}

	requireNoError(t, svc.ProcessBatch(ctx, batch.BatchNo))
	requireNoError(t, svc.HandleCallback(ctx, failure))
	requireBatchStatus(t, svc, batch.BatchNo, domain.BatchInProgress, testCounts{failed: 1})
	requireNoError(t, svc.HandleCallback(ctx, success))
	requireBatchStatus(t, svc, batch.BatchNo, domain.BatchCompleted, testCounts{success: 1})
	requireNoError(t, svc.HandleCallback(ctx, late))
	requireBatchStatus(t, svc, batch.BatchNo, domain.BatchCompleted, testCounts{success: 1})
	requireCallbackAudit(t, repo, failure, success, late)
}

func TestHandleCallbackSuccessWinsWhileSubmitIsRunning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		submitErr := errors.New("connection failed after acceptance")
		entered := make(chan struct{})
		release := make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()
		svc := newImmediateRetryService(New(), submitFunc(func(ctx context.Context, _ domain.Document) error {
			close(entered)
			return waitForSubmitRelease(ctx, release, submitErr)
		}))
		batch := createTestBatch(t, svc, "callback-during-submit", testDocuments(1))
		docID := batch.Documents[0].ID
		result := make(chan error, 1)
		go func() { result <- svc.ProcessDocument(ctx, docID) }()
		<-entered
		requireNoError(t, svc.HandleCallback(ctx, domain.CallbackRequest{CallbackID: "success", DocumentID: docID, Status: domain.StatusSuccess}))
		requireBatchStatus(t, svc, batch.BatchNo, domain.BatchCompleted, testCounts{success: 1})
		unblock()
		if err := <-result; err == submitErr || !errors.Is(err, submitErr) {
			t.Fatalf("process error = %v, want wrapped submit error", err)
		}
		requireBatchStatus(t, svc, batch.BatchNo, domain.BatchCompleted, testCounts{success: 1})
	})
}

func TestSubmitFailureCannotOverwriteNewAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		submitErr := errors.New("first submission connection dropped")
		first, second := make(chan struct{}), make(chan struct{})
		releaseFirst := sync.OnceFunc(func() { close(first) })
		releaseSecond := sync.OnceFunc(func() { close(second) })
		defer releaseFirst()
		defer releaseSecond()
		entered := make(chan int, 2)
		svc := newImmediateRetryService(New(), submitFunc(func(ctx context.Context, doc domain.Document) error {
			entered <- doc.AttemptCount
			switch doc.AttemptCount {
			case 1:
				return waitForSubmitRelease(ctx, first, submitErr)
			case 2:
				return waitForSubmitRelease(ctx, second, nil)
			default:
				return fmt.Errorf("unexpected attempt %d", doc.AttemptCount)
			}
		}))
		batch := createTestBatch(t, svc, "attempt-fence", testDocuments(1))
		docID := batch.Documents[0].ID
		firstResult, secondResult := make(chan error, 1), make(chan error, 1)
		go func() { firstResult <- svc.ProcessDocument(ctx, docID) }()
		if got := <-entered; got != 1 {
			t.Fatalf("first Submit attempt = %d, want 1", got)
		}
		requireNoError(t, svc.HandleCallback(ctx, domain.CallbackRequest{CallbackID: "first-failed", DocumentID: docID, Status: domain.StatusFailed}))
		requireRetryCount(t, svc, batch.BatchNo, 1)
		go func() { secondResult <- svc.ProcessDocument(ctx, docID) }()
		if got := <-entered; got != 2 {
			t.Fatalf("second Submit attempt = %d, want 2", got)
		}

		releaseFirst()
		if err := <-firstResult; !errors.Is(err, submitErr) {
			t.Fatalf("first ProcessDocument = %v, want %v", err, submitErr)
		}
		requireBatchStatus(t, svc, batch.BatchNo, domain.BatchInProgress, testCounts{processing: 1})
		releaseSecond()
		requireNoError(t, <-secondResult)
	})
}

func TestConcurrentBatchCallbackRetryAndStatus(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const docs = 9
		ctx := context.Background()
		start := make(chan struct{})
		unblock := sync.OnceFunc(func() { close(start) })
		defer unblock()
		entered := make(chan string, docs)
		input := testDocuments(docs)
		submitErr := errors.New("cannot reach principal")
		svc := newImmediateRetryService(New(), submitFunc(func(ctx context.Context, doc domain.Document) error {
			if doc.DocumentNo == input[0].DocumentNo {
				return submitErr
			}
			entered <- doc.ID
			return waitForSubmitRelease(ctx, start, nil)
		}))
		batch := createTestBatch(t, svc, "mixed", input)
		if err := svc.ProcessDocument(ctx, batch.Documents[0].ID); !errors.Is(err, submitErr) {
			t.Fatalf("prepare failed document: got %v, want %v", err, submitErr)
		}
		results := make(chan error, 4)
		go func() { results <- svc.ProcessBatch(ctx, batch.BatchNo) }()
		synctest.Wait()
		if got := len(entered); got != 3 {
			t.Fatalf("submits at the barrier = %d, want 3", got)
		}
		cb := domain.CallbackRequest{CallbackID: "mixed-success", DocumentID: <-entered, Status: domain.StatusSuccess}

		go func() {
			<-start
			results <- svc.HandleCallback(ctx, cb)
		}()
		go func() {
			<-start
			n, err := svc.RetryFailed(ctx, batch.BatchNo)
			if err == nil && n != 1 {
				err = fmt.Errorf("requeued %d documents, want 1", n)
			}
			results <- err
		}()
		go func() {
			<-start
			status, err := svc.GetBatchStatus(ctx, batch.BatchNo)
			if err == nil {
				if status == nil {
					err = errors.New("missing batch status")
				} else {
					p, r := status.Counts[domain.StatusPending], status.Counts[domain.StatusProcessing]
					s, f := status.Counts[domain.StatusSuccess], status.Counts[domain.StatusFailed]
					if status.BatchNo != batch.BatchNo || status.Total != docs || status.Done || status.Status != domain.BatchInProgress ||
						p < 0 || r < 0 || s < 0 || s > 1 || f < 0 || f > 1 || r+s < 3 || p+r+s+f != docs {
						err = fmt.Errorf("inconsistent concurrent snapshot: %+v", status)
					}
				}
			}
			results <- err
		}()

		synctest.Wait()
		unblock()
		for range 4 {
			requireNoError(t, <-results)
		}
		requireBatchStatus(t, svc, batch.BatchNo, domain.BatchInProgress, testCounts{pending: 1, processing: docs - 2, success: 1})
	})
}

func TestProcessBatchCancellationJoinsWorkersAndLeavesRecoverableDocuments(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const docs = 8
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		exit := make(chan struct{})
		unblock := sync.OnceFunc(func() { close(exit) })
		defer unblock()
		var started, exited atomic.Int32
		var recovering atomic.Bool
		svc := newImmediateRetryService(New(), submitFunc(func(ctx context.Context, _ domain.Document) error {
			if recovering.Load() {
				return nil
			}
			started.Add(1)
			<-ctx.Done()
			<-exit
			exited.Add(1)
			return ctx.Err()
		}))
		batch := createTestBatch(t, svc, "cancel", testDocuments(docs))
		result := make(chan error, 1)
		go func() { result <- svc.ProcessBatch(ctx, batch.BatchNo) }()
		synctest.Wait()
		if got := started.Load(); got != 3 {
			t.Fatalf("submits started before cancellation = %d, want 3", got)
		}
		cancel()
		synctest.Wait()
		select {
		case err := <-result:
			t.Fatalf("ProcessBatch returned %v before blocked submits were allowed to exit", err)
		default:
		}
		unblock()
		if err := <-result; !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled ProcessBatch returned %v, want context.Canceled", err)
		}
		if got := exited.Load(); got != 3 {
			t.Fatalf("ProcessBatch returned after %d of 3 submits exited", got)
		}
		if got := started.Load(); got != 3 {
			t.Fatalf("canceled batch started %d submits, want 3", got)
		}

		status, err := svc.GetBatchStatus(context.Background(), batch.BatchNo)
		requireNoError(t, err)
		if status == nil {
			t.Fatal("missing status after cancellation")
		}
		pending, failed := status.Counts[domain.StatusPending], status.Counts[domain.StatusFailed]
		if pending < docs-3 || pending+failed != docs || status.Counts[domain.StatusProcessing] != 0 || status.Counts[domain.StatusSuccess] != 0 || status.Done {
			t.Fatalf("unrecoverable status after cancellation: %+v", status)
		}
		requireRetryCount(t, svc, batch.BatchNo, failed)
		recovering.Store(true)
		requireNoError(t, svc.ProcessBatch(context.Background(), batch.BatchNo))
		requireBatchStatus(t, svc, batch.BatchNo, domain.BatchInProgress, testCounts{processing: docs})
	})
}

func TestProcessBatchDoesNotResubmitSuccessfulDocuments(t *testing.T) {
	ctx := context.Background()
	var calls atomic.Int32
	svc := newImmediateRetryService(New(), submitFunc(func(context.Context, domain.Document) error {
		calls.Add(1)
		return nil
	}))
	batch := createTestBatch(t, svc, "success", testDocuments(2))
	requireNoError(t, svc.ProcessBatch(ctx, batch.BatchNo))
	for _, doc := range batch.Documents {
		requireNoError(t, svc.HandleCallback(ctx, domain.CallbackRequest{CallbackID: doc.ID, DocumentID: doc.ID, Status: domain.StatusSuccess}))
	}
	requireNoError(t, svc.ProcessBatch(ctx, batch.BatchNo))
	if got := calls.Load(); got != 2 {
		t.Errorf("submit calls across both batch runs = %d, want 2", got)
	}
	requireBatchStatus(t, svc, batch.BatchNo, domain.BatchCompleted, testCounts{success: 2})
}

func TestProcessDocumentBoundsSubmitByDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const timeout = 30 * time.Second
		ctx := context.Background()
		deadlines := make(chan time.Time, 1)
		svc := newImmediateRetryService(New(), submitFunc(func(ctx context.Context, _ domain.Document) error {
			deadline, ok := ctx.Deadline()
			if !ok {
				return errors.New("Submit context has no deadline")
			}
			deadlines <- deadline
			<-ctx.Done()
			return ctx.Err()
		}))
		batch := createTestBatch(t, svc, "timeout", testDocuments(1))
		start := time.Now()
		err := svc.ProcessDocument(ctx, batch.Documents[0].ID)
		if err == context.DeadlineExceeded || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("process error = %v, want wrapped context.DeadlineExceeded", err)
		}
		if got, want := <-deadlines, start.Add(timeout); !got.Equal(want) {
			t.Errorf("Submit deadline = %v, want %v", got, want)
		}
		if got := time.Since(start); got != timeout {
			t.Errorf("virtual elapsed time = %v, want %v", got, timeout)
		}
		requireBatchStatus(t, svc, batch.BatchNo, domain.BatchInProgress, testCounts{failed: 1})
	})
}

func TestCreateBatchRejectsDuplicateAndOwnsPayload(t *testing.T) {
	ctx := context.Background()
	var sent domain.Document
	svc := newImmediateRetryService(New(), submitFunc(func(_ context.Context, doc domain.Document) error {
		sent = doc
		return nil
	}))
	input := []domain.Document{{DocumentNo: "original", Payload: []byte{0x00, 0xff, 0x01}}}
	batch := createTestBatch(t, svc, "unique", input)
	created := batch.Documents[0]
	if created.Status != domain.StatusPending || created.AttemptCount != 0 || !slices.Equal(created.Payload, input[0].Payload) {
		t.Fatalf("unexpected initial document: %+v", created)
	}
	input[0].Payload[0] = 0x42
	created.Payload[1] = 0x42
	if _, err := svc.CreateBatch(ctx, batch.BatchNo, testDocuments(2)); !errors.Is(err, domain.ErrBatchExists) {
		t.Fatalf("duplicate create returned %v, want ErrBatchExists", err)
	}
	requireBatchStatus(t, svc, batch.BatchNo, domain.BatchPending, testCounts{pending: 1})
	requireNoError(t, svc.ProcessDocument(ctx, created.ID))
	if sent.ID != created.ID || sent.DocumentNo != "original" || !slices.Equal(sent.Payload, []byte{0x00, 0xff, 0x01}) {
		t.Fatalf("Submit received %+v, want original document and unmodified payload", sent)
	}
}

func BenchmarkGetBatchStatus(b *testing.B) {
	ctx := context.Background()
	svc := newImmediateRetryService(New(), submitFunc(acceptSubmit))
	batch := createTestBatch(b, svc, "benchmark", testDocuments(1000))
	b.ReportAllocs()
	for b.Loop() {
		if _, err := svc.GetBatchStatus(ctx, batch.BatchNo); err != nil {
			b.Fatal(err)
		}
	}
}
