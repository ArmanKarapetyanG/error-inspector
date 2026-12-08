package workers

import (
	"context"
	"time"

	"github.com/riverqueue/river"

	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
	"github.com/ArmanKarapetyanG/error-inspector/internal/jobs"
)

type bulkRepository interface {
	ProcessBulkBatch(context.Context, string, int) (domain.BulkJob, error)
}

type bulkWorker struct {
	river.WorkerDefaults[jobs.Bulk]
	repository            bulkRepository
	batchSize             int
	retryDelay            time.Duration
	deliveryCheckInterval time.Duration
}

func (w *bulkWorker) Work(ctx context.Context, job *river.Job[jobs.Bulk]) error {
	progress, err := w.repository.ProcessBulkBatch(ctx, job.Args.ID, w.batchSize)
	if err != nil {
		return err
	}
	if progress.Status.Terminal() {
		return nil
	}
	if progress.ScanComplete {
		return river.JobSnooze(w.deliveryCheckInterval)
	}

	return river.JobSnooze(0)
}

func (w *bulkWorker) NextRetry(*river.Job[jobs.Bulk]) time.Time { return time.Now().Add(w.retryDelay) }
