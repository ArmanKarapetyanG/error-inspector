package app

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/apiframe/apierror"
	"github.com/riverqueue/river/riverdriver"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivertype"

	"github.com/ArmanKarapetyanG/error-inspector/internal/adapters/postgres"
	"github.com/ArmanKarapetyanG/error-inspector/internal/config"
	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
	"github.com/ArmanKarapetyanG/error-inspector/internal/platform/lifecycle"
	"github.com/ArmanKarapetyanG/error-inspector/internal/platform/logx"
)

// River UI calls JobCancelTx, JobRetryTx and JobDeleteTx inside its own transaction.
// Persist the inspector state in that same transaction, including multi-job requests.
type riverJobDriver struct {
	*riverpgxv5.Driver
	repository *postgres.Repository
}

type riverJobTx struct {
	riverdriver.ExecutorTx
	tx         pgx.Tx
	repository *postgres.Repository
}

func (d *riverJobDriver) UnwrapExecutor(tx pgx.Tx) riverdriver.ExecutorTx {
	return &riverJobTx{ExecutorTx: d.Driver.UnwrapExecutor(tx), tx: tx, repository: d.repository}
}

func (d *riverJobDriver) UnwrapTx(exec riverdriver.ExecutorTx) pgx.Tx {
	if wrapped, ok := exec.(*riverJobTx); ok {
		return wrapped.tx
	}

	return d.Driver.UnwrapTx(exec)
}

func (t *riverJobTx) JobCancel(ctx context.Context, params *riverdriver.JobCancelParams) (*rivertype.JobRow, error) {
	job, err := t.ExecutorTx.JobCancel(ctx, params)
	return t.sync(ctx, job, err, "cancel")
}

func (t *riverJobTx) JobRetry(ctx context.Context, params *riverdriver.JobRetryParams) (*rivertype.JobRow, error) {
	job, err := t.ExecutorTx.JobRetry(ctx, params)
	return t.sync(ctx, job, err, "retry")
}

func (t *riverJobTx) JobDelete(ctx context.Context, params *riverdriver.JobDeleteParams) (*rivertype.JobRow, error) {
	job, err := t.ExecutorTx.JobDelete(ctx, params)
	return t.sync(ctx, job, err, "delete")
}

func (t *riverJobTx) sync(
	ctx context.Context, job *rivertype.JobRow, err error, action string,
) (*rivertype.JobRow, error) {
	if err != nil {
		return nil, err
	}
	if err = t.repository.SyncRiverJobTx(ctx, t.tx, job, action); err != nil {
		if conflict, ok := errors.AsType[*domain.TaskConflictError](err); ok {
			return nil, &apierror.APIError{
				StatusCode: http.StatusConflict, Message: conflict.Error(), InternalError: err,
			}
		}

		return nil, err
	}

	return job, nil
}

// River maintenance can rescue or discard jobs while no inspector process is running.
func riverReconciler(repo *postgres.Repository, cfg config.WorkerConfig, logger *logx.Logger) lifecycle.Component {
	return lifecycle.Component{Name: "river_reconciler", Run: func(ctx context.Context) error {
		ticker := time.NewTicker(cfg.BulkDeliveryCheckInterval)
		defer ticker.Stop()
		for {
			batchCtx, cancel := context.WithTimeout(ctx, cfg.RepositoryTimeout)
			err := repo.ReconcileRiver(batchCtx, cfg.BulkBatchSize)
			cancel()
			if err != nil && ctx.Err() == nil {
				logger.ErrorCtx(ctx, "reconcile River jobs", logx.Error(err))
			}
			select {
			case <-ctx.Done():
				return nil
			case <-ticker.C:
			}
		}
	}}
}
