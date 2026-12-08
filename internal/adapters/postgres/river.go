package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river/rivertype"

	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
	"github.com/ArmanKarapetyanG/error-inspector/internal/jobs"
)

const riverDelete = "delete"

type riverJob struct {
	rivertype.JobRow
	cancelRequested bool
}

// ClaimTask verifies the River lease before exposing the action to the worker.
// The same row lock fences completion against rescue, cancellation, and a newer attempt.
func (r *Repository) ClaimTask(
	ctx context.Context, id string, attempt int, attemptedAt *time.Time,
) (domain.AsyncTask, error) {
	var task domain.AsyncTask
	err := pgx.BeginFunc(ctx, r.db, func(tx pgx.Tx) error {
		job, err := r.lockRunningTask(ctx, tx, id, attempt, attemptedAt)
		if err != nil {
			return err
		}
		task, err = r.syncTask(ctx, tx, id, job, "")
		task.RiverAttemptedAt = job.AttemptedAt

		return err
	})

	return task, err
}

func (r *Repository) lockRunningTask(
	ctx context.Context, tx pgx.Tx, id string, attempt int, attemptedAt *time.Time,
) (*riverJob, error) {
	job, err := r.lockRiverJob(ctx, tx, (jobs.Task{}).Kind(), id)
	if err != nil {
		return nil, err
	}
	sameStart := job.AttemptedAt == attemptedAt
	if job.AttemptedAt != nil && attemptedAt != nil {
		sameStart = job.AttemptedAt.Equal(*attemptedAt)
	}
	if job.State != rivertype.JobStateRunning || job.Attempt != attempt || !sameStart {
		return nil, fmt.Errorf("task %s is no longer on attempt %d", id, attempt)
	}

	return &job, nil
}

func (r *Repository) lockRiverJob(ctx context.Context, tx pgx.Tx, kind, id string) (riverJob, error) {
	// A reopened bulk request can have older, finalized checker jobs.
	const query = `
	SELECT
		id,
		state,
		attempt,
		attempted_at,
		scheduled_at,
		metadata ? 'cancel_attempted_at'
	FROM river_job
	WHERE kind = $1
		AND args ->> 'id' = $2
	ORDER BY id DESC
	LIMIT 1
	FOR UPDATE;
`
	var job riverJob
	err := tx.QueryRow(ctx, query, kind, id).Scan(
		&job.ID, &job.State, &job.Attempt, &job.AttemptedAt, &job.ScheduledAt, &job.cancelRequested,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return job, nil
	}
	if err != nil {
		return job, fmt.Errorf("lock River job: %w", err)
	}

	return job, nil
}

// SyncRiverJobTx runs in the River UI mutation transaction. The caller already
// holds the queue row lock. A running job is cancelled when its worker stops.
func (r *Repository) SyncRiverJobTx(ctx context.Context, tx pgx.Tx, job *rivertype.JobRow, action string) error {
	if job.Kind != (jobs.Task{}).Kind() && job.Kind != (jobs.Bulk{}).Kind() {
		return nil
	}
	if action == riverDelete && job.FinalizedAt != nil || action != riverDelete && job.State == rivertype.JobStateRunning {
		return nil
	}

	var args jobs.Task
	if err := json.Unmarshal(job.EncodedArgs, &args); err != nil {
		return fmt.Errorf("decode River job reference: %w", err)
	}
	if job.Kind == (jobs.Bulk{}).Kind() {
		return r.syncBulk(ctx, tx, args.ID, job, action)
	}
	_, err := r.syncTask(ctx, tx, args.ID, &riverJob{JobRow: *job}, action)
	if _, missing := errors.AsType[*domain.TaskNotFoundError](err); missing {
		return nil
	}

	return err
}

// riverStatus translates queue transitions into progress for requests. A worker
// commits its business result before River can mark a job completed.
func riverStatus(job *rivertype.JobRow, action string) (domain.TaskStatus, string) {
	if action == riverDelete || job.ID == 0 {
		return domain.TaskStatusFailed, "job deleted"
	}
	switch job.State {
	case rivertype.JobStateCancelled:
		return domain.TaskStatusFailed, "job cancelled"
	case rivertype.JobStateDiscarded:
		return domain.TaskStatusFailed, "retry limit reached"
	case rivertype.JobStateRunning:
		return domain.TaskStatusInProgress, ""
	case rivertype.JobStateRetryable:
		return domain.TaskStatusPending, "temporary failure; retry scheduled"
	case rivertype.JobStateAvailable, rivertype.JobStateScheduled, rivertype.JobStatePending:
		return domain.TaskStatusPending, ""
	case rivertype.JobStateCompleted:
		return "", ""
	}

	return "", ""
}

func (r *Repository) syncTask(
	ctx context.Context, tx pgx.Tx, id string, job *riverJob, action string,
) (domain.AsyncTask, error) {
	task, err := r.findTask(ctx, tx, id)
	if err != nil {
		return domain.AsyncTask{}, err
	}
	status, reason := riverStatus(&job.JobRow, action)
	if task.Status == domain.TaskStatusDone || status == "" {
		return task, nil
	}
	reopen := task.Status == domain.TaskStatusFailed
	// An external retry can be running before the poller sees it available. Its
	// lease started after the failure; historical counters may predate a soft stop.
	runningRetry := job.AttemptedAt != nil && job.AttemptedAt.After(task.UpdatedAt) && !job.cancelRequested
	if reopen && (status == domain.TaskStatusFailed || job.State == rivertype.JobStateRetryable ||
		(status == domain.TaskStatusInProgress && !runningRetry)) {
		return task, nil
	}
	if reopen {
		if err = r.lockTaskRetry(ctx, tx, task); err != nil {
			return task, err
		}
	}
	attempt := max(task.Attempts, job.Attempt)
	if job.State == rivertype.JobStateRunning {
		attempt = job.Attempt
	}
	scheduled := task.NextAttemptAt
	if status != domain.TaskStatusFailed {
		scheduled = job.ScheduledAt
	}
	if task.Status == status && task.LastError == reason && task.Attempts == attempt &&
		task.NextAttemptAt.Equal(scheduled) {
		return task, nil
	}

	const query = `
	UPDATE async_tasks
	SET
		status = $2,
		last_error = $3,
		attempts = $4,
		next_attempt_at = $5,
		updated_at = now()
	WHERE id = $1
	RETURNING updated_at;
`
	err = tx.QueryRow(ctx, query, id, status, reason, attempt, scheduled).Scan(&task.UpdatedAt)
	if err != nil {
		return task, fmt.Errorf("update task progress: %w", err)
	}
	task.Status, task.LastError, task.Attempts, task.NextAttemptAt = status, reason, attempt, scheduled
	if reopen && task.BulkJobID != "" {
		err = r.reopenBulkForDelivery(ctx, tx, task.BulkJobID)
	}

	return task, err
}

// Use the bulk scanner's lock order. A checker may be about to mark this parent
// failed, and a different action may have claimed the same record.
func (r *Repository) lockTaskRetry(ctx context.Context, tx pgx.Tx, task domain.AsyncTask) error {
	const lockParent = `
	SELECT id
	FROM bulk_jobs
	WHERE id = $1
	FOR UPDATE;
`
	if task.BulkJobID != "" {
		if _, err := tx.Exec(ctx, lockParent, task.BulkJobID); err != nil {
			return fmt.Errorf("lock parent before delivery retry: %w", err)
		}
	}
	if err := r.lockRecord(ctx, tx, task.RecordID); err != nil {
		return err
	}

	return r.checkNoActiveTask(ctx, tx, task.RecordID)
}

func (r *Repository) reopenBulkForDelivery(ctx context.Context, tx pgx.Tx, id string) error {
	const query = `
	UPDATE bulk_jobs
	SET
		status = 'in_progress',
		last_error = '',
		updated_at = now()
	WHERE id = $1
		AND scan_complete
		AND status = 'failed'
		AND last_error = 'some resend tasks failed';
`
	result, err := tx.Exec(ctx, query, id)
	if err != nil {
		return fmt.Errorf("reopen bulk deliveries: %w", err)
	}
	if result.RowsAffected() == 0 {
		return nil
	}
	_, err = r.queue.InsertTx(ctx, tx, jobs.Bulk{ID: id}, nil)

	return err
}

func (r *Repository) syncBulk(ctx context.Context, tx pgx.Tx, id string, job *rivertype.JobRow, action string) error {
	const parent = `
	SELECT
		status,
		last_error
	FROM bulk_jobs
	WHERE id = $1
	FOR UPDATE;
`
	bulk := domain.BulkJob{ID: id}
	err := tx.QueryRow(ctx, parent, id).Scan(&bulk.Status, &bulk.LastError)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("lock bulk request: %w", err)
	}

	return r.applyBulkTransition(ctx, tx, &bulk, job, action)
}

// The caller holds the parent row lock. It also passes the queue row it observed
// because a manual retry on an old checker must leave a newer checker in control.
func (r *Repository) applyBulkTransition(
	ctx context.Context, tx pgx.Tx, bulk *domain.BulkJob, job *rivertype.JobRow, action string,
) error {
	status, reason := riverStatus(job, action)
	if action == "repair" && job.State == rivertype.JobStateCompleted {
		// Deleting the newest checker can expose an older, completed checker.
		status, reason = domain.TaskStatusFailed, "job deleted"
	}
	switch status {
	case domain.TaskStatusFailed:
		if bulk.Status.Terminal() {
			return nil
		}
	case domain.TaskStatusInProgress, domain.TaskStatusPending:
		if bulk.Status != domain.TaskStatusFailed {
			return nil
		}
		// Only an explicit operator retry reopens a business failure.
		if action != "retry" && bulk.LastError != "job cancelled" && bulk.LastError != "retry limit reached" {
			return nil
		}
		status = domain.TaskStatusPending
	case "", domain.TaskStatusDone:
		return nil
	}

	const update = `
	UPDATE bulk_jobs
	SET
		status = $2,
		last_error = $3,
		updated_at = now()
	WHERE id = $1
		AND NOT EXISTS (
			SELECT 1
			FROM river_job
			WHERE kind = 'inspector_bulk'
				AND args ->> 'id' = $1
				AND id > $4
		)
	RETURNING updated_at;
`
	err := tx.QueryRow(ctx, update, bulk.ID, status, reason, job.ID).Scan(&bulk.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("update bulk request: %w", err)
	}
	bulk.Status, bulk.LastError = status, reason

	return nil
}
