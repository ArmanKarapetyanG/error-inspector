package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
	"github.com/ArmanKarapetyanG/error-inspector/internal/jobs"
)

// CreateTask atomically creates a pending task and its request history entry.
// The record lock serializes creation with bulk actions and status changes.
func (r *Repository) CreateTask(ctx context.Context, task domain.AsyncTask) error {
	const insertTask = `
	INSERT INTO async_tasks (
		id,
		record_id,
		type,
		payload_expression,
		headers_expression,
		actor
	)
	VALUES (
		$1,
		$2,
		$3,
		$4,
		$5,
		$6
	);
`

	const insertRequest = `
	INSERT INTO dlq_history (
		kind,
		actor,
		action,
		record_id,
		service_name,
		topic_name,
		cause,
		task_id
	)
	SELECT
		'request',
		$2,
		$3,
		id,
		service_name,
		topic_name,
		error_details,
		$4
	FROM error_records
	WHERE id = $1;
`

	actor := displayText(task.Actor)
	err := pgx.BeginFunc(ctx, r.db, func(tx pgx.Tx) error {
		if err := r.lockRecord(ctx, tx, task.RecordID); err != nil {
			return err
		}

		if err := r.checkNoActiveTask(ctx, tx, task.RecordID); err != nil {
			return err
		}

		_, err := tx.Exec(ctx, insertTask,
			task.ID, task.RecordID, task.Type, task.Transformer.Payload, task.Transformer.Headers, actor,
		)
		if err != nil {
			return fmt.Errorf("insert task: %w", err)
		}
		if _, err = tx.Exec(ctx, insertRequest, task.RecordID, actor, task.Type, task.ID); err != nil {
			return fmt.Errorf("record task request: %w", err)
		}

		job := jobs.NewTask(task.ID, task.Type)
		if _, err = r.queue.InsertTx(ctx, tx, job.Args, job.InsertOpts); err != nil {
			return fmt.Errorf("enqueue task: %w", err)
		}

		return nil
	})

	return r.handleError(err)
}

// FailTask records the failed attempt and its audit entry in the same transaction.
func (r *Repository) FailTask(ctx context.Context, task domain.AsyncTask, message string) error {
	const query = `
	UPDATE async_tasks
	SET
		status = 'failed',
		last_error = $3,
		updated_at = now()
	WHERE id = $1
		AND attempts = $2
		AND status = 'in_progress';
`

	const insertFailure = `
	INSERT INTO dlq_history (
		kind,
		actor,
		action,
		record_id,
		service_name,
		topic_name,
		cause,
		from_status,
		to_status,
		successful,
		task_id,
		job_id,
		last_error
	)
	SELECT
		'action',
		$2,
		$3,
		id,
		service_name,
		topic_name,
		error_details,
		status,
		status,
		FALSE,
		$4,
		NULLIF($5, ''),
		$6
	FROM error_records
	WHERE id = $1;
`

	return pgx.BeginFunc(ctx, r.db, func(tx pgx.Tx) error {
		job, err := r.lockRunningTask(ctx, tx, task.ID, task.Attempts, task.RiverAttemptedAt)
		if err != nil {
			return err
		}
		if err = r.lockRecord(ctx, tx, task.RecordID); err != nil {
			return err
		}
		result, err := tx.Exec(ctx, query, task.ID, task.Attempts, displayText(message))
		if err != nil {
			return fmt.Errorf("fail task: %w", err)
		}
		if result.RowsAffected() == 0 {
			return fmt.Errorf("task %s is no longer on this attempt", task.ID)
		}

		_, err = tx.Exec(ctx, insertFailure, task.RecordID, displayText(task.Actor), task.Type,
			task.ID, task.BulkJobID, displayText(message))
		if err != nil {
			return fmt.Errorf("record failed action: %w", r.handleError(err))
		}
		// The rescuer must see the cancellation even if this worker dies before returning JobCancel.
		if _, err = r.queue.JobCancelTx(ctx, tx, job.ID); err != nil {
			return fmt.Errorf("cancel permanently failed River job: %w", err)
		}

		return nil
	})
}

// CompleteTask atomically completes the claim, changes the record status and
// appends action history when the record changes or a resend succeeds.
func (r *Repository) CompleteTask(ctx context.Context, task domain.AsyncTask, status domain.Status) error {
	const query = `
	UPDATE async_tasks
	SET
		status = 'done',
		updated_at = now(),
		last_error = ''
	WHERE id = $1
		AND record_id = $2
		AND type = $3
		AND status = 'in_progress'
		AND attempts = $4;
`

	if err := task.ValidateCompletion(status); err != nil {
		return err
	}

	err := pgx.BeginFunc(ctx, r.db, func(tx pgx.Tx) error {
		// Synchronize with River rescue before locking the business record.
		if _, err := r.lockRunningTask(ctx, tx, task.ID, task.Attempts, task.RiverAttemptedAt); err != nil {
			return err
		}
		if err := r.lockRecord(ctx, tx, task.RecordID); err != nil {
			return err
		}

		result, err := tx.Exec(ctx, query, task.ID, task.RecordID, task.Type, task.Attempts)
		if err != nil {
			return fmt.Errorf("complete task: %w", r.handleError(err))
		}

		if result.RowsAffected() == 0 {
			return fmt.Errorf("task %s is no longer on this attempt", task.ID)
		}

		_, err = r.updateRecordStatuses(ctx, tx, []string{task.RecordID}, status, recordAction{
			Actor:  task.Actor,
			Type:   domain.HistoryAction(task.Type),
			TaskID: task.ID,
			JobID:  task.BulkJobID,
		})

		return err
	})

	return r.handleError(err)
}

// FindTaskByID reads from the primary so polling observes committed task changes.
func (r *Repository) FindTaskByID(ctx context.Context, id string) (domain.AsyncTask, error) {
	return r.findTask(ctx, r.db, id)
}

func (r *Repository) findTask(ctx context.Context, db DB, id string) (domain.AsyncTask, error) {
	const query = `
	SELECT
		id,
		record_id,
		type,
		status,
		actor,
		coalesce(bulk_job_id, ''),
		payload_expression,
		headers_expression,
		created_at,
		updated_at,
		next_attempt_at,
		attempts,
		last_error
	FROM async_tasks
	WHERE id = $1;
`

	var task domain.AsyncTask
	err := db.QueryRow(ctx, query, id).Scan(
		&task.ID, &task.RecordID, &task.Type, &task.Status, &task.Actor, &task.BulkJobID,
		&task.Transformer.Payload, &task.Transformer.Headers,
		&task.CreatedAt, &task.UpdatedAt, &task.NextAttemptAt, &task.Attempts, &task.LastError,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.AsyncTask{}, &domain.TaskNotFoundError{ID: id}
	}
	if err != nil {
		return domain.AsyncTask{}, fmt.Errorf("select task: %w", r.handleError(err))
	}

	return task, nil
}

func (r *Repository) checkNoActiveTask(ctx context.Context, tx pgx.Tx, recordID string) error {
	const query = `
	SELECT id
	FROM async_tasks
	WHERE record_id = $1
		AND status IN ('pending', 'in_progress');
`

	var taskID string
	err := tx.QueryRow(ctx, query, recordID).Scan(&taskID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("find active task: %w", r.handleError(err))
	}

	return &domain.TaskConflictError{TaskID: taskID}
}
