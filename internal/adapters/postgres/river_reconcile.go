package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
	"github.com/ArmanKarapetyanG/error-inspector/internal/jobs"
)

// ReconcileRiver repairs queue changes made outside the UI and worker transactions,
// including River's rescuer and external deletions. A pass visits at most limit
// mismatches in each set; retained completed business records are never candidates.
func (r *Repository) ReconcileRiver(ctx context.Context, limit int) error {
	const activeTasks = `
	SELECT task.id
	FROM async_tasks AS task
	LEFT JOIN river_job AS job
		ON job.kind = 'inspector_task' AND job.args ->> 'id' = task.id
	WHERE task.status IN ('pending', 'in_progress')
		AND (
			job.id IS NULL
			OR job.state IN ('cancelled', 'discarded')
			OR (job.state = 'running' AND (task.status <> 'in_progress' OR task.attempts <> job.attempt))
			OR (job.state IN ('available', 'scheduled', 'retryable', 'pending') AND (
				task.status <> 'pending'
				OR (job.state <> 'available' AND task.next_attempt_at <> job.scheduled_at)
				OR (job.state = 'retryable') <> (task.last_error <> '')
			))
		)
	ORDER BY task.id
	LIMIT $1;
`
	const activeBulk = `
	SELECT bulk.id
	FROM bulk_jobs AS bulk
	LEFT JOIN LATERAL (
		SELECT state
		FROM river_job
		WHERE kind = 'inspector_bulk' AND args ->> 'id' = bulk.id
		ORDER BY id DESC
		LIMIT 1
	) AS job ON true
	WHERE bulk.status IN ('pending', 'in_progress')
		AND (job.state IS NULL OR job.state IN ('cancelled', 'discarded', 'completed'))
	ORDER BY bulk.id
	LIMIT $1;
`

	const retriedTasks = `
	SELECT task.id
	FROM river_job AS job
	JOIN async_tasks AS task ON task.id = job.args ->> 'id'
	WHERE job.kind = 'inspector_task'
		AND task.status = 'failed'
		AND job.state IN ('available', 'scheduled', 'pending', 'running')
		AND (
			job.state <> 'running'
			OR (job.attempted_at > task.updated_at AND NOT job.metadata ? 'cancel_attempted_at')
		)
	ORDER BY job.id
	LIMIT $1;
`
	const retriedBulk = `
	SELECT bulk.id
	FROM river_job AS job
	JOIN bulk_jobs AS bulk ON bulk.id = job.args ->> 'id'
	WHERE job.kind = 'inspector_bulk'
		AND job.state IN ('available', 'scheduled', 'pending', 'running')
		AND bulk.status = 'failed'
		AND bulk.last_error IN ('job cancelled', 'retry limit reached')
		AND NOT EXISTS (
			SELECT 1
			FROM river_job AS newer
			WHERE newer.kind = job.kind
				AND newer.args ->> 'id' = bulk.id
				AND newer.id > job.id
		)
	ORDER BY job.id
	LIMIT $1;
`
	for _, candidates := range []struct{ kind, query string }{
		{(jobs.Task{}).Kind(), activeTasks},
		{(jobs.Bulk{}).Kind(), activeBulk},
		{(jobs.Task{}).Kind(), retriedTasks},
		{(jobs.Bulk{}).Kind(), retriedBulk},
	} {
		ids, err := collectRows(ctx, r.db, pgx.RowTo[string], candidates.query, limit)
		if err != nil {
			return fmt.Errorf("find mismatched River jobs: %w", err)
		}
		for _, id := range ids {
			if err = r.repairRiverJob(ctx, candidates.kind, id); err != nil {
				return err
			}
		}
	}

	return nil
}

func (r *Repository) repairRiverJob(ctx context.Context, kind, id string) error {
	const lockTimeout = `
	SET LOCAL lock_timeout = '1ms';
`
	err := pgx.BeginFunc(ctx, r.db, func(tx pgx.Tx) error {
		// In the background poller, skip busy queue or business rows. A caller running
		// inside its own transaction retains its chosen lock timeout across savepoints.
		if _, nested := r.db.(pgx.Tx); !nested {
			if _, err := tx.Exec(ctx, lockTimeout); err != nil {
				return err
			}
		}
		// Re-read the actual queue state under lock: a different process may have
		// claimed the job or completed reconciliation after the candidate scan.
		job, err := r.lockRiverJob(ctx, tx, kind, id)
		if err != nil {
			return err
		}
		if kind == (jobs.Bulk{}).Kind() {
			return r.syncBulk(ctx, tx, id, &job.JobRow, "repair")
		}

		_, err = r.syncTask(ctx, tx, id, &job, "repair")
		if _, conflict := errors.AsType[*domain.TaskConflictError](err); conflict && job.ID != 0 {
			// An external retry bypassed the UI's atomic conflict check. Leave the
			// current operator action in control and cancel the superseded queue job.
			_, err = r.queue.JobCancelTx(ctx, tx, job.ID)
		}

		return err
	})
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.Code == pgerrcode.LockNotAvailable {
		return nil
	}

	return err
}
