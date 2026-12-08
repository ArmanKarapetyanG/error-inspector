package postgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
	"github.com/ArmanKarapetyanG/error-inspector/internal/jobs"
)

type taskTally struct {
	Status domain.TaskStatus `db:"delivery_status"`
	Count  int64             `db:"delivery_count"`
}

type bulkCursor struct {
	Topic     string `db:"cursor_topic"`
	Partition int    `db:"cursor_partition"`
	Offset    int64  `db:"cursor_offset"`
}

type pgBulkJob struct {
	domain.BulkJob
	bulkCursor
	StoredFilter      []byte `db:"stored_filter"`
	PayloadExpression string `db:"payload_expression"`
	HeadersExpression string `db:"headers_expression"`
}

// CreateBulkJob captures the scan boundaries and records the request atomically.
func (r *Repository) CreateBulkJob(ctx context.Context, job domain.BulkJob) error {
	const insertJob = `
	INSERT INTO bulk_jobs (
		id,
		type,
		filter,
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

	// Later records can have older timestamps, so each partition has its own upper offset.
	const captureBoundaries = `
	INSERT INTO bulk_job_boundaries (
		bulk_job_id,
		dlq_topic,
		partition,
		max_offset
	)
	SELECT
		$1,
		dlq_topic,
		partition,
		max(offset_num)
	FROM error_records
	GROUP BY
		dlq_topic,
		partition;
`

	const insertRequest = `
	INSERT INTO dlq_history (
		kind,
		actor,
		action,
		job_id
	)
	VALUES (
		'request',
		$1,
		$2,
		$3
	);
`

	filter, encodeErr := job.Filter.ToStore()
	if encodeErr != nil {
		return encodeErr
	}
	actor := displayText(job.Actor)

	return pgx.BeginFunc(ctx, r.db, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, insertJob,
			job.ID, job.Type, filter, job.Transformer.Payload, job.Transformer.Headers, actor)
		if err != nil {
			return fmt.Errorf("insert bulk job: %w", r.handleError(err))
		}
		if _, err = tx.Exec(ctx, captureBoundaries, job.ID); err != nil {
			return fmt.Errorf("capture bulk boundaries: %w", r.handleError(err))
		}
		if _, err = tx.Exec(ctx, insertRequest, actor, job.Type, job.ID); err != nil {
			return fmt.Errorf("record bulk request: %w", r.handleError(err))
		}

		if _, err = r.queue.InsertTx(ctx, tx, jobs.Bulk{ID: job.ID}, nil); err != nil {
			return fmt.Errorf("enqueue river jobs: %w", err)
		}

		return nil
	})
}

// FindBulkJobByID reads scan progress and resend outcomes from one database snapshot.
func (r *Repository) FindBulkJobByID(ctx context.Context, id string) (domain.BulkJob, error) {
	const query = `
	SELECT
		job.id,
		job.actor,
		job.type,
		job.status,
		job.filter AS stored_filter,
		job.payload_expression,
		job.headers_expression,
		job.matched_count,
		job.scheduled_count,
		job.processed_count,
		job.failed_count,
		job.skipped_count,
		job.pending_count,
		job.scan_complete,
		job.last_error,
		job.created_at,
		job.updated_at,
		coalesce(task.status, '') AS delivery_status,
		count(task.status) AS delivery_count
	FROM bulk_jobs AS job
		LEFT JOIN async_tasks AS task
			ON task.bulk_job_id = job.id
	WHERE job.id = $1
	GROUP BY
		job.id,
		task.status;
`

	type deliveryRow struct {
		pgBulkJob
		taskTally
	}
	rows, err := collectRows(ctx, r.db, pgx.RowToStructByNameLax[deliveryRow], query, id)
	if err != nil {
		return domain.BulkJob{}, fmt.Errorf("find bulk job: %w", r.handleError(err))
	}
	if len(rows) == 0 {
		return domain.BulkJob{}, &domain.BulkJobNotFoundError{ID: id}
	}
	job, err := toBulkJob(rows[0].pgBulkJob)
	if err != nil {
		return domain.BulkJob{}, err
	}
	if job.Type != domain.TaskTypeResend {
		return job, nil
	}
	counts := make(map[domain.TaskStatus]int64, len(rows))
	for _, row := range rows {
		counts[row.Status] = row.Count
	}
	job.ReconcileDeliveries(counts)

	return job, nil
}

// ProcessBulkBatch commits one job's record changes, task inserts, audit entries,
// counters, and cursor together. A failed transaction leaves the batch retryable.
func (r *Repository) ProcessBulkBatch(ctx context.Context, id string, limit int) (domain.BulkJob, error) {
	var job domain.BulkJob
	err := pgx.BeginFunc(ctx, r.db, func(tx pgx.Tx) error {
		// Take the locks in the same order as the River UI.
		checker, err := r.lockRiverJob(ctx, tx, (jobs.Bulk{}).Kind(), id)
		if err != nil {
			return err
		}
		var cursor bulkCursor
		job, cursor, err = r.lockBulkJob(ctx, tx, id)
		if err != nil {
			return err
		}
		// A worker can pick up an external retry before the next reconciliation pass.
		if err = r.applyBulkTransition(ctx, tx, &job, &checker.JobRow, "repair"); err != nil {
			return err
		}
		if job.Status.Terminal() {
			return nil
		}

		job.LastError = ""
		if !job.ScanComplete {
			if err = r.applyBulkBatch(ctx, tx, &job, &cursor, limit); err != nil {
				return err
			}
		}
		if job.ScanComplete && job.Type == domain.TaskTypeResend {
			if err = r.refreshBulkDelivery(ctx, tx, &job); err != nil {
				return err
			}
		}

		return r.saveBulkProgress(ctx, tx, job, cursor)
	})
	if err != nil {
		return domain.BulkJob{}, r.handleError(err)
	}

	return job, nil
}

func (r *Repository) lockBulkJob(ctx context.Context, tx pgx.Tx, id string) (domain.BulkJob, bulkCursor, error) {
	const query = `
	SELECT
		id,
		actor,
		type,
		status,
		filter AS stored_filter,
		payload_expression,
		headers_expression,
		matched_count,
		scheduled_count,
		processed_count,
		failed_count,
		skipped_count,
		pending_count,
		scan_complete,
		last_error,
		created_at,
		updated_at,
		cursor_topic,
		cursor_partition,
		cursor_offset
	FROM bulk_jobs
	WHERE id = $1
	FOR UPDATE;
`
	rows, err := tx.Query(ctx, query, id)
	if err != nil {
		return domain.BulkJob{}, bulkCursor{}, fmt.Errorf("load bulk job: %w", err)
	}
	row, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByNameLax[pgBulkJob])
	if err != nil {
		return domain.BulkJob{}, bulkCursor{}, fmt.Errorf("load bulk job: %w", err)
	}

	job, err := toBulkJob(row)

	return job, row.bulkCursor, err
}

func (r *Repository) refreshBulkDelivery(ctx context.Context, tx pgx.Tx, job *domain.BulkJob) error {
	const query = `
	SELECT
		status AS delivery_status,
		count(*) AS delivery_count
	FROM async_tasks
	WHERE bulk_job_id = $1
	GROUP BY status;
`
	rows, err := collectRows(ctx, tx, pgx.RowToStructByName[taskTally], query, job.ID)
	if err != nil {
		return fmt.Errorf("count bulk deliveries: %w", r.handleError(err))
	}
	counts := make(map[domain.TaskStatus]int64, len(rows))
	for _, row := range rows {
		counts[row.Status] = row.Count
	}
	job.ReconcileDeliveries(counts)

	return nil
}

func (r *Repository) saveBulkProgress(ctx context.Context, tx pgx.Tx, job domain.BulkJob, cursor bulkCursor) error {
	const query = `
	UPDATE bulk_jobs
	SET
		status = $2,
		matched_count = $3,
		scheduled_count = $4,
		processed_count = $5,
		failed_count = $6,
		skipped_count = $7,
		pending_count = $8,
		scan_complete = $9,
		last_error = $10,
		cursor_topic = $11,
		cursor_partition = $12,
		cursor_offset = $13,
		updated_at = now()
	WHERE id = $1;
`
	_, err := tx.Exec(ctx, query,
		job.ID, job.Status, job.MatchedCount, job.ScheduledCount, job.ProcessedCount,
		job.FailedCount, job.SkippedCount, job.PendingCount, job.ScanComplete, job.LastError,
		cursor.Topic, cursor.Partition, cursor.Offset,
	)
	if err != nil {
		return fmt.Errorf("save bulk progress: %w", r.handleError(err))
	}

	return nil
}

func toBulkJob(row pgBulkJob) (domain.BulkJob, error) {
	job := row.BulkJob
	filter, err := domain.RecordFilterFromStore(row.StoredFilter)
	job.Filter = filter
	job.Transformer = domain.Transformer{Payload: row.PayloadExpression, Headers: row.HeadersExpression}

	return job, err
}
