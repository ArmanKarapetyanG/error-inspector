package postgres

import (
	"context"
	"fmt"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"github.com/samber/lo"

	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
	"github.com/ArmanKarapetyanG/error-inspector/internal/jobs"
)

type pgBulkRecord struct {
	ID        string `db:"id"`
	DLQTopic  string `db:"dlq_topic"`
	Partition int    `db:"partition"`
	Offset    int64  `db:"offset_num"`
}

func (r *Repository) applyBulkBatch(
	ctx context.Context,
	tx pgx.Tx,
	job *domain.BulkJob,
	cursor *bulkCursor,
	limit int,
) error {
	records, err := r.findBulkRecordsForUpdate(ctx, tx, job, *cursor, limit)
	if err != nil {
		return err
	}

	eligible, err := r.eligibleBulkRecordIDs(ctx, tx, records)
	if err != nil {
		return err
	}

	changed, err := r.applyBulkAction(ctx, tx, *job, eligible)
	if err != nil {
		return err
	}

	job.RecordBatch(len(records), changed, len(records) < limit)
	if len(records) > 0 {
		last := records[len(records)-1]
		cursor.Topic = last.DLQTopic
		cursor.Partition = last.Partition
		cursor.Offset = last.Offset
	}

	return nil
}

func (r *Repository) findBulkRecordsForUpdate(
	ctx context.Context,
	tx pgx.Tx,
	job *domain.BulkJob,
	cursor bulkCursor,
	limit int,
) ([]pgBulkRecord, error) {
	// A skipped lock would let the persisted cursor advance past that record.
	query := sq.Select(
		"record.id",
		"record.dlq_topic",
		"record.partition",
		"record.offset_num",
	).
		From("error_records AS record").
		Join(`
		bulk_job_boundaries AS boundary
			ON boundary.dlq_topic = record.dlq_topic
			AND boundary.partition = record.partition
			AND record.offset_num <= boundary.max_offset
`).
		Where("boundary.bulk_job_id = ?", job.ID).
		Where(
			"(record.dlq_topic, record.partition, record.offset_num) > (?, ?, ?)",
			cursor.Topic,
			cursor.Partition,
			cursor.Offset,
		).
		Where(recordConditions(job.Filter)).
		OrderBy(
			"record.dlq_topic",
			"record.partition",
			"record.offset_num",
		).
		Suffix("LIMIT ?", limit).
		Suffix("FOR UPDATE OF record")
	records, err := collectSelect(ctx, tx, pgx.RowToStructByName[pgBulkRecord], query)
	if err != nil {
		return nil, fmt.Errorf("select bulk records: %w", r.handleError(err))
	}

	return records, nil
}

// eligibleBulkRecordIDs reads tasks after acquiring the record locks, so it sees
// actions committed while the batch was waiting for a lock.
func (r *Repository) eligibleBulkRecordIDs(
	ctx context.Context,
	tx pgx.Tx,
	records []pgBulkRecord,
) ([]string, error) {
	const query = `
	SELECT candidate.id
	FROM unnest($1::text[]) WITH ORDINALITY AS candidate(id, position)
	WHERE NOT EXISTS (
		SELECT 1
		FROM async_tasks
		WHERE record_id = candidate.id
			AND status IN ('pending', 'in_progress')
	)
	ORDER BY candidate.position;
`

	if len(records) == 0 {
		return nil, nil
	}
	ids := lo.Map(records, func(record pgBulkRecord, _ int) string { return record.ID })
	eligible, err := collectRows(ctx, tx, pgx.RowTo[string], query, ids)
	if err != nil {
		return nil, fmt.Errorf("find eligible records: %w", r.handleError(err))
	}

	return eligible, nil
}

func (r *Repository) applyBulkAction(ctx context.Context, tx pgx.Tx, job domain.BulkJob, ids []string) (int64, error) {
	if len(ids) == 0 {
		return 0, nil
	}

	switch job.Type {
	case domain.TaskTypeResend:
		return r.enqueueBulkResends(ctx, tx, job, ids)
	case domain.TaskTypeProcessOK:
		return r.updateRecordStatuses(ctx, tx, ids, domain.StatusProcessed, recordAction{
			Actor: job.Actor,
			Type:  domain.HistoryActionProcessOK,
			JobID: job.ID,
		})
	default:
		return 0, &domain.ValidationError{Message: "unsupported bulk action"}
	}
}

func (r *Repository) enqueueBulkResends(
	ctx context.Context, tx pgx.Tx, job domain.BulkJob, ids []string,
) (int64, error) {
	const query = `
	INSERT INTO async_tasks (
		id,
		record_id,
		type,
		bulk_job_id,
		payload_expression,
		headers_expression,
		actor
	)
	SELECT
		task_id,
		record_id,
		'resend',
		$3,
		$4,
		$5,
		$6
	FROM unnest($1::text[], $2::text[]) AS batch(task_id, record_id);
`

	taskIDs := make([]string, len(ids))
	batch := make([]river.InsertManyParams, len(ids))
	for i := range ids {
		id, err := uuid.NewRandom()
		if err != nil {
			return 0, fmt.Errorf("generate bulk task id: %w", err)
		}
		taskIDs[i] = id.String()
		batch[i] = jobs.NewTask(taskIDs[i], domain.TaskTypeResend)
	}

	result, err := tx.Exec(
		ctx,
		query,
		taskIDs,
		ids,
		job.ID,
		job.Transformer.Payload,
		job.Transformer.Headers,
		job.Actor,
	)
	if err != nil {
		return 0, fmt.Errorf("enqueue bulk resends: %w", r.handleError(err))
	}

	count := result.RowsAffected()
	if _, err = r.queue.InsertManyTx(ctx, tx, batch); err != nil {
		return count, fmt.Errorf("enqueue river jobs: %w", err)
	}

	return count, nil
}
