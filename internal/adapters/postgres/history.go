package postgres

import (
	"context"
	"fmt"

	sq "github.com/Masterminds/squirrel"
	"github.com/jackc/pgx/v5"

	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
)

type pgHistory struct {
	domain.HistoryEntry
	StoredFilter      []byte `db:"stored_filter"`
	TaskRecordID      string `db:"task_record_id"`
	PayloadExpression string `db:"payload_expression"`
	HeadersExpression string `db:"headers_expression"`
}

type recordAction struct {
	Actor  string
	Type   domain.HistoryAction
	TaskID string
	JobID  string
}

// FindHistory pages the operator audit by its original numeric cursor.
func (r *Repository) FindHistory(ctx context.Context, params domain.HistoryFilter) (domain.HistoryPage, error) {
	items, err := r.auditEntries(ctx, params, nil)
	if err != nil {
		return domain.HistoryPage{}, err
	}
	page := domain.HistoryPage{Items: items}
	if len(items) > params.Limit {
		page.Items = items[:params.Limit]
		page.NextCursor = page.Items[len(page.Items)-1].ID
	}

	return page, nil
}

// FindActionActivity reads the same operator actions in the combined feed's time order.
func (r *Repository) FindActionActivity(
	ctx context.Context, params domain.HistoryFilter, cursor *domain.ActivityCursor,
) ([]domain.HistoryEntry, error) {
	params.Kind = domain.HistoryKindAction
	return r.auditEntries(ctx, params, cursor)
}

func (r *Repository) auditEntries(
	ctx context.Context, params domain.HistoryFilter, cursor *domain.ActivityCursor,
) ([]domain.HistoryEntry, error) {
	query := sq.Select(
		"event.id::text AS id",
		"event.kind",
		"event.actor",
		"event.action",
		"event.record_id",
		"event.service_name",
		"event.topic_name AS topic",
		"event.cause",
		"event.from_status",
		"event.to_status",
		"event.successful",
		"coalesce(event.task_id, '') AS task_id",
		"coalesce(event.job_id, '') AS job_id",
		"event.created_at",
	).
		From("dlq_history AS event").
		Where("event.kind = ?", params.Kind)

	if params.Kind == domain.HistoryKindRequest {
		query = query.Columns(
			"coalesce(task.status, job.status, '') AS status",
			"coalesce(task.updated_at, job.updated_at, event.created_at) AS updated_at",
			"coalesce(task.last_error, job.last_error, event.last_error) AS last_error",
			"coalesce(task.payload_expression, job.payload_expression, '') AS payload_expression",
			"coalesce(task.headers_expression, job.headers_expression, '') AS headers_expression",
			"coalesce(task.record_id, '') AS task_record_id",
			"job.filter AS stored_filter",
			"coalesce(job.matched_count, 0) AS matched_count",
			"coalesce(job.scheduled_count, 0) AS scheduled_count",
			"coalesce(job.processed_count, 0) AS processed_count",
			"coalesce(job.failed_count, 0) AS failed_count",
			"coalesce(job.skipped_count, 0) AS skipped_count",
			"coalesce(job.pending_count, 0) AS pending_count",
		).
			LeftJoin("async_tasks AS task ON task.id = event.task_id").
			LeftJoin("bulk_jobs AS job ON job.id = event.job_id")
	} else {
		query = query.Columns(
			"event.created_at AS updated_at",
			"event.last_error",
		)
	}
	if cursor != nil {
		query = activityQuery(query, params, cursor)
	} else {
		if params.Before != "" {
			query = query.Where("event.id < ?::text::bigint", params.Before)
		}
		query = historyFilters(query, params).OrderBy("event.id DESC").Suffix("LIMIT ?", params.Limit+1)
	}
	rows, err := collectSelect(ctx, r.db, pgx.RowToStructByNameLax[pgHistory], query)
	if err != nil {
		return nil, fmt.Errorf("select history: %w", r.handleError(err))
	}

	items := make([]domain.HistoryEntry, len(rows))
	for i, row := range rows {
		items[i], err = toHistoryEntry(row)
		if err != nil {
			return nil, err
		}
	}

	return items, nil
}

func historyFilters(query sq.SelectBuilder, params domain.HistoryFilter) sq.SelectBuilder {
	if params.Actor != "" {
		query = query.Where("strpos(lower(event.actor), lower(?)) > 0", params.Actor)
	}
	if params.Action != "" {
		query = query.Where("event.action = ?", params.Action)
	}
	if params.RecordID != "" {
		query = query.Where("event.record_id = ?", params.RecordID)
	}
	if params.CreatedFrom != nil {
		query = query.Where("event.created_at >= ?", params.CreatedFrom)
	}
	if params.CreatedTo != nil {
		query = query.Where("event.created_at <= ?", params.CreatedTo)
	}

	return query
}

// Both sources use the same timestamp and bytewise ID order as the Go merge.
func activityQuery(
	query sq.SelectBuilder, params domain.HistoryFilter, cursor *domain.ActivityCursor,
) sq.SelectBuilder {
	query = historyFilters(query, params)
	if cursor != nil && !cursor.At.IsZero() {
		query = query.Where(`
		(event.created_at, event.id::text COLLATE "C") < (?, ?)
`, cursor.At, cursor.ID)
	}

	return query.OrderBy("event.created_at DESC", `event.id::text COLLATE "C" DESC`).Suffix("LIMIT ?", params.Limit+1)
}

// The caller holds the record locks until both the update and its audit rows commit.
func (r *Repository) updateRecordStatuses(
	ctx context.Context,
	tx pgx.Tx,
	ids []string,
	status domain.Status,
	action recordAction,
) (int64, error) {
	// Every successful resend is an action, even when a previous resend set the same status.
	const query = `
	WITH changed AS (
		UPDATE error_records
		SET status = $2
		WHERE id = ANY($1::text[])
			AND (status <> $2 OR $4 = 'resend')
		RETURNING
			id,
			service_name,
			topic_name,
			error_details,
			OLD.status AS from_status,
			NEW.status AS to_status
	)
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
		task_id,
		job_id
	)
	SELECT
		'action',
		$3,
		$4,
		id,
		service_name,
		topic_name,
		error_details,
		from_status,
		to_status,
		nullif($5, ''),
		nullif($6, '')
	FROM changed;
`

	result, err := tx.Exec(ctx, query, ids, status, displayText(action.Actor), action.Type, action.TaskID, action.JobID)
	if err != nil {
		return 0, fmt.Errorf("update records and history: %w", r.handleError(err))
	}

	return result.RowsAffected(), nil
}

func toHistoryEntry(row pgHistory) (domain.HistoryEntry, error) {
	entry := row.HistoryEntry
	if entry.Kind == domain.HistoryKindAction {
		entry.Status = domain.TaskStatusDone
		if !entry.Successful {
			entry.Status = domain.TaskStatusFailed
		}

		return entry, nil
	}

	entry.Transformer = domain.Transformer{Payload: row.PayloadExpression, Headers: row.HeadersExpression}
	if row.StoredFilter == nil {
		entry.Filter.RecordID = row.TaskRecordID

		return entry, nil
	}

	filter, err := domain.RecordFilterFromStore(row.StoredFilter)
	if err != nil {
		return domain.HistoryEntry{}, err
	}
	entry.Filter = filter

	return entry, nil
}
