package postgres

import (
	"context"
	"fmt"

	sq "github.com/Masterminds/squirrel"
	"github.com/jackc/pgx/v5"

	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
)

// FindRiverActivity reads events retained on Inspector jobs. River keeps the
// latest attempt start and finalization, plus an array of individual errors.
func (r *Repository) FindRiverActivity(
	ctx context.Context, filter domain.HistoryFilter, cursor *domain.ActivityCursor,
) ([]domain.HistoryEntry, error) {
	const events = `
	(
		SELECT
			format('river:%s:%s:%s', job.id, item.event_type,
				coalesce(item.ordinal, (extract(epoch FROM item.at) * 1000000)::bigint)) AS id,
			item.at AS created_at,
			coalesce(task.actor, bulk.actor) AS actor,
			coalesce(task.type, bulk.type) AS action,
			coalesce(task.record_id, '') AS record_id,
			coalesce(task.id, '') AS task_id,
			coalesce(task.bulk_job_id, bulk.id, '') AS bulk_job_id,
			job.id::text AS river_job_id,
			item.event_type,
			item.attempt,
			item.message
		FROM river_job AS job
		LEFT JOIN async_tasks AS task
			ON job.kind = 'inspector_task' AND task.id = job.args ->> 'id'
		LEFT JOIN bulk_jobs AS bulk
			ON job.kind = 'inspector_bulk' AND bulk.id = job.args ->> 'id'
		CROSS JOIN LATERAL (
			VALUES
				('enqueued', job.created_at, NULL::integer, NULL::bigint, ''),
				('started', job.attempted_at, CASE WHEN job.state = 'running' THEN job.attempt END, NULL, ''),
				(CASE WHEN job.state IN ('completed', 'cancelled', 'discarded') THEN job.state::text END,
					job.finalized_at, NULL, NULL, '')
			UNION ALL
			SELECT
				'attempt_error',
				JSON_VALUE(failure.data, '$.at' RETURNING timestamptz NULL ON ERROR),
				JSON_VALUE(failure.data, '$.attempt' RETURNING integer NULL ON ERROR),
				failure.ordinal,
				coalesce(failure.data ->> 'error', '')
			FROM unnest(job.errors) WITH ORDINALITY AS failure(data, ordinal)
		) AS item(event_type, at, attempt, ordinal, message)
		WHERE job.kind IN ('inspector_task', 'inspector_bulk')
			AND (task.id IS NOT NULL OR bulk.id IS NOT NULL)
			AND item.event_type IS NOT NULL
			AND isfinite(item.at)
	) AS event
`
	query := activityQuery(sq.Select("event.*").From(events), filter, cursor)
	entries, err := collectSelect(ctx, r.db, scanRiverActivity, query)
	if err != nil {
		return nil, fmt.Errorf("select River activity: %w", r.handleError(err))
	}

	return entries, nil
}

func scanRiverActivity(row pgx.CollectableRow) (domain.HistoryEntry, error) {
	var entry domain.HistoryEntry
	var event domain.RiverHistoryEvent
	err := row.Scan(
		&entry.ID, &entry.CreatedAt, &entry.Actor, &entry.Action, &entry.RecordID,
		&entry.TaskID, &entry.JobID, &event.JobID, &event.Event, &event.Attempt, &entry.LastError,
	)
	if err != nil {
		return domain.HistoryEntry{}, err
	}

	entry.Kind = domain.HistoryKindRiver
	entry.River = &event
	entry.UpdatedAt = entry.CreatedAt
	switch event.Event {
	case "enqueued":
		entry.Status = domain.TaskStatusPending
	case "started":
		entry.Status = domain.TaskStatusInProgress
	case "completed":
		entry.Status = domain.TaskStatusDone
	case "attempt_error", "cancelled", "discarded":
		entry.Status = domain.TaskStatusFailed
	}
	entry.Successful = entry.Status == domain.TaskStatusDone

	return entry, nil
}
