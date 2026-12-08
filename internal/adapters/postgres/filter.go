package postgres

import (
	"context"
	"fmt"

	sq "github.com/Masterminds/squirrel"
	"github.com/jackc/pgx/v5"
	"github.com/samber/lo"

	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
)

type pgSummary struct {
	domain.ServiceCauseCount
	Total      int64 `db:"total"`
	GroupCount int64 `db:"group_count"`
}

// SummarizeRecords returns top groups and totals over the entire matching set.
func (r *Repository) SummarizeRecords(ctx context.Context, filter domain.RecordFilter) (domain.RecordSummary, error) {
	query := sq.Select(
		"record.service_name",
		"record.error_details AS cause",
		"count(*) AS count",
		"sum(count(*)) OVER () AS total",
		"count(*) OVER () AS group_count",
	).
		From("error_records AS record").
		Where(recordConditions(filter)).
		GroupBy(
			"record.service_name",
			"record.error_details",
		).
		OrderBy(
			"count DESC",
			"record.service_name",
			"cause",
		).
		Suffix("LIMIT ?", r.cfg.SummaryGroupLimit)
	groups, err := collectSelect(ctx, r.db, pgx.RowToStructByName[pgSummary], query)
	if err != nil {
		return domain.RecordSummary{}, fmt.Errorf("summarize records: %w", r.handleError(err))
	}
	summary := domain.RecordSummary{Groups: lo.Map(groups, func(row pgSummary, _ int) domain.ServiceCauseCount {
		return row.ServiceCauseCount
	})}
	if len(groups) > 0 {
		summary.Total = groups[0].Total
		summary.GroupCount = groups[0].GroupCount
	}

	return summary, nil
}

func (r *Repository) FindServiceNames(ctx context.Context) ([]string, error) {
	const query = `
	SELECT DISTINCT service_name
	FROM error_records
	ORDER BY service_name;
`
	names, err := collectRows(ctx, r.db, pgx.RowTo[string], query)
	if err != nil {
		return nil, fmt.Errorf("find service names: %w", r.handleError(err))
	}

	return names, nil
}

func recordConditions(filter domain.RecordFilter) sq.And {
	var conditions sq.And
	if filter.Status != "" {
		conditions = append(conditions, sq.Eq{"record.status": filter.Status})
	}
	if filter.ServiceName != nil {
		conditions = append(conditions, sq.Eq{"record.service_name": *filter.ServiceName})
	}
	if filter.Topic != "" {
		conditions = append(conditions, sq.Eq{"record.topic_name": filter.Topic})
	}
	if filter.RecordID != "" {
		conditions = append(conditions, sq.Eq{"record.id": filter.RecordID})
	}
	if filter.OperationID != "" {
		conditions = append(conditions, sq.Expr("record.message_key = convert_to(?, 'UTF8')", filter.OperationID))
	}
	if filter.CauseContains != "" {
		conditions = append(conditions, sq.Expr("strpos(lower(record.error_details), lower(?)) > 0", filter.CauseContains))
	}
	if filter.DataContains != "" {
		conditions = append(conditions, sq.Expr("strpos(lower(record.payload::text), lower(?)) > 0", filter.DataContains))
	}
	if filter.CauseExact != nil {
		conditions = append(conditions, sq.Eq{"record.error_details": *filter.CauseExact})
	}
	if filter.CreatedFrom != nil {
		conditions = append(conditions, sq.GtOrEq{"record.created_at": *filter.CreatedFrom})
	}
	if filter.CreatedTo != nil {
		conditions = append(conditions, sq.LtOrEq{"record.created_at": *filter.CreatedTo})
	}

	return conditions
}
