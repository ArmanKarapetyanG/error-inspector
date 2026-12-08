package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	sq "github.com/Masterminds/squirrel"
	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/samber/lo"

	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
)

// Header names and values are bytes. Encoding both in JSON preserves duplicate
// names, invalid UTF-8, and the difference between NULL and an empty value.
type storedHeader struct {
	Key   []byte `json:"key"`
	Value []byte `json:"value"`
}

type pgRecord struct {
	ID           string         `db:"id"`
	Topic        string         `db:"topic_name"`
	DLQTopic     string         `db:"dlq_topic"`
	Partition    int            `db:"partition"`
	Offset       int64          `db:"offset_num"`
	Payload      []byte         `db:"raw_payload"`
	Key          []byte         `db:"message_key"`
	Headers      []storedHeader `db:"headers"`
	SourceGroup  string         `db:"source_group"`
	RetryTopic   string         `db:"retry_topic"`
	ServiceName  string         `db:"service_name"`
	ErrorDetails string         `db:"error_details"`
	Status       domain.Status  `db:"status"`
	CreatedAt    time.Time      `db:"created_at"`
}

func (r *Repository) Save(ctx context.Context, record domain.ErrorRecord) error {
	const query = `
	INSERT INTO error_records (
		id,
		topic_name,
		dlq_topic,
		partition,
		offset_num,
		raw_payload,
		payload,
		message_key,
		headers,
		source_group,
		retry_topic,
		service_name,
		error_details,
		status,
		created_at
	)
	VALUES (
		$1,
		$2,
		$3,
		$4,
		$5,
		$6,
		$7,
		$8,
		$9,
		$10,
		$11,
		$12,
		$13,
		$14,
		$15
	)
	ON CONFLICT (dlq_topic, partition, offset_num)
	DO NOTHING;
`

	headers, err := json.Marshal(lo.Map(record.Headers, func(header domain.Header, _ int) storedHeader {
		return storedHeader{Key: []byte(header.Key), Value: header.Value}
	}))
	if err != nil {
		return fmt.Errorf("encode record headers: %w", err)
	}
	insert := func(db DB, projection json.RawMessage) error {
		_, insertErr := db.Exec(
			ctx,
			query,
			record.ID,
			displayText(record.Topic),
			record.DLQTopic,
			record.Partition,
			record.Offset,
			record.Payload,
			projection,
			record.Key,
			json.RawMessage(headers),
			displayText(record.SourceGroup),
			displayText(record.RetryTopic),
			displayText(record.ServiceName),
			displayText(record.ErrorDetails),
			record.Status,
			record.CreatedAt,
		)

		return insertErr
	}

	projection := searchablePayload(record.Payload)
	if tx, ok := r.db.(pgx.Tx); ok && projection != nil {
		// A JSONB input error must roll back only the attempted insert in the caller's transaction.
		err = pgx.BeginFunc(ctx, tx, func(sp pgx.Tx) error { return insert(sp, projection) })
	} else {
		err = insert(r.db, projection)
	}
	if projection != nil && isJSONBInputError(err) {
		err = insert(r.db, nil)
	}
	if err != nil {
		return fmt.Errorf("insert record: %w", r.handleError(err))
	}

	return nil
}

func searchablePayload(raw []byte) json.RawMessage {
	if !utf8.Valid(raw) || bytes.IndexByte(raw, 0) >= 0 {
		return nil
	}
	// Exceeding encoding/json's nesting limit requires at least 10,001 pairs of
	// delimiters. Let JSONB validate input large enough to contain that many.
	const minDeepDocumentBytes = 20_002
	if len(raw) < minDeepDocumentBytes && !json.Valid(raw) {
		return nil
	}

	return raw
}

func isJSONBInputError(err error) bool {
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	if !ok {
		return false
	}
	switch pgErr.Code {
	case pgerrcode.CharacterNotInRepertoire, pgerrcode.UntranslatableCharacter,
		pgerrcode.InvalidTextRepresentation, pgerrcode.NumericValueOutOfRange:
		return true
	default:
		return pgerrcode.IsProgramLimitExceeded(pgErr.Code)
	}
}

func (r *Repository) FindByID(ctx context.Context, id string) (domain.ErrorRecord, error) {
	const query = `
	SELECT
		id,
		topic_name,
		dlq_topic,
		partition,
		offset_num,
		raw_payload,
		message_key,
		headers,
		source_group,
		retry_topic,
		service_name,
		error_details,
		status,
		created_at
	FROM error_records
	WHERE id = $1;
`
	rows, err := r.db.Query(ctx, query, id)
	if err != nil {
		return domain.ErrorRecord{}, fmt.Errorf("select record: %w", r.handleError(err))
	}
	record, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[pgRecord])
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.ErrorRecord{}, &domain.NotFoundError{ID: id}
	}
	if err != nil {
		return domain.ErrorRecord{}, fmt.Errorf("select record: %w", r.handleError(err))
	}

	return record.toDomain(), nil
}

func (r *Repository) UpdateStatus(ctx context.Context, id string, status domain.Status, actor string) error {
	err := pgx.BeginFunc(ctx, r.db, func(tx pgx.Tx) error {
		if err := r.lockRecord(ctx, tx, id); err != nil {
			return err
		}
		if err := r.checkNoActiveTask(ctx, tx, id); err != nil {
			return err
		}
		_, err := r.updateRecordStatuses(ctx, tx, []string{id}, status, recordAction{
			Actor: actor, Type: domain.HistoryActionRevert,
		})

		return err
	})

	return r.handleError(err)
}

func (r *Repository) ListRecords(ctx context.Context, filter domain.ListFilter) ([]domain.ErrorRecord, int64, error) {
	predicates := recordConditions(filter.RecordFilter)
	order := recordOrderBy(filter.SortBy, filter.SortOrder)
	page := sq.Select(
		"id",
		"topic_name",
		"dlq_topic",
		"partition",
		"offset_num",
		"raw_payload",
		"message_key",
		"headers",
		"source_group",
		"retry_topic",
		"service_name",
		"error_details",
		"status",
		"created_at",
	).
		From("error_records AS record").
		Where(predicates).
		OrderBy(order).
		Suffix("LIMIT ?", filter.Limit).
		Suffix("OFFSET ?", filter.Offset)
	totals := sq.Select("count(*) AS total").
		From("error_records AS record").
		Where(predicates)
	// The total supplies a row even when OFFSET takes the page past the last match.
	query := sq.Select(
		"totals.total",
		"page.*",
	).
		FromSelect(totals, "totals").
		JoinClause(sq.Expr("LEFT JOIN (?) AS page ON true", page)).
		OrderBy(order)
	rows, err := collectSelect(ctx, r.db, scanPageRecord, query)
	if err != nil {
		return nil, 0, fmt.Errorf("select records: %w", r.handleError(err))
	}

	records := make([]domain.ErrorRecord, 0, len(rows))
	for _, row := range rows {
		if row.ID != "" {
			records = append(records, row.toDomain())
		}
	}

	return records, rows[0].Total, nil
}

type pgPageRecord struct {
	Total int64 `db:"total"`
	pgRecord
}

func scanPageRecord(row pgx.CollectableRow) (pgPageRecord, error) {
	// The left join returns a NULL id only when the page is empty.
	if row.RawValues()[1] != nil {
		return pgx.RowToStructByName[pgPageRecord](row)
	}

	var result pgPageRecord
	dest := make([]any, len(row.FieldDescriptions()))
	dest[0] = &result.Total
	err := row.Scan(dest...)

	return result, err
}

func (r *Repository) lockRecord(ctx context.Context, tx pgx.Tx, id string) error {
	const query = `
	SELECT id
	FROM error_records
	WHERE id = $1
	FOR UPDATE;
`
	err := tx.QueryRow(ctx, query, id).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return &domain.NotFoundError{ID: id}
	}
	if err != nil {
		return fmt.Errorf("lock record: %w", r.handleError(err))
	}

	return nil
}

func (row pgRecord) toDomain() domain.ErrorRecord {
	headers := lo.Map(row.Headers, func(header storedHeader, _ int) domain.Header {
		return domain.Header{Key: string(header.Key), Value: header.Value}
	})

	return domain.ErrorRecord{
		ID:           row.ID,
		Topic:        row.Topic,
		DLQTopic:     row.DLQTopic,
		Partition:    row.Partition,
		Offset:       row.Offset,
		Payload:      row.Payload,
		Key:          row.Key,
		Headers:      headers,
		SourceGroup:  row.SourceGroup,
		RetryTopic:   row.RetryTopic,
		ServiceName:  row.ServiceName,
		ErrorDetails: row.ErrorDetails,
		Status:       row.Status,
		CreatedAt:    row.CreatedAt,
	}
}

func recordOrderBy(field domain.RecordSort, order domain.SortOrder) string {
	if field == domain.RecordSortServiceName {
		if order == domain.SortOrderAsc {
			return "service_name ASC, created_at DESC, id DESC"
		}

		return "service_name DESC, created_at DESC, id DESC"
	}
	if order == domain.SortOrderAsc {
		return "created_at ASC, id ASC"
	}

	return "created_at DESC, id DESC"
}

func displayText(value string) string {
	return strings.ToValidUTF8(strings.ReplaceAll(value, "\x00", "\uFFFD"), "\uFFFD")
}
