package postgres

import (
	"context"

	sq "github.com/Masterminds/squirrel"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/riverqueue/river"
)

// DB is the query and transaction surface shared by a pgx pool and transaction.
type DB interface {
	Begin(context.Context) (pgx.Tx, error)
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
	Query(context.Context, string, ...any) (pgx.Rows, error)
	QueryRow(context.Context, string, ...any) pgx.Row
}

type Config struct {
	SummaryGroupLimit int
}

type Repository struct {
	db    DB
	queue *river.Client[pgx.Tx]
	cfg   Config
}

func NewRepository(db DB, queue *river.Client[pgx.Tx], cfg Config) *Repository {
	return &Repository{
		db: db, queue: queue, cfg: cfg,
	}
}

func collectRows[T any](ctx context.Context, db DB, scan pgx.RowToFunc[T], query string, args ...any) ([]T, error) {
	rows, err := db.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}

	return pgx.CollectRows(rows, scan)
}

func collectSelect[T any](ctx context.Context, db DB, scan pgx.RowToFunc[T], query sq.SelectBuilder) ([]T, error) {
	statement, args, err := query.PlaceholderFormat(sq.Dollar).ToSql()
	if err != nil {
		return nil, err
	}

	return collectRows(ctx, db, scan, statement, args...)
}
