package main

import (
	"context"
	"fmt"
	"log"
	"os/signal"
	"syscall"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivermigrate"

	"github.com/ArmanKarapetyanG/error-inspector/internal/config"
	"github.com/ArmanKarapetyanG/error-inspector/internal/platform/conf"
	"github.com/ArmanKarapetyanG/error-inspector/internal/platform/pgpool"
	"github.com/ArmanKarapetyanG/error-inspector/migrations"
)

type migratorConfig struct {
	Postgres pgpool.Config `yaml:"postgres" envPrefix:"POSTGRES_"`
}

func (c *migratorConfig) Validate() error {
	return config.ValidatePostgres(c.Postgres)
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	var cfg migratorConfig
	if err := conf.Load(&cfg, "MIGRATOR_"); err != nil {
		return fmt.Errorf("load configuration: %w", err)
	}
	// River acquires its own connection while the schema lock is held.
	cfg.Postgres.MaxOpenConns = 2
	pool, err := pgpool.New(cfg.Postgres)
	if err != nil {
		return err
	}
	defer pool.Close()
	queue, err := rivermigrate.New(riverpgxv5.New(pool), nil)
	if err != nil {
		return err
	}

	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		const lock = `
		SELECT
			pg_advisory_xact_lock(hashtextextended('error-inspector/schema', 0));
`
		if _, lockErr := tx.Exec(ctx, lock); lockErr != nil {
			return lockErr
		}
		if _, migrateErr := queue.Migrate(ctx, rivermigrate.DirectionUp, nil); migrateErr != nil {
			return fmt.Errorf("migrate River: %w", migrateErr)
		}

		return applySchema(ctx, tx)
	})
}

func applySchema(ctx context.Context, tx pgx.Tx) error {
	const createVersions = `
	CREATE TABLE IF NOT EXISTS inspector_schema_versions (
		filename text PRIMARY KEY
	);
`
	if _, err := tx.Exec(ctx, createVersions); err != nil {
		return err
	}
	files, readErr := migrations.Files.ReadDir("inspector")
	if readErr != nil {
		return readErr
	}
	for _, file := range files {
		name := file.Name()
		const markApplied = `
		INSERT INTO inspector_schema_versions
		VALUES ($1)
		ON CONFLICT DO NOTHING;
`
		tag, err := tx.Exec(ctx, markApplied, name)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			continue
		}
		script, err := migrations.Files.ReadFile("inspector/" + name)
		if err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, string(script)); err != nil {
			return fmt.Errorf("apply %s: %w", name, err)
		}
	}

	return nil
}
