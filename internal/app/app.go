package app

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"riverqueue.com/riverui"

	kafkaadapter "github.com/ArmanKarapetyanG/error-inspector/internal/adapters/kafka"
	"github.com/ArmanKarapetyanG/error-inspector/internal/adapters/postgres"
	"github.com/ArmanKarapetyanG/error-inspector/internal/api/rest"
	"github.com/ArmanKarapetyanG/error-inspector/internal/auth"
	"github.com/ArmanKarapetyanG/error-inspector/internal/config"
	"github.com/ArmanKarapetyanG/error-inspector/internal/platform/diag"
	"github.com/ArmanKarapetyanG/error-inspector/internal/platform/lifecycle"
	"github.com/ArmanKarapetyanG/error-inspector/internal/platform/logx"
	"github.com/ArmanKarapetyanG/error-inspector/internal/platform/pgpool"
	"github.com/ArmanKarapetyanG/error-inspector/internal/service"
	"github.com/ArmanKarapetyanG/error-inspector/internal/transformer"
	"github.com/ArmanKarapetyanG/error-inspector/internal/workers"
)

// New opens the shared clients and returns components in startup order.
// After successful assembly, the lifecycle manager owns shutdown in reverse order.
func New(
	ctx context.Context, logger *logx.Logger, cfg *config.AppConfig, diagnostics *diag.Server,
) (_ []lifecycle.Component, err error) {
	authenticator, err := auth.New(ctx, cfg.Auth)
	if err != nil {
		return nil, fmt.Errorf("create authenticator: %w", err)
	}

	pool, err := pgpool.New(cfg.Postgres)
	if err != nil {
		return nil, fmt.Errorf("create primary database: %w", err)
	}
	defer func() {
		if err != nil {
			pool.Close()
		}
	}()
	repository, err := newRepository(pool, cfg)
	if err != nil {
		return nil, err
	}
	resender, err := kafkaadapter.NewProducer(logger.Named("resender"), cfg.AppName, cfg.Kafka)
	if err != nil {
		return nil, fmt.Errorf("create resender: %w", err)
	}
	defer func() {
		if err != nil {
			resender.Close()
		}
	}()

	messageTransformer := transformer.Evaluator{}
	records := service.NewRecords(repository)
	recovery := service.NewRecovery(repository, messageTransformer)
	history := service.NewHistory(repository, service.HistoryConfig{
		DefaultLimit: cfg.HTTP.HistoryPageLimit, MaxLimit: cfg.HTTP.MaxHistoryPageLimit,
	})
	driver := &riverJobDriver{Driver: riverpgxv5.New(pool), repository: repository}
	client, err := workers.NewClient(driver, repository, resender, messageTransformer, cfg.Workers)
	if err != nil {
		return nil, fmt.Errorf("create river client: %w", err)
	}
	ui, err := riverui.NewHandler(&riverui.HandlerOpts{
		Prefix:    riverPath,
		Endpoints: riverui.NewEndpoints(client, nil),
		Logger:    slog.Default(),
	})
	if err != nil {
		return nil, fmt.Errorf("create river UI: %w", err)
	}

	api, err := rest.NewHandler(ctx, records, recovery, history, authenticator, logger.Named("http"), restConfig(cfg))
	if err != nil {
		return nil, fmt.Errorf("create http handler: %w", err)
	}

	consumers, err := kafkaadapter.NewSubscription(logger.Named("kafka"), cfg.AppName, cfg.Kafka, records)
	if err != nil {
		return nil, err
	}

	diagnostics.RegisterReady("postgres", pool.Ping)

	// HTTP stops accepting work first. The database and producer are available
	// until River and the Kafka subscription finish their in-flight operations.
	return []lifecycle.Component{
		{Name: "postgres", Start: pool.Ping, Stop: func(context.Context) error {
			pool.Close()
			return nil
		}},
		{Name: "resender", Stop: func(context.Context) error {
			resender.Close()
			return nil
		}},
		consumers,
		riverReconciler(repository, cfg.Workers, logger.Named("river_reconciler")),
		riverComponent(client, ui, resender.Close, cfg.Workers.ShutdownTimeout),
		HTTPComponent("http", newHTTPServer(cfg.HTTP, api, protectRiverUI(authenticator, ui)), cfg.HTTP.ShutdownTimeout),
	}, nil
}

func newRepository(pool *pgxpool.Pool, cfg *config.AppConfig) (*postgres.Repository, error) {
	queue, err := river.NewClient(riverpgxv5.New(pool), &river.Config{})
	if err != nil {
		return nil, fmt.Errorf("create River enqueue client: %w", err)
	}

	return postgres.NewRepository(pool, queue, postgres.Config{
		SummaryGroupLimit: cfg.HTTP.SummaryGroupLimit,
	}), nil
}
