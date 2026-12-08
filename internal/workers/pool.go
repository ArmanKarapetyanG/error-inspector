package workers

import (
	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver"

	"github.com/ArmanKarapetyanG/error-inspector/internal/config"
	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
	"github.com/ArmanKarapetyanG/error-inspector/internal/jobs"
)

type Repository interface {
	taskRepository
	bulkRepository
}

func NewClient(
	driver riverdriver.Driver[pgx.Tx], repo Repository, sender Resender, transformer Transformer, cfg config.WorkerConfig,
) (*river.Client[pgx.Tx], error) {
	registry := river.NewWorkers()
	river.AddWorker(registry, &taskWorker{
		repository:  repo,
		resender:    sender,
		transformer: transformer,
		cfg:         cfg,
	})
	river.AddWorker(registry, &bulkWorker{
		repository:            repo,
		batchSize:             cfg.BulkBatchSize,
		retryDelay:            cfg.BulkRetryDelay,
		deliveryCheckInterval: cfg.BulkDeliveryCheckInterval,
	})

	return river.NewClient(driver, &river.Config{
		Workers:              registry,
		PollOnly:             true,
		FetchCooldown:        min(cfg.PollInterval, river.FetchCooldownDefault),
		FetchPollInterval:    cfg.PollInterval,
		JobTimeout:           cfg.TaskTimeout,
		RescueStuckJobsAfter: cfg.RescueAfter,
		Queues: map[string]river.QueueConfig{
			string(domain.TaskTypeResend):    {MaxWorkers: cfg.ResendWorkers},
			string(domain.TaskTypeProcessOK): {MaxWorkers: cfg.ProcessWorkers},
			jobs.BulkQueue:                   {MaxWorkers: 1},
		},
	})
}
