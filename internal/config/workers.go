package config

import (
	"errors"
	"time"
)

type WorkerConfig struct {
	RepositoryTimeout         time.Duration `yaml:"repositoryTimeout" env:"REPOSITORY_TIMEOUT"`
	BulkBatchSize             int           `yaml:"bulkBatchSize" env:"BULK_BATCH_SIZE"`
	BulkRetryDelay            time.Duration `yaml:"bulkRetryDelay" env:"BULK_RETRY_DELAY"`
	BulkDeliveryCheckInterval time.Duration `yaml:"bulkDeliveryCheckInterval" env:"BULK_DELIVERY_CHECK_INTERVAL"`
	ResendWorkers             int           `yaml:"resendWorkers" env:"RESEND_WORKERS"`
	ProcessWorkers            int           `yaml:"processWorkers" env:"PROCESS_WORKERS"`
	PollInterval              time.Duration `yaml:"pollInterval" env:"POLL_INTERVAL"`
	TaskTimeout               time.Duration `yaml:"taskTimeout" env:"TASK_TIMEOUT"`
	RescueAfter               time.Duration `yaml:"rescueAfter" env:"RESCUE_AFTER"`
	ShutdownTimeout           time.Duration `yaml:"shutdownTimeout" env:"SHUTDOWN_TIMEOUT"`
	RetryDelay                time.Duration `yaml:"retryDelay" env:"RETRY_DELAY"`
	MaxRetryDelay             time.Duration `yaml:"maxRetryDelay" env:"MAX_RETRY_DELAY"`
}

func (c *AppConfig) validateWorkers() error {
	cfg := c.Workers
	if cfg.RepositoryTimeout <= 0 || cfg.BulkBatchSize < 1 {
		return errors.New("workers.repositoryTimeout and bulkBatchSize must be positive")
	}
	if cfg.BulkRetryDelay < time.Microsecond || cfg.BulkDeliveryCheckInterval < time.Microsecond {
		return errors.New("workers.bulkRetryDelay and bulkDeliveryCheckInterval must be at least 1us")
	}
	if cfg.RetryDelay <= 0 {
		return errors.New("workers.retryDelay must be positive")
	}
	if cfg.RescueAfter <= cfg.TaskTimeout {
		return errors.New("workers.rescueAfter must exceed taskTimeout")
	}
	if cfg.MaxRetryDelay < cfg.RetryDelay {
		return errors.New("workers.maxRetryDelay must be at least retryDelay")
	}
	if cfg.TaskTimeout <= c.Kafka.Producers.Resend.DeliveryTimeout {
		return errors.New("workers.taskTimeout must exceed kafka resend deliveryTimeout")
	}
	if cfg.ShutdownTimeout <= cfg.TaskTimeout {
		return errors.New("workers.shutdownTimeout must exceed taskTimeout")
	}

	return nil
}
