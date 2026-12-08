package kafka

import (
	"cmp"
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/ArmanKarapetyanG/error-inspector/internal/config"
	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
	"github.com/ArmanKarapetyanG/error-inspector/internal/platform/lifecycle"
	"github.com/ArmanKarapetyanG/error-inspector/internal/platform/logx"
)

// ErrorHandler persists one DLQ record before its consumer offset is committed.
type ErrorHandler interface {
	HandleNewError(context.Context, domain.ErrorRecord) error
}

// NewSubscription owns the DLQ consumers and drains in-flight records on shutdown.
func NewSubscription(
	logger *logx.Logger, appName string, cfg config.KafkaConfig, sink ErrorHandler,
) (lifecycle.Component, error) {
	consumers, err := newConsumers(logger, cfg, appName, sink)
	if err != nil {
		return lifecycle.Component{}, err
	}

	return lifecycle.Component{
		Name: "kafka",
		Run: func(ctx context.Context) error {
			logger.Info("starting kafka")
			var group sync.WaitGroup
			for _, c := range consumers {
				group.Go(func() {
					consumeLoop(ctx, logger, c, cfg.Consumers.Errors.ErrorBackoffDelay)
				})
			}
			group.Wait()
			logger.Info("stopping kafka")
			for _, c := range consumers {
				c.Close()
			}

			return nil
		},
	}, nil
}

// consumeLoop finishes the in-flight record before it observes cancellation.
func consumeLoop(ctx context.Context, logger *logx.Logger, c *consumer, backoff time.Duration) {
	for ctx.Err() == nil {
		err := c.Consume(ctx)
		if err == nil || ctx.Err() != nil {
			continue
		}
		logger.ErrorCtx(ctx, "consume dead-letter topic", logx.Error(err))
		select {
		case <-ctx.Done():
		case <-time.After(backoff):
		}
	}
}

func newConsumers(
	logger *logx.Logger, cfg config.KafkaConfig, defaultAppName string, sink ErrorHandler,
) ([]*consumer, error) {
	errorsTopic := cfg.Consumers.Errors
	if errorsTopic.Disabled {
		return nil, nil
	}
	group := cmp.Or(errorsTopic.AppName, defaultAppName) + "." + errorsTopic.Topic
	durable := &durableHandler{
		sink:              sink,
		logger:            logger,
		processingTimeout: errorsTopic.ProcessingTimeout,
		errorBackoff:      errorsTopic.ErrorBackoffDelay,
	}

	consumers := make([]*consumer, 0, errorsTopic.Threads)
	for range errorsTopic.Threads {
		// The franz-go consumer preserves the distinction between tombstones and empty values.
		// Retry headers are stored as received.
		created, err := newConsumer(logger, cfg, group, durable.Handle)
		if err != nil {
			for _, initialized := range consumers {
				initialized.Close()
			}

			return nil, fmt.Errorf("create consumer: %w", err)
		}
		consumers = append(consumers, created)
	}

	return consumers, nil
}
