package kafka

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/codes"

	"github.com/ArmanKarapetyanG/error-inspector/internal/config"
	"github.com/ArmanKarapetyanG/error-inspector/internal/platform/logx"
)

// handlerFunc processes one record. The record's bytes are borrowed for the call.
type handlerFunc func(context.Context, *kgo.Record) error

type consumer struct {
	client           *kgo.Client
	cancelClient     context.CancelFunc
	handler          handlerFunc
	logger           *logx.Logger
	clientID         string
	logMessagePolicy config.LogMessagePolicy
	leaveTimeout     time.Duration
}

// newConsumer creates a serial consumer that commits only after the handler succeeds.
// The start offset is used when the group has no committed offset or an offset is reset.
// The caller must cancel and wait for its consume loop before calling Close.
func newConsumer(
	logger *logx.Logger,
	cfg config.KafkaConfig,
	groupID string,
	handler handlerFunc,
) (*consumer, error) {
	tlsConfig, err := cfg.Connection.TLS()
	if err != nil {
		return nil, err
	}
	errorsTopic := cfg.Consumers.Errors
	startOffset := kgo.NewOffset().AtStart()
	if errorsTopic.StartOffset == "latest" {
		startOffset = kgo.NewOffset().AtEnd()
	}
	clientID := uuid.NewString()
	clientCtx, cancelClient := context.WithCancel(context.Background())
	opts := []kgo.Opt{
		kgo.WithContext(clientCtx),
		kgo.SeedBrokers(cfg.Connection.Brokers()...),
		kgo.ClientID(clientID),
		kgo.ConsumerGroup(groupID),
		kgo.Balancers(kgo.RangeBalancer(), kgo.RoundRobinBalancer()),
		kgo.ConsumeTopics(errorsTopic.Topic),
		kgo.ConsumeResetOffset(startOffset),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.WithLogger(clientLogger{logger: logger.Named("dlq_consumer")}),
	}
	if tlsConfig != nil {
		opts = append(opts, kgo.DialTLSConfig(tlsConfig))
	}
	if cfg.Connection.AllowAutoTopicCreation {
		opts = append(opts, kgo.AllowAutoTopicCreation())
	}
	client, err := kgo.NewClient(opts...)
	if err != nil {
		cancelClient()

		return nil, fmt.Errorf("create consumer: %w", err)
	}

	return &consumer{
		client:           client,
		cancelClient:     cancelClient,
		handler:          handler,
		logger:           logger,
		clientID:         clientID,
		logMessagePolicy: errorsTopic.LogMessagePolicy,
		leaveTimeout:     errorsTopic.LeaveTimeout,
	}, nil
}

// Consume handles at most one record and must be called serially.
// Failed processing or commits rewind the fetch position before allowing rebalances;
// the consume loop can retry on the same client without skipping the record.
func (c *consumer) Consume(ctx context.Context) error {
	fetches := c.client.PollRecords(ctx, 1)
	defer c.client.AllowRebalance()

	// Records and errors from other partitions can arrive in the same poll.
	// Process the record first and retain both processing and fetch errors.
	var consumeErrors []error
	for record := range fetches.RecordsAll() {
		if err := c.consumeRecord(ctx, record); err != nil {
			c.client.SetOffsets(map[string]map[int32]kgo.EpochOffset{
				record.Topic: {
					record.Partition: {Epoch: record.LeaderEpoch, Offset: record.Offset},
				},
			})
			consumeErrors = append(consumeErrors, err)

			break
		}
	}
	fetches.EachError(func(topic string, partition int32, err error) {
		if errors.Is(err, context.Canceled) && ctx.Err() != nil {
			return
		}
		consumeErrors = append(consumeErrors, fmt.Errorf("fetch %s[%d]: %w", topic, partition, err))
	})

	return errors.Join(consumeErrors...)
}

// Close leaves the group and releases the client after the consume loop has stopped.
// The leave timeout bounds the broker leave wait, not the entire client shutdown.
func (c *consumer) Close() {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(c.client.Context()), c.leaveTimeout)
	defer cancel()
	if err := c.client.LeaveGroupContext(ctx); err != nil {
		c.logger.Warn("leave consumer group", logx.Error(err))
	}
	// A timed-out leave does not interrupt an in-flight JoinGroup or SyncGroup.
	c.cancelClient()
	c.client.Close()
}

func (c *consumer) consumeRecord(ctx context.Context, record *kgo.Record) (err error) {
	ctx, span := startConsumerSpan(ctx, c.clientID, record)
	defer func() {
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		span.End()
	}()

	fields := c.messageFields(record)
	c.logger.InfoCtx(ctx, "consumer fetched message", fields...)
	if err = c.handler(ctx, record); err != nil {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	// A failed commit may still have reached the broker. Handlers must tolerate
	// replay; the application's storage handler deduplicates by DLQ coordinates.
	if err = c.client.CommitRecords(ctx, record); err != nil {
		return fmt.Errorf("commit message: %w", err)
	}
	c.logger.InfoCtx(ctx, "consumer committed message", fields...)

	return nil
}

func (c *consumer) messageFields(record *kgo.Record) []logx.Field {
	fields := []logx.Field{
		logx.String("client_id", c.clientID),
		logx.String("topic", record.Topic),
		logx.Int("partition", int(record.Partition)),
		logx.Int64("offset", record.Offset),
	}
	switch c.logMessagePolicy {
	case config.LogMessagePolicyFull:
		fields = append(
			fields,
			logx.ByteString("key", record.Key),
			logx.ByteString("value", record.Value),
			logx.Any("headers", record.Headers),
		)
	case config.LogMessagePolicyKey:
		fields = append(fields, logx.ByteString("key", record.Key))
	case config.LogMessagePolicyNone:
	}

	return fields
}
