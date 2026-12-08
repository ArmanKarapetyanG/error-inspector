package kafka

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/samber/lo"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/ArmanKarapetyanG/error-inspector/internal/config"
	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
	"github.com/ArmanKarapetyanG/error-inspector/internal/platform/logx"
)

// Producer sends recovery messages and owns the Kafka client.
type Producer struct {
	client    *kgo.Client
	closeOnce sync.Once
}

// NewProducer creates a producer without waiting for a broker connection.
func NewProducer(logger *logx.Logger, appName string, cfg config.KafkaConfig) (*Producer, error) {
	tlsConfig, err := cfg.Connection.TLS()
	if err != nil {
		return nil, fmt.Errorf("create kafka connection: %w", err)
	}
	resend := cfg.Producers.Resend
	compression, err := producerCompression(resend.Compression)
	if err != nil {
		return nil, err
	}

	opts := []kgo.Opt{
		kgo.SeedBrokers(cfg.Connection.Brokers()...),
		kgo.ClientID(appName),
		kgo.RecordDeliveryTimeout(resend.DeliveryTimeout),
		kgo.MaxBufferedRecords(resend.MaxBufferedRecords),
		kgo.ProducerBatchMaxBytes(resend.MaxRecordBatchBytes),
		kgo.ProducerBatchCompression(compression),
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
		kgo.WithLogger(clientLogger{logger: logger.Named("resend_producer")}),
		kgo.WithHooks(producerTraceHook{clientID: appName}, producerMetricsHook{}),
	}
	if tlsConfig != nil {
		opts = append(opts, kgo.DialTLSConfig(tlsConfig))
	}

	client, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("create resend producer: %w", err)
	}

	return &Producer{client: client}, nil
}

// Send waits for acknowledgement from the broker's in-sync replicas.
// The client handles retries; cancellation and delivery deadlines are soft once
// an idempotent request is in flight. An error may leave delivery uncertain, so
// a later Send can produce a duplicate. Callers must not mutate the record's
// byte slices until Send returns.
func (r *Producer) Send(ctx context.Context, record domain.ErrorRecord) error {
	if err := validateResend(record); err != nil {
		return err
	}

	message := toProducerRecord(ctx, record)
	if err := r.client.ProduceSync(ctx, message).FirstErr(); err != nil {
		return mapProduceError(err)
	}

	return nil
}

// Close releases producer resources once; concurrent callers wait for it.
// It may abort in-flight sends, so callers should drain their workers first.
func (r *Producer) Close() {
	r.closeOnce.Do(r.client.Close)
}

func producerCompression(name string) (kgo.CompressionCodec, error) {
	switch name {
	case "none":
		return kgo.NoCompression(), nil
	case "gzip":
		return kgo.GzipCompression(), nil
	case "snappy":
		return kgo.SnappyCompression(), nil
	case "lz4":
		return kgo.Lz4Compression(), nil
	case "zstd":
		return kgo.ZstdCompression(), nil
	default:
		return kgo.CompressionCodec{}, fmt.Errorf("unsupported kafka compression %q", name)
	}
}

// validateResend checks destinations supplied by fail_op metadata. Sending to the
// ingestion topic would create another DLQ record without business processing.
func validateResend(record domain.ErrorRecord) error {
	if record.RetryTopic == "" {
		return &domain.ValidationError{Message: "retry topic is missing"}
	}

	if record.RetryTopic == record.DLQTopic {
		return &domain.ValidationError{Message: "retry topic points to the consumed dlq topic"}
	}

	return nil
}

// toProducerRecord starts a fresh attempt by dropping retry/DLQ markers.
// Reusing them can exhaust retries or suppress DLQ routing after decode failures.
// It owns the header slice and borrows byte values for the duration of Send.
func toProducerRecord(ctx context.Context, record domain.ErrorRecord) *kgo.Record {
	retryHeaders := []string{FailOpHeaderKey, "error", "retrying"}

	return &kgo.Record{
		Context: ctx,
		Topic:   record.RetryTopic,
		Key:     record.Key,
		Value:   record.Payload,
		Headers: lo.FilterMap(record.Headers, func(header domain.Header, _ int) (kgo.RecordHeader, bool) {
			return kgo.RecordHeader(header), !slices.Contains(retryHeaders, header.Key)
		}),
	}
}

// mapProduceError marks invalid record data as non-retryable while preserving
// the original error for diagnostics and errors.Is.
func mapProduceError(err error) error {
	switch {
	case errors.Is(err, kerr.InvalidTopicException):
		return fmt.Errorf("%w: %w", &domain.ValidationError{Message: "retry topic is not a valid kafka topic"}, err)
	case errors.Is(err, kerr.MessageTooLarge):
		return fmt.Errorf("%w: %w", &domain.ValidationError{Message: "message exceeds kafka size limit"}, err)
	default:
		return fmt.Errorf("produce record: %w", err)
	}
}
