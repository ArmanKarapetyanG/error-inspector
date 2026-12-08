//go:build integration

// Package helper contains fixtures and checks for the inspector's isolation flows.
package helper

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"

	kafkaadapter "github.com/ArmanKarapetyanG/error-inspector/internal/adapters/kafka"
	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
	"github.com/ArmanKarapetyanG/error-inspector/test/infra/suitex"
)

// Message keeps the input bytes and coordinates used to verify ingestion and replay.
type Message struct {
	ID     string
	Record domain.ErrorRecord
}

// DLQBatch isolates a scenario by its service, cause, and retry topic.
type DLQBatch struct {
	s          *suitex.Suite
	Filter     domain.RecordFilter
	Matching   []Message
	Excluded   []Message
	Actor      string
	retryTopic string
	consumer   *kgo.Client
}

// NewDLQBatch prepares messages and a dedicated output topic before any action runs.
// Excluded messages alternate between a different service and a different cause.
func NewDLQBatch(ctx context.Context, s *suitex.Suite, matching, excluded int) *DLQBatch {
	s.Helper()

	runID := uuid.NewString()
	service := "isolation-" + runID
	cause := "ledger unavailable: " + runID
	b := &DLQBatch{
		s: s,
		Filter: domain.RecordFilter{
			Status:      domain.StatusPending,
			ServiceName: &service,
			CauseExact:  &cause,
		},
		Actor:      s.Actor,
		retryTopic: "isolation-" + runID + "-retry",
	}
	b.prepareKafka(ctx)
	for range matching {
		b.Matching = append(b.Matching, b.newMessage(service, cause))
	}
	for i := range excluded {
		if i%2 == 0 {
			b.Excluded = append(b.Excluded, b.newMessage(service+"-other", cause))
		} else {
			b.Excluded = append(b.Excluded, b.newMessage(service, cause+"-other"))
		}
	}

	return b
}

// Send publishes to the application's DLQ and waits for the consumer to persist every record.
func (b *DLQBatch) Send(ctx context.Context) {
	b.s.Helper()

	for _, messages := range [][]Message{b.Matching, b.Excluded} {
		for i := range messages {
			message := &messages[i]
			record := &kgo.Record{
				Topic:     message.Record.DLQTopic,
				Key:       message.Record.Key,
				Value:     message.Record.Payload,
				Timestamp: message.Record.CreatedAt,
			}
			for _, header := range message.Record.Headers {
				record.Headers = append(record.Headers, kgo.RecordHeader{Key: header.Key, Value: header.Value})
			}
			require.NoError(b.s, b.s.Producer.ProduceSync(ctx, record).FirstErr(), "publish DLQ")
			message.Record.Partition = int(record.Partition)
			message.Record.Offset = record.Offset
			message.Record.CreatedAt = record.Timestamp
		}
	}
	for _, messages := range [][]Message{b.Matching, b.Excluded} {
		for i := range messages {
			message := &messages[i]
			b.s.Eventually(ctx, func() bool {
				const lookup = `
				SELECT id
				FROM error_records
				WHERE dlq_topic = $1
					AND partition = $2
					AND offset_num = $3;
`
				rec := &message.Record
				err := b.s.DB.QueryRow(ctx, lookup, rec.DLQTopic, rec.Partition, rec.Offset).Scan(&message.ID)
				if errors.Is(err, pgx.ErrNoRows) {
					return false
				}
				require.NoError(b.s, err, "read ingested record")

				return true
			}, "DLQ record is persisted")
			message.Record.ID = message.ID
		}
	}
}

func (b *DLQBatch) newMessage(service, cause string) Message {
	b.s.Helper()

	operationID := uuid.NewString()
	originTopic := "orders-" + service
	group := "consumer-" + service
	failure, err := json.Marshal(kafkaadapter.FailOpHeader{
		Type:             "critical",
		OperationType:    "CAPTURE",
		OriginTopic:      originTopic,
		OriginRetryTopic: b.retryTopic,
		OriginGroupID:    group,
		ServiceName:      service,
		Cause:            cause,
	})
	require.NoError(b.s, err)

	return Message{Record: domain.ErrorRecord{
		Topic:        originTopic,
		DLQTopic:     b.s.Config.Kafka.Consumers.Errors.Topic,
		RetryTopic:   b.retryTopic,
		SourceGroup:  group,
		ServiceName:  service,
		ErrorDetails: cause,
		Status:       domain.StatusPending,
		CreatedAt:    time.Now().UTC().Truncate(time.Millisecond),
		Key:          []byte(operationID),
		Payload:      fmt.Appendf(nil, "{\n  \"operation_id\": %q, \"amount\": 100, \"currency\": \"USD\"\n}", operationID),
		Headers: []domain.Header{
			{Key: "x-request-id", Value: []byte(operationID)},
			{Key: "x-tag", Value: []byte("first")},
			{Key: kafkaadapter.FailOpHeaderKey, Value: failure},
			{Key: "x-tag", Value: []byte("second")},
			{Key: "x-binary", Value: []byte{0, 255, 1}},
			{Key: "x-\xff", Value: []byte("binary key")},
			{Key: "x-null", Value: nil},
			{Key: "x-empty", Value: []byte{}},
			{Key: "error", Value: []byte(cause)},
			{Key: "retrying", Value: []byte(`{"counter":0}`)},
		},
	}}
}
