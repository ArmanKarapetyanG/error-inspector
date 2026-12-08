// Command seed publishes sample failed messages to the dead-letter topic so a
// fresh local stack has something to inspect, resend and group.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	kafkaadapter "github.com/ArmanKarapetyanG/error-inspector/internal/adapters/kafka"
)

type failure struct {
	service, retryTopic, operation, cause string
}

func main() {
	brokers := flag.String("brokers", envOr("KAFKA_HOSTS", "localhost:19094"), "comma-separated seed brokers")
	topic := flag.String("topic", "errors", "dead-letter topic")
	count := flag.Int("count", 60, "messages to publish")
	flag.Parse()

	if err := run(strings.Split(*brokers, ","), *topic, *count); err != nil {
		log.Fatal(err)
	}
}

func run(brokers []string, topic string, count int) error {
	const timeout = 30 * time.Second

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ClientID("error-inspector-seed"))
	if err != nil {
		return err
	}
	defer client.Close()

	failures := []failure{
		{"payments", "payments", "CAPTURE", "card issuer timeout after 3 attempts"},
		{"payments", "payments", "REFUND", "duplicate key value violates unique constraint \"refunds_pkey\""},
		{"orders", "orders", "CREATE_ORDER", "inventory service returned 503"},
		{"orders", "orders", "CANCEL_ORDER", "json: cannot unmarshal string into field amount of type int64"},
		{"notifications", "notifications", "SEND_EMAIL", "smtp: 451 temporary local problem"},
	}
	records := make([]*kgo.Record, 0, count)
	for i := range count {
		f := failures[rand.IntN(len(failures))] //nolint:gosec // Demo data.
		record, buildErr := newRecord(topic, f, i)
		if buildErr != nil {
			return buildErr
		}
		records = append(records, record)
	}
	if err = client.ProduceSync(ctx, records...).FirstErr(); err != nil {
		return fmt.Errorf("publish to %s: %w", topic, err)
	}
	log.Printf("published %d failed messages to %q", count, topic)

	return nil
}

func newRecord(topic string, f failure, sequence int) (*kgo.Record, error) {
	id := uuid.NewString()
	failOp, err := json.Marshal(kafkaadapter.FailOpHeader{
		Type:             "critical",
		OperationType:    f.operation,
		OriginTopic:      f.retryTopic,
		OriginRetryTopic: f.retryTopic,
		OriginGroupID:    f.service + "-consumer",
		ServiceName:      f.service,
		Cause:            f.cause,
	})
	if err != nil {
		return nil, err
	}
	payload, err := json.Marshal(map[string]any{
		"operation_id": id,
		"operation":    f.operation,
		"amount":       100 + sequence,
		"currency":     []string{"USD", "EUR", "AED"}[sequence%3],
		"customer":     map[string]any{"id": 1000 + sequence%7, "tier": []string{"basic", "pro"}[sequence%2]},
	})
	if err != nil {
		return nil, err
	}

	return &kgo.Record{
		Topic: topic,
		Key:   []byte(id),
		Value: payload,
		Headers: []kgo.RecordHeader{
			{Key: "x-request-id", Value: []byte(id)},
			{Key: kafkaadapter.FailOpHeaderKey, Value: failOp},
			{Key: "error", Value: []byte(f.cause)},
			{Key: "retrying", Value: []byte(`{"counter":3}`)},
		},
	}, nil
}

func envOr(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}

	return fallback
}
