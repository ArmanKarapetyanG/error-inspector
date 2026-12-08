package kafka

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
)

// producerMetricsHook relies on franz-go calling Buffered before Unbuffered,
// including failures rejected before buffering, with a non-nil record context.
type producerMetricsHook struct{}

type produceStartKey struct{}

// Registration is lazy. OnceValue also preserves a registration panic for later calls.
//
//nolint:gochecknoglobals // All producer clients share these collectors.
var (
	produceCount    = sync.OnceValue(registerProduceCount)
	produceDuration = sync.OnceValue(registerProduceDuration)
)

// OnProduceRecordBuffered starts a monotonic timer independent of the message's
// Kafka timestamp, which may be supplied by the caller and is truncated by franz-go.
func (producerMetricsHook) OnProduceRecordBuffered(record *kgo.Record) {
	record.Context = context.WithValue(record.Context, produceStartKey{}, time.Now())
}

// OnProduceRecordUnbuffered records the final outcome before the delivery promise
// runs. Duration includes retries and waiting for producer buffer capacity.
func (producerMetricsHook) OnProduceRecordUnbuffered(record *kgo.Record, err error) {
	result := "success"
	if err != nil {
		result = "error"
	}
	produceCount().WithLabelValues(record.Topic, result).Inc()
	if startedAt, ok := record.Context.Value(produceStartKey{}).(time.Time); ok {
		produceDuration().WithLabelValues(record.Topic).Observe(time.Since(startedAt).Seconds())
	}
}

func registerProduceCount() *prometheus.CounterVec {
	counter := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "inspector_kafka_resend_total",
		Help: "Acknowledged and failed Kafka resend attempts.",
	}, []string{"topic", "result"})
	err := prometheus.Register(counter)
	if registered, ok := errors.AsType[prometheus.AlreadyRegisteredError](err); ok {
		existing, matchesType := registered.ExistingCollector.(*prometheus.CounterVec)
		if !matchesType {
			panic(fmt.Sprintf("inspector_kafka_resend_total: got %T, want *prometheus.CounterVec", registered.ExistingCollector))
		}

		return existing
	}
	if err != nil {
		panic(fmt.Errorf("registering inspector_kafka_resend_total: %w", err))
	}

	return counter
}

func registerProduceDuration() *prometheus.HistogramVec {
	histogram := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "inspector_kafka_resend_duration_seconds",
		Help:    "Time from buffering a resend until broker acknowledgement or failure.",
		Buckets: prometheus.DefBuckets,
	}, []string{"topic"})
	err := prometheus.Register(histogram)
	if registered, ok := errors.AsType[prometheus.AlreadyRegisteredError](err); ok {
		existing, matchesType := registered.ExistingCollector.(*prometheus.HistogramVec)
		if !matchesType {
			panic(fmt.Sprintf(
				"inspector_kafka_resend_duration_seconds: got %T, want *prometheus.HistogramVec",
				registered.ExistingCollector,
			))
		}

		return existing
	}
	if err != nil {
		panic(fmt.Errorf("registering inspector_kafka_resend_duration_seconds: %w", err))
	}

	return histogram
}
