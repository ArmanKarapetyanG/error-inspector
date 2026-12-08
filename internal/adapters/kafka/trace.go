package kafka

import (
	"context"
	"strconv"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

const tracerName = "github.com/ArmanKarapetyanG/error-inspector/internal/adapters/kafka"

// headerCarrier adapts Kafka record headers to the propagation API.
// Get returns the last value of a repeated header; Set replaces every value.
type headerCarrier struct {
	headers *[]kgo.RecordHeader
}

func (c headerCarrier) Get(key string) string {
	for i := len(*c.headers) - 1; i >= 0; i-- {
		if (*c.headers)[i].Key == key {
			return string((*c.headers)[i].Value)
		}
	}

	return ""
}

// Set builds a new slice: the input may alias bytes owned by the caller.
func (c headerCarrier) Set(key, value string) {
	kept := make([]kgo.RecordHeader, 0, len(*c.headers)+1)
	for _, header := range *c.headers {
		if header.Key != key {
			kept = append(kept, header)
		}
	}
	*c.headers = append(kept, kgo.RecordHeader{Key: key, Value: []byte(value)})
}

func (c headerCarrier) Keys() []string {
	keys := make([]string, 0, len(*c.headers))
	for _, header := range *c.headers {
		keys = append(keys, header.Key)
	}

	return keys
}

func messagingAttributes(clientID string, record *kgo.Record, operation string) []attribute.KeyValue {
	return []attribute.KeyValue{
		attribute.String("messaging.system", "kafka"),
		attribute.String("messaging.destination.name", record.Topic),
		attribute.String("messaging.operation", operation),
		attribute.String("messaging.client_id", clientID),
		attribute.Int("messaging.message.body.size", len(record.Key)+len(record.Value)),
	}
}

// startConsumerSpan continues the trace carried by the record, when there is one.
func startConsumerSpan(ctx context.Context, clientID string, record *kgo.Record) (context.Context, trace.Span) {
	headers := record.Headers
	ctx = otel.GetTextMapPropagator().Extract(ctx, headerCarrier{headers: &headers})

	return otel.Tracer(tracerName).Start(ctx, record.Topic+" process",
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(messagingAttributes(clientID, record, "process")...),
		trace.WithAttributes(
			attribute.Int("messaging.kafka.destination.partition", int(record.Partition)),
			attribute.Int64("messaging.kafka.message.offset", record.Offset),
		),
	)
}

type producerTraceHook struct {
	clientID string
}

type producerSpanKey struct{}

// OnProduceRecordBuffered starts a span owned by this attempt. The stored
// message's own trace context is the parent, so a resend joins the trace of
// the operation that failed. Cancellation and other context values are preserved.
func (h producerTraceHook) OnProduceRecordBuffered(record *kgo.Record) {
	propagator := otel.GetTextMapPropagator()
	ctx := propagator.Extract(record.Context, headerCarrier{headers: &record.Headers})
	ctx, span := otel.Tracer(tracerName).Start(ctx, record.Topic+" publish",
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(messagingAttributes(h.clientID, record, "publish")...),
	)
	// Without a valid span the original headers stay intact for replay without tracing.
	if span.SpanContext().IsValid() {
		propagator.Inject(ctx, headerCarrier{headers: &record.Headers})
	}
	record.Context = context.WithValue(ctx, producerSpanKey{}, span)
}

// OnProduceRecordUnbuffered records the delivery outcome and ends the span
// owned by this attempt. Caller-owned spans are untouched.
func (producerTraceHook) OnProduceRecordUnbuffered(record *kgo.Record, err error) {
	span, ok := record.Context.Value(producerSpanKey{}).(trace.Span)
	if !ok {
		return
	}
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	} else {
		span.SetAttributes(
			attribute.String("messaging.message.id", strconv.FormatInt(record.Offset, 10)),
			attribute.Int("messaging.kafka.destination.partition", int(record.Partition)),
		)
	}
	span.End()
}
