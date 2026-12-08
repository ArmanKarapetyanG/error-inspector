// Package tracing configures OpenTelemetry with W3C trace-context propagation.
package tracing

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
)

// W3C trace-context header names carried in Kafka record headers.
const (
	HeaderTraceParent = "traceparent"
	HeaderTraceState  = "tracestate"
)

// Config selects the OTLP/HTTP collector. Disabled keeps propagation but exports nothing.
type Config struct {
	Disabled  bool   `yaml:"disabled" env:"DISABLED"`
	ServerURL string `yaml:"serverURL" env:"SERVER_URL"`
}

// Service identifies this process in exported spans.
type Service struct {
	Name, Version, Environment string
}

// Setup installs the global propagator and, unless disabled, a batching OTLP
// exporter. The returned function flushes and stops the exporter.
func Setup(ctx context.Context, cfg Config, service Service) (func(context.Context) error, error) {
	otel.SetTextMapPropagator(propagation.TraceContext{})
	if cfg.Disabled {
		return func(context.Context) error { return nil }, nil
	}
	exporter, err := otlptracehttp.New(ctx, otlptracehttp.WithEndpointURL(cfg.ServerURL))
	if err != nil {
		return nil, fmt.Errorf("create OTLP exporter: %w", err)
	}
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter),
		sdktrace.WithResource(resource.NewSchemaless(
			semconv.ServiceName(service.Name),
			semconv.ServiceVersion(service.Version),
			semconv.DeploymentEnvironment(service.Environment),
		)),
	)
	otel.SetTracerProvider(provider)

	return provider.Shutdown, nil
}
