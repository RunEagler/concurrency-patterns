package workerpool

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// TracingExporter defines the interface for exporting tracing telemetry from WorkerPool.
// Implementations of this interface can send trace data to various backends (e.g., Jaeger, Zipkin).
type TracingExporter interface {
	// StartJobSubmitSpan starts a span for job submission.
	// Returns a new context with the span and the span itself.
	StartJobSubmitSpan(ctx context.Context, poolID string) (context.Context, trace.Span)

	// EndJobSubmitSpan ends the job submission span with queue depth information.
	EndJobSubmitSpan(span trace.Span, queueDepthBefore, queueDepthAfter int, err error)

	// StartJobProcessSpan starts a span for job processing.
	// Returns a new context with the span and the span itself.
	StartJobProcessSpan(ctx context.Context, workerID int) (context.Context, trace.Span)

	// EndJobProcessSpan ends the job processing span with result information.
	EndJobProcessSpan(span trace.Span, err error)
}

// NoopTracingExporter is a no-op implementation of TracingExporter.
// It does nothing and is used when tracing is disabled.
type NoopTracingExporter struct{}

var _ TracingExporter = (*NoopTracingExporter)(nil)

// NewNoopTracingExporter creates a new NoopTracingExporter.
func NewNoopTracingExporter() *NoopTracingExporter {
	return &NoopTracingExporter{}
}

// StartJobSubmitSpan does nothing and returns the original context and a no-op span.
func (e *NoopTracingExporter) StartJobSubmitSpan(ctx context.Context, poolID string) (context.Context, trace.Span) {
	return ctx, trace.SpanFromContext(ctx)
}

// EndJobSubmitSpan does nothing.
func (e *NoopTracingExporter) EndJobSubmitSpan(span trace.Span, queueDepthBefore, queueDepthAfter int, err error) {
}

// StartJobProcessSpan does nothing and returns the original context and a no-op span.
func (e *NoopTracingExporter) StartJobProcessSpan(ctx context.Context, workerID int) (context.Context, trace.Span) {
	return ctx, trace.SpanFromContext(ctx)
}

// EndJobProcessSpan does nothing.
func (e *NoopTracingExporter) EndJobProcessSpan(span trace.Span, err error) {
}

// OTelTracingExporter exports WorkerPool traces to OpenTelemetry.
// It implements the TracingExporter interface and provides integration
// with OpenTelemetry tracing collection and export.
type OTelTracingExporter struct {
	tracer trace.Tracer

	// Attributes for this pool instance
	poolAttributes []attribute.KeyValue
}

var _ TracingExporter = (*OTelTracingExporter)(nil)

// OTelTracingExporterConfig holds configuration for the OpenTelemetry tracing exporter.
type OTelTracingExporterConfig struct {
	// TracerProvider to use. If nil, uses the global tracer provider.
	TracerProvider trace.TracerProvider

	// TracerName is the name of the tracer (instrumentation scope).
	// Default: "concurrency-patterns/workerpool"
	TracerName string

	// PoolID is an optional identifier for this pool instance.
	// Useful when running multiple pools and wanting to distinguish their traces.
	PoolID string

	// AdditionalAttributes are extra attributes to add to all spans.
	AdditionalAttributes []attribute.KeyValue
}

// NewOTelTracingExporter creates a new OpenTelemetry tracing exporter for WorkerPool.
func NewOTelTracingExporter(config OTelTracingExporterConfig) (*OTelTracingExporter, error) {
	// Use global tracer provider if not specified
	tracerProvider := config.TracerProvider
	if tracerProvider == nil {
		tracerProvider = otel.GetTracerProvider()
	}

	// Set default tracer name
	tracerName := config.TracerName
	if tracerName == "" {
		tracerName = "concurrency-patterns/workerpool"
	}

	tracer := tracerProvider.Tracer(tracerName)

	// Create base attributes
	poolAttributes := []attribute.KeyValue{}
	if config.PoolID != "" {
		poolAttributes = append(poolAttributes, attribute.String("pool.id", config.PoolID))
	}
	poolAttributes = append(poolAttributes, config.AdditionalAttributes...)

	return &OTelTracingExporter{
		tracer:         tracer,
		poolAttributes: poolAttributes,
	}, nil
}

// StartJobSubmitSpan starts a span for job submission.
func (e *OTelTracingExporter) StartJobSubmitSpan(ctx context.Context, poolID string) (context.Context, trace.Span) {
	attrs := append([]attribute.KeyValue{}, e.poolAttributes...)
	if poolID != "" {
		attrs = append(attrs, attribute.String("pool.id", poolID))
	}

	ctx, span := e.tracer.Start(ctx, "workerpool.job.submit",
		trace.WithAttributes(attrs...),
		trace.WithSpanKind(trace.SpanKindInternal),
	)

	return ctx, span
}

// EndJobSubmitSpan ends the job submission span.
func (e *OTelTracingExporter) EndJobSubmitSpan(span trace.Span, queueDepthBefore, queueDepthAfter int, err error) {
	if !span.IsRecording() {
		return
	}

	// Add queue depth attributes
	span.SetAttributes(
		attribute.Int("queue.depth.before", queueDepthBefore),
		attribute.Int("queue.depth.after", queueDepthAfter),
	)

	// Record error if present
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	} else {
		span.SetStatus(codes.Ok, "job submitted successfully")
		span.AddEvent("job.queued")
	}

	span.End()
}

// StartJobProcessSpan starts a span for job processing.
func (e *OTelTracingExporter) StartJobProcessSpan(ctx context.Context, workerID int) (context.Context, trace.Span) {
	attrs := append([]attribute.KeyValue{}, e.poolAttributes...)
	attrs = append(attrs, attribute.Int("worker.id", workerID))

	ctx, span := e.tracer.Start(ctx, "workerpool.job.process",
		trace.WithAttributes(attrs...),
		trace.WithSpanKind(trace.SpanKindInternal),
	)

	span.AddEvent("job.processing.start")

	return ctx, span
}

// EndJobProcessSpan ends the job processing span.
func (e *OTelTracingExporter) EndJobProcessSpan(span trace.Span, err error) {
	if !span.IsRecording() {
		return
	}

	// Record result
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		span.SetAttributes(attribute.String("process.result", "failed"))
		span.AddEvent("job.processing.failed")
	} else {
		span.SetStatus(codes.Ok, "job processed successfully")
		span.SetAttributes(attribute.String("process.result", "success"))
		span.AddEvent("job.processing.complete")
	}

	span.End()
}

// NewOTelTracingExporterSimple creates a simple OTel tracing exporter with default configuration.
// This is a convenience function for quick setup.
func NewOTelTracingExporterSimple(poolID string) (*OTelTracingExporter, error) {
	return NewOTelTracingExporter(OTelTracingExporterConfig{
		PoolID: poolID,
	})
}
