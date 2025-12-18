package workerpool

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// TestOTelTracingExporter tests the OpenTelemetry tracing exporter
func TestOTelTracingExporter(t *testing.T) {
	// Create an in-memory span exporter
	spanExporter := tracetest.NewInMemoryExporter()

	// Create a trace provider with the in-memory exporter
	tp := trace.NewTracerProvider(
		trace.WithSyncer(spanExporter),
	)

	// Create the tracing exporter
	tracingExporter, err := NewOTelTracingExporter(OTelTracingExporterConfig{
		TracerProvider: tp,
		PoolID:         "test-pool",
	})
	if err != nil {
		t.Fatalf("failed to create tracing exporter: %v", err)
	}

	ctx := context.Background()

	// Test job submit span
	submitCtx, submitSpan := tracingExporter.StartJobSubmitSpan(ctx, "test-pool")
	if submitSpan == nil {
		t.Fatal("expected submit span, got nil")
	}
	if submitCtx == nil {
		t.Fatal("expected submit context, got nil")
	}

	tracingExporter.EndJobSubmitSpan(submitSpan, 5, 6, nil)

	// Test job process span
	processCtx, processSpan := tracingExporter.StartJobProcessSpan(ctx, 1)
	if processSpan == nil {
		t.Fatal("expected process span, got nil")
	}
	if processCtx == nil {
		t.Fatal("expected process context, got nil")
	}

	tracingExporter.EndJobProcessSpan(processSpan, nil)

	// Flush spans and verify
	tp.ForceFlush(ctx)

	spans := spanExporter.GetSpans()
	if len(spans) != 2 {
		t.Fatalf("expected 2 spans, got %d", len(spans))
	}

	// Verify submit span
	submitSpanData := spans[0]
	if submitSpanData.Name != "workerpool.job.submit" {
		t.Errorf("expected span name 'workerpool.job.submit', got '%s'", submitSpanData.Name)
	}

	// Verify process span
	processSpanData := spans[1]
	if processSpanData.Name != "workerpool.job.process" {
		t.Errorf("expected span name 'workerpool.job.process', got '%s'", processSpanData.Name)
	}
}

// TestOTelTracingExporterWithError tests span recording with errors
func TestOTelTracingExporterWithError(t *testing.T) {
	spanExporter := tracetest.NewInMemoryExporter()
	tp := trace.NewTracerProvider(
		trace.WithSyncer(spanExporter),
	)

	tracingExporter, err := NewOTelTracingExporter(OTelTracingExporterConfig{
		TracerProvider: tp,
		PoolID:         "error-test-pool",
	})
	if err != nil {
		t.Fatalf("failed to create tracing exporter: %v", err)
	}

	ctx := context.Background()

	// Test submit span with error
	_, submitSpan := tracingExporter.StartJobSubmitSpan(ctx, "error-test-pool")
	submitErr := errors.New("submit failed")
	tracingExporter.EndJobSubmitSpan(submitSpan, 3, 3, submitErr)

	// Test process span with error
	_, processSpan := tracingExporter.StartJobProcessSpan(ctx, 2)
	processErr := errors.New("processing failed")
	tracingExporter.EndJobProcessSpan(processSpan, processErr)

	// Flush and verify
	tp.ForceFlush(ctx)

	spans := spanExporter.GetSpans()
	if len(spans) != 2 {
		t.Fatalf("expected 2 spans, got %d", len(spans))
	}

	// Verify both spans have error status
	for i, span := range spans {
		if span.Status.Code.String() != "Error" {
			t.Errorf("span %d: expected error status, got %s", i, span.Status.Code.String())
		}
	}
}

// TestNoopTracingExporter tests that the noop exporter does nothing
func TestNoopTracingExporter(t *testing.T) {
	noop := NewNoopTracingExporter()

	ctx := context.Background()

	// All methods should be safe to call and do nothing
	submitCtx, submitSpan := noop.StartJobSubmitSpan(ctx, "test")
	if submitCtx != ctx {
		t.Error("noop should return original context")
	}

	noop.EndJobSubmitSpan(submitSpan, 0, 0, nil)

	processCtx, processSpan := noop.StartJobProcessSpan(ctx, 1)
	if processCtx != ctx {
		t.Error("noop should return original context")
	}

	noop.EndJobProcessSpan(processSpan, nil)

	// Should not panic
}

// TestWorkerPoolWithTracingIntegration tests WorkerPool with tracing enabled
func TestWorkerPoolWithTracingIntegration(t *testing.T) {
	spanExporter := tracetest.NewInMemoryExporter()
	tp := trace.NewTracerProvider(
		trace.WithSyncer(spanExporter),
	)

	tracingExporter, err := NewOTelTracingExporter(OTelTracingExporterConfig{
		TracerProvider: tp,
		PoolID:         "integration-test-pool",
	})
	if err != nil {
		t.Fatalf("failed to create tracing exporter: %v", err)
	}

	ctx := context.Background()
	processFn := func(ctx context.Context, workerID int, job int) error {
		time.Sleep(10 * time.Millisecond)
		if job == 3 {
			return errors.New("job 3 failed")
		}
		return nil
	}

	// Create worker pool with tracing enabled
	config := WorkerPoolConfig{
		TracingEnabled:  true,
		TracingExporter: tracingExporter,
	}

	wp := NewWorkerPoolWithConfig(ctx, 2, processFn, config)

	// Start the pool
	err = wp.Start()
	if err != nil {
		t.Fatalf("failed to start worker pool: %v", err)
	}

	// Submit jobs
	for i := 1; i <= 5; i++ {
		err := wp.Submit(i)
		if err != nil {
			t.Errorf("failed to submit job %d: %v", i, err)
		}
	}

	// Wait a bit for jobs to process
	time.Sleep(200 * time.Millisecond)

	// Stop the pool
	wp.StopAndWait()

	// Flush traces
	tp.ForceFlush(ctx)

	// Verify traces were recorded
	spans := spanExporter.GetSpans()
	if len(spans) < 5 {
		t.Errorf("expected at least 5 spans (submit + process), got %d", len(spans))
	}

	// Count span types
	submitSpans := 0
	processSpans := 0
	for _, span := range spans {
		switch span.Name {
		case "workerpool.job.submit":
			submitSpans++
		case "workerpool.job.process":
			processSpans++
		}
	}

	if submitSpans != 5 {
		t.Errorf("expected 5 submit spans, got %d", submitSpans)
	}
	if processSpans != 5 {
		t.Errorf("expected 5 process spans, got %d", processSpans)
	}
}

// TestWorkerPoolTracingDisabled tests that tracing can be disabled
func TestWorkerPoolTracingDisabled(t *testing.T) {
	ctx := context.Background()
	processFn := func(ctx context.Context, workerID int, job int) error {
		return nil
	}

	// Create worker pool with tracing disabled (default)
	config := WorkerPoolConfig{
		TracingEnabled:  false,
		TracingExporter: NewNoopTracingExporter(),
	}

	wp := NewWorkerPoolWithConfig(ctx, 2, processFn, config)

	err := wp.Start()
	if err != nil {
		t.Fatalf("failed to start worker pool: %v", err)
	}

	// Submit jobs
	for i := 1; i <= 3; i++ {
		err := wp.Submit(i)
		if err != nil {
			t.Errorf("failed to submit job %d: %v", i, err)
		}
	}

	time.Sleep(100 * time.Millisecond)
	wp.StopAndWait()

	// Should complete without errors even with tracing disabled
}

// TestTracingAndMetricsCoexistence tests that tracing and metrics can work together
func TestTracingAndMetricsCoexistence(t *testing.T) {
	spanExporter := tracetest.NewInMemoryExporter()
	tp := trace.NewTracerProvider(
		trace.WithSyncer(spanExporter),
	)

	tracingExporter, err := NewOTelTracingExporter(OTelTracingExporterConfig{
		TracerProvider: tp,
		PoolID:         "coexistence-test-pool",
	})
	if err != nil {
		t.Fatalf("failed to create tracing exporter: %v", err)
	}

	ctx := context.Background()
	processFn := func(ctx context.Context, workerID int, job int) error {
		time.Sleep(10 * time.Millisecond)
		return nil
	}

	// Create worker pool with both metrics and tracing enabled
	config := WorkerPoolConfig{
		MetricsEnabled:  true,
		TracingEnabled:  true,
		TracingExporter: tracingExporter,
	}

	wp := NewWorkerPoolWithConfig(ctx, 2, processFn, config)

	err = wp.Start()
	if err != nil {
		t.Fatalf("failed to start worker pool: %v", err)
	}

	// Submit jobs
	for i := 1; i <= 3; i++ {
		err := wp.Submit(i)
		if err != nil {
			t.Errorf("failed to submit job %d: %v", i, err)
		}
	}

	time.Sleep(100 * time.Millisecond)
	wp.StopAndWait()

	// Verify metrics
	if wp.metrics == nil {
		t.Fatal("metrics should be initialized")
	}

	if wp.metrics.jobsSubmitted.Load() != 3 {
		t.Errorf("expected 3 jobs submitted, got %d", wp.metrics.jobsSubmitted.Load())
	}

	// Verify traces
	tp.ForceFlush(ctx)
	spans := spanExporter.GetSpans()
	if len(spans) < 3 {
		t.Errorf("expected at least 3 spans, got %d", len(spans))
	}
}
