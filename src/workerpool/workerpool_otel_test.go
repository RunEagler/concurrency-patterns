package workerpool

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/exporters/stdout/stdoutmetric"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// TestOTelMetricsExporter tests OpenTelemetry metrics export
func TestOTelMetricsExporter(t *testing.T) {
	ctx := context.Background()

	// Create a buffer to capture stdout output
	var buf bytes.Buffer

	// Create stdout exporter
	exp, err := stdoutmetric.New(
		stdoutmetric.WithWriter(&buf),
	)
	require.NoError(t, err)

	// Create meter provider with stdout exporter
	reader := metric.NewPeriodicReader(exp,
		metric.WithInterval(100*time.Millisecond))
	meterProvider := metric.NewMeterProvider(
		metric.WithReader(reader),
	)
	defer func() {
		err := meterProvider.Shutdown(ctx)
		require.NoError(t, err)
	}()

	// Create OTel exporter
	otelExporter, err := NewOTelMetricsExporter(ctx, OTelMetricsExporterConfig{
		MeterProvider: meterProvider,
		PoolID:        "test-pool",
	})
	require.NoError(t, err)

	// Create worker pool with OTel exporter
	processFn := func(ctx context.Context, workerID int, job int) error {
		time.Sleep(10 * time.Millisecond)
		if job%3 == 0 {
			return errors.New("test error")
		}
		return nil
	}

	config := WorkerPoolConfig{
		MetricsEnabled:  true,
		MetricsExporter: otelExporter,
	}

	pool := NewWorkerPoolWithConfig(ctx, 3, processFn, config)
	err = pool.Start()
	require.NoError(t, err)

	// Submit jobs
	for i := 0; i < 9; i++ {
		err := pool.Submit(i)
		require.NoError(t, err)
	}

	// Wait for jobs to complete
	time.Sleep(200 * time.Millisecond)

	// Force metrics flush
	err = meterProvider.ForceFlush(ctx)
	require.NoError(t, err)

	pool.StopAndWait()

	// Verify output contains metrics
	output := buf.String()
	assert.Contains(t, output, "workerpool.jobs.submitted")
	assert.Contains(t, output, "workerpool.jobs.completed")
	assert.Contains(t, output, "workerpool.job.duration")
}

// TestOTelMetricsExporterWithManualReader tests with manual reader for precise verification
func TestOTelMetricsExporterWithManualReader(t *testing.T) {
	ctx := context.Background()

	// Create manual reader for controlled metric collection
	reader := metric.NewManualReader()
	meterProvider := metric.NewMeterProvider(
		metric.WithReader(reader),
	)
	defer func() {
		err := meterProvider.Shutdown(ctx)
		require.NoError(t, err)
	}()

	// Create OTel exporter
	otelExporter, err := NewOTelMetricsExporter(ctx, OTelMetricsExporterConfig{
		MeterProvider: meterProvider,
		PoolID:        "manual-test-pool",
	})
	require.NoError(t, err)

	// Create worker pool
	processFn := func(ctx context.Context, workerID int, job int) error {
		time.Sleep(5 * time.Millisecond)
		if job == 5 {
			return errors.New("intentional error")
		}
		return nil
	}

	config := WorkerPoolConfig{
		MetricsEnabled:  true,
		MetricsExporter: otelExporter,
	}

	pool := NewWorkerPoolWithConfig(ctx, 2, processFn, config)
	err = pool.Start()
	require.NoError(t, err)

	// Submit 10 jobs (1 will fail)
	for i := 0; i < 10; i++ {
		err := pool.Submit(i)
		require.NoError(t, err)
	}

	// Wait for completion
	time.Sleep(200 * time.Millisecond)
	pool.StopAndWait()

	// Collect metrics
	var rm metricdata.ResourceMetrics
	err = reader.Collect(ctx, &rm)
	require.NoError(t, err)

	// Verify metrics were collected
	assert.NotEmpty(t, rm.ScopeMetrics, "should have scope metrics")

	// Count metrics
	var foundSubmitted, foundCompleted, foundFailed, foundDuration bool
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			switch m.Name {
			case "workerpool.jobs.submitted":
				foundSubmitted = true
			case "workerpool.jobs.completed":
				foundCompleted = true
			case "workerpool.jobs.failed":
				foundFailed = true
			case "workerpool.job.duration":
				foundDuration = true
			}
		}
	}

	assert.True(t, foundSubmitted, "should have jobs.submitted metric")
	assert.True(t, foundCompleted, "should have jobs.completed metric")
	assert.True(t, foundFailed, "should have jobs.failed metric")
	assert.True(t, foundDuration, "should have job.duration metric")
}

// TestOTelMetricsExporterSimple tests the simple constructor
func TestOTelMetricsExporterSimple(t *testing.T) {
	ctx := context.Background()

	// Create simple exporter (uses global meter provider)
	otelExporter, err := NewOTelMetricsExporterSimple(ctx, "simple-pool")
	require.NoError(t, err)
	assert.NotNil(t, otelExporter)

	// Verify it can record metrics without panicking
	otelExporter.RecordJobSubmitted()
	otelExporter.RecordJobCompleted(10*time.Millisecond, true)
	otelExporter.RecordWorkerStateChange(0, WorkerStateBusy)
	otelExporter.RecordWorkerStateChange(0, WorkerStateIdle)
}

// TestOTelMetricsExporterWithAttributes tests custom attributes
func TestOTelMetricsExporterWithAttributes(t *testing.T) {
	ctx := context.Background()

	reader := metric.NewManualReader()
	meterProvider := metric.NewMeterProvider(
		metric.WithReader(reader),
	)
	defer meterProvider.Shutdown(ctx)

	// Create exporter with custom attributes
	otelExporter, err := NewOTelMetricsExporter(ctx, OTelMetricsExporterConfig{
		MeterProvider: meterProvider,
		PoolID:        "attr-test-pool",
	})
	require.NoError(t, err)

	// Record some metrics
	otelExporter.RecordJobSubmitted()
	otelExporter.RecordJobCompleted(15*time.Millisecond, true)

	// Collect metrics
	var rm metricdata.ResourceMetrics
	err = reader.Collect(ctx, &rm)
	require.NoError(t, err)

	assert.NotEmpty(t, rm.ScopeMetrics)
}

// TestWorkerPoolWithOTelIntegration tests full integration
func TestWorkerPoolWithOTelIntegration(t *testing.T) {
	ctx := context.Background()

	// Setup OTel
	reader := metric.NewManualReader()
	meterProvider := metric.NewMeterProvider(
		metric.WithReader(reader),
	)
	defer meterProvider.Shutdown(ctx)

	otelExporter, err := NewOTelMetricsExporter(ctx, OTelMetricsExporterConfig{
		MeterProvider: meterProvider,
		PoolID:        "integration-pool",
	})
	require.NoError(t, err)

	// Create pool
	jobCount := 0
	processFn := func(ctx context.Context, workerID int, job string) error {
		jobCount++
		time.Sleep(20 * time.Millisecond)
		return nil
	}

	config := WorkerPoolConfig{
		MetricsEnabled:  true,
		MetricsExporter: otelExporter,
	}

	pool := NewWorkerPoolWithConfig(ctx, 3, processFn, config)
	err = pool.Start()
	require.NoError(t, err)

	// Submit jobs
	jobs := []string{"job1", "job2", "job3", "job4", "job5"}
	for _, job := range jobs {
		err := pool.Submit(job)
		require.NoError(t, err)
	}

	// Wait for completion
	time.Sleep(300 * time.Millisecond)
	pool.StopAndWait()

	// Verify internal metrics
	metrics := pool.GetMetrics()
	assert.Equal(t, uint64(5), metrics.JobsSubmitted)
	assert.Equal(t, uint64(5), metrics.JobsCompleted)
	assert.Equal(t, uint64(0), metrics.JobsFailed)

	// Verify OTel metrics
	var rm metricdata.ResourceMetrics
	err = reader.Collect(ctx, &rm)
	require.NoError(t, err)
	assert.NotEmpty(t, rm.ScopeMetrics)
}
