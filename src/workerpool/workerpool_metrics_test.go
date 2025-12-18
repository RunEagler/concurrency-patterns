package workerpool

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// TestWorkerPoolMetricsBasic tests basic metrics collection
func TestWorkerPoolMetricsBasic(t *testing.T) {
	ctx := context.Background()

	processFn := func(ctx context.Context, workerID int, job int) error {
		time.Sleep(10 * time.Millisecond)
		if job%2 == 0 {
			return errors.New("even job error")
		}
		return nil
	}

	config := WorkerPoolConfig{
		MetricsEnabled: true,
	}

	pool := NewWorkerPoolWithConfig(ctx, 3, processFn, config)
	err := pool.Start()
	assert.NoError(t, err)

	// Submit 10 jobs (5 will fail, 5 will succeed)
	for i := 0; i < 10; i++ {
		err := pool.Submit(i)
		assert.NoError(t, err)
	}

	// Wait for jobs to complete
	time.Sleep(200 * time.Millisecond)

	metrics := pool.GetMetrics()

	assert.Equal(t, uint64(10), metrics.JobsSubmitted, "should have 10 submitted jobs")
	assert.Equal(t, uint64(5), metrics.JobsCompleted, "should have 5 completed jobs")
	assert.Equal(t, uint64(5), metrics.JobsFailed, "should have 5 failed jobs")
	assert.Equal(t, 3, metrics.TotalWorkers, "should have 3 total workers")
	assert.GreaterOrEqual(t, metrics.Latency.Avg, 10*time.Millisecond, "average latency should be at least 10ms")

	pool.StopAndWait()
}

// TestWorkerPoolMetricsDisabled tests that metrics are disabled by default
func TestWorkerPoolMetricsDisabled(t *testing.T) {
	ctx := context.Background()

	processFn := func(ctx context.Context, workerID int, job int) error {
		return nil
	}

	// Use default config (metrics disabled)
	pool := NewWorkerPool(ctx, 3, processFn)
	err := pool.Start()
	assert.NoError(t, err)

	err = pool.Submit(1)
	assert.NoError(t, err)

	time.Sleep(50 * time.Millisecond)

	metrics := pool.GetMetrics()

	// Should return zero values except for basic info
	assert.Equal(t, uint64(0), metrics.JobsSubmitted)
	assert.Equal(t, uint64(0), metrics.JobsCompleted)
	assert.Equal(t, 3, metrics.TotalWorkers)

	pool.StopAndWait()
}

// TestWorkerPoolWorkerStates tests worker state tracking
func TestWorkerPoolWorkerStates(t *testing.T) {
	ctx := context.Background()

	started := make(chan struct{})
	processFn := func(ctx context.Context, workerID int, job int) error {
		started <- struct{}{}
		time.Sleep(100 * time.Millisecond)
		return nil
	}

	config := WorkerPoolConfig{
		MetricsEnabled: true,
	}

	pool := NewWorkerPoolWithConfig(ctx, 3, processFn, config)
	err := pool.Start()
	assert.NoError(t, err)

	// Initially all workers should be idle
	assert.Equal(t, 3, pool.GetIdleWorkerCount())
	assert.Equal(t, 0, pool.GetBusyWorkerCount())

	// Submit a job
	err = pool.Submit(1)
	assert.NoError(t, err)

	// Wait for job to start
	<-started

	// Now one worker should be busy
	time.Sleep(10 * time.Millisecond)
	busyCount := pool.GetBusyWorkerCount()
	idleCount := pool.GetIdleWorkerCount()
	assert.Equal(t, 1, busyCount, "should have 1 busy worker")
	assert.Equal(t, 2, idleCount, "should have 2 idle workers")

	// Check worker statuses
	statuses := pool.GetWorkerStatuses()
	assert.Len(t, statuses, 3)

	busyWorkers := 0
	for _, status := range statuses {
		if status.State == WorkerStateBusy {
			busyWorkers++
		}
	}
	assert.Equal(t, 1, busyWorkers)

	pool.StopAndWait()
}

// TestWorkerPoolLatencyStats tests latency statistics calculation
func TestWorkerPoolLatencyStats(t *testing.T) {
	ctx := context.Background()

	processFn := func(ctx context.Context, workerID int, job int) error {
		// Different latencies for different jobs
		time.Sleep(time.Duration(job) * time.Millisecond)
		return nil
	}

	config := WorkerPoolConfig{
		MetricsEnabled: true,
	}

	pool := NewWorkerPoolWithConfig(ctx, 3, processFn, config)
	err := pool.Start()
	assert.NoError(t, err)

	// Submit jobs with varying latencies: 10ms, 20ms, 30ms, 40ms, 50ms
	for i := 10; i <= 50; i += 10 {
		err := pool.Submit(i)
		assert.NoError(t, err)
	}

	// Wait for completion
	time.Sleep(300 * time.Millisecond)

	latency := pool.GetLatencyStats()

	assert.Equal(t, uint64(5), latency.Count, "should have 5 latency measurements")
	assert.GreaterOrEqual(t, latency.Min, 10*time.Millisecond, "min latency should be at least 10ms")
	assert.LessOrEqual(t, latency.Max, 60*time.Millisecond, "max latency should be at most 60ms")
	assert.Greater(t, latency.Avg, time.Duration(0), "average latency should be positive")
	assert.Greater(t, latency.P50, time.Duration(0), "P50 should be positive")
	assert.Greater(t, latency.P95, time.Duration(0), "P95 should be positive")

	pool.StopAndWait()
}

// TestWorkerPoolThroughput tests throughput calculation
func TestWorkerPoolThroughput(t *testing.T) {
	ctx := context.Background()

	processFn := func(ctx context.Context, workerID int, job int) error {
		time.Sleep(10 * time.Millisecond)
		return nil
	}

	config := WorkerPoolConfig{
		MetricsEnabled: true,
	}

	pool := NewWorkerPoolWithConfig(ctx, 5, processFn, config)
	err := pool.Start()
	assert.NoError(t, err)

	// Get initial throughput (establishes baseline)
	_ = pool.GetThroughput()

	// Submit 20 jobs
	for i := 0; i < 20; i++ {
		err := pool.Submit(i)
		assert.NoError(t, err)
	}

	// Wait for jobs to process
	time.Sleep(200 * time.Millisecond)

	// Get throughput after some processing
	throughput := pool.GetThroughput()
	assert.Greater(t, throughput.TotalCompleted, uint64(0), "should have completed some jobs")
	assert.Equal(t, uint64(0), throughput.TotalFailed, "should have no failed jobs")

	// Since jobs are being completed, throughput should be calculated
	if throughput.TotalCompleted > 0 && throughput.TotalFailed == 0 {
		assert.InDelta(t, 1.0, throughput.SuccessRate, 0.01, "success rate should be close to 100%")
	}

	// Wait for all jobs to finish
	time.Sleep(200 * time.Millisecond)

	finalMetrics := pool.GetMetrics()
	assert.Equal(t, uint64(20), finalMetrics.JobsCompleted, "all jobs should complete successfully")

	pool.StopAndWait()
}

// TestWorkerPoolWithStructuredLogging tests structured logging with slog
func TestWorkerPoolWithStructuredLogging(t *testing.T) {
	ctx := context.Background()

	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{
		Level: slog.LevelDebug,
	}))

	processFn := func(ctx context.Context, workerID int, job int) error {
		if job == 2 {
			return errors.New("test error")
		}
		return nil
	}

	config := WorkerPoolConfig{
		MetricsEnabled: true,
		Logger:         logger,
	}

	pool := NewWorkerPoolWithConfig(ctx, 2, processFn, config)
	err := pool.Start()
	assert.NoError(t, err)

	// Submit a few jobs
	pool.Submit(1)
	pool.Submit(2) // This one will fail
	pool.Submit(3)

	time.Sleep(100 * time.Millisecond)
	pool.StopAndWait()

	logs := buf.String()
	assert.Contains(t, logs, "starting worker pool", "should log pool startup")
	assert.Contains(t, logs, "worker started", "should log worker startup")
	assert.Contains(t, logs, "job processing failed", "should log job failure")
	assert.Contains(t, logs, "stopping worker pool", "should log pool shutdown")
}

// MockMetricsExporter is a mock implementation for testing
type MockMetricsExporter struct {
	submitted          atomic.Int64
	completed          atomic.Int64
	failed             atomic.Int64
	workerStateChanges atomic.Int64
	queueDepthCalls    atomic.Int64
}

func (m *MockMetricsExporter) RecordJobSubmitted() {
	m.submitted.Add(1)
}

func (m *MockMetricsExporter) RecordJobCompleted(latency time.Duration, success bool) {
	if success {
		m.completed.Add(1)
	} else {
		m.failed.Add(1)
	}
}

func (m *MockMetricsExporter) RecordWorkerStateChange(workerID int, state WorkerState) {
	m.workerStateChanges.Add(1)
}

func (m *MockMetricsExporter) RecordQueueDepth(depth int) {
	m.queueDepthCalls.Add(1)
}

// TestWorkerPoolWithMetricsExporter tests custom metrics exporter
func TestWorkerPoolWithMetricsExporter(t *testing.T) {
	ctx := context.Background()
	mockExporter := &MockMetricsExporter{}

	processFn := func(ctx context.Context, workerID int, job int) error {
		time.Sleep(10 * time.Millisecond)
		if job%2 == 0 {
			return errors.New("even error")
		}
		return nil
	}

	config := WorkerPoolConfig{
		MetricsEnabled:  true,
		MetricsExporter: mockExporter,
	}

	pool := NewWorkerPoolWithConfig(ctx, 3, processFn, config)
	err := pool.Start()
	assert.NoError(t, err)

	// Submit 10 jobs
	for i := 0; i < 10; i++ {
		err := pool.Submit(i)
		assert.NoError(t, err)
	}

	time.Sleep(200 * time.Millisecond)

	assert.Equal(t, int64(10), mockExporter.submitted.Load(), "should record 10 submissions")
	assert.Equal(t, int64(5), mockExporter.completed.Load(), "should record 5 completions")
	assert.Equal(t, int64(5), mockExporter.failed.Load(), "should record 5 failures")
	assert.Greater(t, mockExporter.workerStateChanges.Load(), int64(0), "should record worker state changes")
	assert.Greater(t, mockExporter.queueDepthCalls.Load(), int64(0), "should record queue depth")

	pool.StopAndWait()
}

// TestWorkerPoolBackwardCompatibility tests that old API still works
func TestWorkerPoolBackwardCompatibility(t *testing.T) {
	ctx := context.Background()

	var successCount atomic.Int32
	var errorCount atomic.Int32

	processFn := func(ctx context.Context, workerID int, job int) error {
		if job%2 == 0 {
			return errors.New("error")
		}
		return nil
	}

	// Use old constructor
	pool := NewWorkerPool(ctx, 3, processFn)

	// Use old SetOnError and SetOnSuccess methods
	pool.SetOnError(func(err error) {
		errorCount.Add(1)
	})
	pool.SetOnSuccess(func() {
		successCount.Add(1)
	})

	err := pool.Start()
	assert.NoError(t, err)

	for i := 0; i < 10; i++ {
		err := pool.Submit(i)
		assert.NoError(t, err)
	}

	time.Sleep(100 * time.Millisecond)
	pool.StopAndWait()

	assert.Equal(t, int32(5), successCount.Load())
	assert.Equal(t, int32(5), errorCount.Load())
}

// TestLatencyHistogramPercentiles tests percentile calculation accuracy
func TestLatencyHistogramPercentiles(t *testing.T) {
	hist := newLatencyHistogram()

	// Add measurements in different buckets
	hist.record(500 * time.Microsecond) // Bucket 0: <1ms
	hist.record(5 * time.Millisecond)   // Bucket 1: <10ms
	hist.record(50 * time.Millisecond)  // Bucket 2: <100ms
	hist.record(500 * time.Millisecond) // Bucket 3: <1s
	hist.record(5 * time.Second)        // Bucket 4: <10s

	stats := hist.getStats()

	assert.Equal(t, uint64(5), stats.Count)
	assert.Equal(t, 500*time.Microsecond, stats.Min)
	assert.Equal(t, 5*time.Second, stats.Max)
	assert.Greater(t, stats.P50, time.Duration(0))
	assert.Greater(t, stats.P95, time.Duration(0))
	assert.Greater(t, stats.P99, time.Duration(0))
}

// TestWorkerPoolQueueDepth tests queue depth tracking
func TestWorkerPoolQueueDepth(t *testing.T) {
	ctx := context.Background()

	// Slow processing to build up queue
	processFn := func(ctx context.Context, workerID int, job int) error {
		time.Sleep(100 * time.Millisecond)
		return nil
	}

	config := WorkerPoolConfig{
		MetricsEnabled: true,
	}

	pool := NewWorkerPoolWithConfig(ctx, 2, processFn, config)
	err := pool.Start()
	assert.NoError(t, err)

	// Submit many jobs quickly to build up queue
	for i := 0; i < 10; i++ {
		err := pool.Submit(i)
		assert.NoError(t, err)
	}

	// Check queue depth immediately
	metrics := pool.GetMetrics()
	assert.Greater(t, metrics.JobsInQueue, 0, "should have jobs in queue")

	pool.StopAndWait()
}
