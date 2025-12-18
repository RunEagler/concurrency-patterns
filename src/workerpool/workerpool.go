package workerpool

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"concurrency-patterns/internal"

	"go.opentelemetry.io/otel/trace"
)

// WorkerPool manages a pool of workers using runners.
// The Submit method is thread-safe and can be called from multiple goroutines.
// Start and Stop methods should be called from a single controlling goroutine.
type WorkerPool[T any] struct {
	ctx       context.Context
	cancel    context.CancelFunc
	wg        *sync.WaitGroup
	mu        sync.RWMutex
	workers   []*internal.Runner
	jobs      chan T
	processFn func(ctx context.Context, workerID int, job T) error
	size      int
	started   atomic.Bool
	stopped   atomic.Bool

	// Observability fields
	metrics         *WorkerMetrics
	metricsEnabled  bool
	exporter        MetricsExporter
	tracingEnabled  bool
	tracingExporter TracingExporter
	logger          *slog.Logger
	submitTimeout   time.Duration

	// Callbacks (backward compatibility)
	OnError   func(error)
	OnSuccess func()
}

const (
	defaultSubmitTimeout = 5 * time.Second
)

// NewWorkerPool creates a new worker pool with the specified number of workers.
// Uses default configuration with metrics and logging disabled.
// For advanced observability features, use NewWorkerPoolWithConfig.
func NewWorkerPool[T any](ctx context.Context, size int, processFn func(ctx context.Context, workerID int, job T) error) *WorkerPool[T] {
	return NewWorkerPoolWithConfig(ctx, size, processFn, DefaultWorkerPoolConfig())
}

// NewWorkerPoolWithConfig creates a new worker pool with custom configuration.
// Allows enabling metrics collection, structured logging, and external metric export.
func NewWorkerPoolWithConfig[T any](
	ctx context.Context,
	size int,
	processFn func(ctx context.Context, workerID int, job T) error,
	config WorkerPoolConfig,
) *WorkerPool[T] {
	if ctx == nil {
		ctx = context.Background()
	}

	poolCtx, cancel := context.WithCancel(ctx)
	wg := &sync.WaitGroup{}

	// Set default values if not specified
	if config.SubmitTimeout == 0 {
		config.SubmitTimeout = defaultSubmitTimeout
	}
	if config.MetricsExporter == nil {
		config.MetricsExporter = &NoopMetricsExporter{}
	}
	if config.TracingExporter == nil {
		config.TracingExporter = NewNoopTracingExporter()
	}

	wp := &WorkerPool[T]{
		ctx:       poolCtx,
		cancel:    cancel,
		wg:        wg,
		workers:   make([]*internal.Runner, size),
		jobs:      make(chan T, size*2), // buffered channel
		processFn: processFn,
		size:      size,

		// Observability configuration
		metricsEnabled:  config.MetricsEnabled,
		exporter:        config.MetricsExporter,
		tracingEnabled:  config.TracingEnabled,
		tracingExporter: config.TracingExporter,
		logger:          config.Logger,
		submitTimeout:   config.SubmitTimeout,

		// Callbacks
		OnError:   config.OnError,
		OnSuccess: config.OnSuccess,
	}

	// Initialize metrics if enabled
	if config.MetricsEnabled {
		wp.metrics = newWorkerMetrics(size)
	}

	return wp
}

func (wp *WorkerPool[T]) SetOnError(f func(error)) {
	wp.OnError = f
}

func (wp *WorkerPool[T]) SetOnSuccess(f func()) {
	wp.OnSuccess = f
}

// Start starts all workers in the pool.
// WARNING: This method is NOT thread-safe. Do not call concurrently.
func (wp *WorkerPool[T]) Start() error {
	wp.mu.Lock()
	defer wp.mu.Unlock()

	if wp.started.Load() {
		return fmt.Errorf("worker pool already started")
	}

	// Log pool startup
	if wp.logger != nil {
		wp.logger.Info("starting worker pool",
			"pool_size", wp.size,
			"metrics_enabled", wp.metricsEnabled)
	}

	for i := 0; i < wp.size; i++ {
		runner := internal.NewRunner(wp.ctx, wp.wg)
		wp.workers[i] = runner

		workerID := i
		err := runner.Start(func(ctx context.Context) error {
			return wp.workerLoop(ctx, workerID)
		})

		if err != nil {
			if wp.logger != nil {
				wp.logger.Error("failed to start worker",
					"worker_id", i,
					"error", err)
			}
			return fmt.Errorf("failed to start worker %d: %w", i, err)
		}
	}

	wp.started.Store(true)

	if wp.logger != nil {
		wp.logger.Info("worker pool started successfully",
			"pool_size", wp.size)
	}

	return nil
}

// workerLoop is the main loop for each worker
func (wp *WorkerPool[T]) workerLoop(ctx context.Context, workerID int) error {
	// Log worker startup
	if wp.logger != nil && wp.logger.Enabled(ctx, slog.LevelDebug) {
		wp.logger.Debug("worker started", "worker_id", workerID)
	}

	for {
		select {
		case <-ctx.Done():
			if wp.logger != nil && wp.logger.Enabled(ctx, slog.LevelDebug) {
				wp.logger.Debug("worker stopping (context done)",
					"worker_id", workerID,
					"error", ctx.Err())
			}
			return ctx.Err()

		case job, ok := <-wp.jobs:
			if !ok {
				// jobs channel closed, worker should exit
				if wp.logger != nil && wp.logger.Enabled(ctx, slog.LevelDebug) {
					wp.logger.Debug("worker stopping (channel closed)",
						"worker_id", workerID)
				}
				return nil
			}

			// Set worker state to busy
			if wp.metricsEnabled {
				wp.metrics.setWorkerState(workerID, WorkerStateBusy)
				wp.exporter.RecordWorkerStateChange(workerID, WorkerStateBusy)
			}

			// Start tracing span for job processing
			var processSpan trace.Span
			var processCtx context.Context
			if wp.tracingEnabled {
				processCtx, processSpan = wp.tracingExporter.StartJobProcessSpan(ctx, workerID)
			} else {
				processCtx = ctx
			}

			// Log job start
			if wp.logger != nil && wp.logger.Enabled(processCtx, slog.LevelDebug) {
				wp.logger.Debug("processing job", "worker_id", workerID)
			}

			// Process the job and measure latency
			startTime := time.Now()
			err := wp.processFn(processCtx, workerID, job)
			latency := time.Since(startTime)

			// End tracing span
			if wp.tracingEnabled {
				wp.tracingExporter.EndJobProcessSpan(processSpan, err)
			}

			// Record metrics
			if wp.metricsEnabled {
				wp.metrics.recordJobCompletion(err, latency)
				wp.exporter.RecordJobCompleted(latency, err == nil)
			}

			// Set worker state back to idle
			if wp.metricsEnabled {
				wp.metrics.setWorkerState(workerID, WorkerStateIdle)
				wp.exporter.RecordWorkerStateChange(workerID, WorkerStateIdle)
			}

			// Handle callbacks and logging
			if err != nil {
				if wp.logger != nil {
					wp.logger.Warn("job processing failed",
						"worker_id", workerID,
						"error", err,
						"latency_ms", latency.Milliseconds())
				}
				if wp.OnError != nil {
					wp.OnError(err)
				}
			} else {
				if wp.logger != nil && wp.logger.Enabled(processCtx, slog.LevelDebug) {
					wp.logger.Debug("job completed successfully",
						"worker_id", workerID,
						"latency_ms", latency.Milliseconds())
				}
				if wp.OnSuccess != nil {
					wp.OnSuccess()
				}
			}
		}
	}
}

// Submit submits a job to the worker pool.
// This method is thread-safe and can be called from multiple goroutines.
func (wp *WorkerPool[T]) Submit(input T) error {
	// Check state without holding the lock for the channel send
	if !wp.started.Load() {
		return fmt.Errorf("worker pool not started")
	}

	if wp.stopped.Load() {
		return fmt.Errorf("worker pool is stopped")
	}

	// Start tracing span for job submission
	var submitSpan trace.Span
	var submitCtx context.Context
	if wp.tracingEnabled {
		submitCtx, submitSpan = wp.tracingExporter.StartJobSubmitSpan(wp.ctx, "")
	} else {
		submitCtx = wp.ctx
	}

	queueDepthBefore := len(wp.jobs)

	timer := time.NewTimer(wp.submitTimeout)
	defer timer.Stop()
	select {
	case <-submitCtx.Done():
		if wp.tracingEnabled {
			wp.tracingExporter.EndJobSubmitSpan(submitSpan, queueDepthBefore, len(wp.jobs), submitCtx.Err())
		}
		return submitCtx.Err()
	case wp.jobs <- input:
		// Job submitted successfully
		queueDepthAfter := len(wp.jobs)

		if wp.metricsEnabled {
			wp.metrics.recordJobSubmission()
			wp.exporter.RecordJobSubmitted()
			wp.exporter.RecordQueueDepth(queueDepthAfter)
		}

		// End tracing span with success
		if wp.tracingEnabled {
			wp.tracingExporter.EndJobSubmitSpan(submitSpan, queueDepthBefore, queueDepthAfter, nil)
		}

		return nil
	case <-timer.C:
		err := fmt.Errorf("submit timeout")
		if wp.logger != nil {
			wp.logger.Warn("job submission timeout",
				"timeout", wp.submitTimeout,
				"queue_depth", len(wp.jobs))
		}

		// End tracing span with error
		if wp.tracingEnabled {
			queueDepthAfter := len(wp.jobs)
			wp.tracingExporter.EndJobSubmitSpan(submitSpan, queueDepthBefore, queueDepthAfter, err)
		}

		return err
	}
}

// Stop stops all workers gracefully.
// WARNING: This method is NOT thread-safe. Do not call concurrently.
func (wp *WorkerPool[T]) Stop() {
	wp.mu.Lock()
	defer wp.mu.Unlock()

	if !wp.started.Load() || wp.stopped.Load() {
		return
	}

	if wp.logger != nil {
		wp.logger.Info("stopping worker pool",
			"pool_size", wp.size)
	}

	// Set stopped flag before closing the channel to prevent new submissions
	wp.stopped.Store(true)

	// Cancel the pool context to signal all workers to stop
	wp.cancel()

	// Close jobs channel to signal workers to finish current work
	close(wp.jobs)

	// Stop all runners (they should already be stopping due to context cancellation)
	for _, runner := range wp.workers {
		if runner != nil {
			runner.Stop()
		}
	}

	if wp.logger != nil {
		wp.logger.Info("worker pool stopped")
	}
}

// Wait waits for all workers to finish
func (wp *WorkerPool[T]) Wait() {
	wp.wg.Wait()
}

// StopAndWait stops all workers and waits for them to finish
func (wp *WorkerPool[T]) StopAndWait() {
	wp.Stop()
	wp.Wait()
}

// Shutdown gracefully shuts down the worker pool with a timeout
func (wp *WorkerPool[T]) Shutdown(timeout time.Duration) error {
	if wp.logger != nil {
		wp.logger.Info("initiating graceful shutdown",
			"timeout", timeout)
	}

	wp.Stop()

	done := make(chan struct{})
	go func() {
		wp.Wait()
		close(done)
	}()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-done:
		if wp.logger != nil {
			wp.logger.Info("graceful shutdown completed")
		}
		return nil
	case <-timer.C:
		pendingJobs := len(wp.jobs)
		if wp.logger != nil {
			wp.logger.Error("shutdown timeout",
				"timeout", timeout,
				"pending_jobs", pendingJobs)
		}
		return fmt.Errorf("shutdown timeout after %v", timeout)
	}
}

// Size returns the number of workers in the pool
func (wp *WorkerPool[T]) Size() int {
	return wp.size
}

// GetMetrics returns a comprehensive snapshot of all pool metrics.
// Returns zero values if metrics are not enabled.
func (wp *WorkerPool[T]) GetMetrics() PoolMetrics {
	if !wp.metricsEnabled {
		return PoolMetrics{
			TotalWorkers: wp.size,
			SnapshotTime: time.Now(),
		}
	}

	return PoolMetrics{
		JobsSubmitted: wp.metrics.jobsSubmitted.Load(),
		JobsCompleted: wp.metrics.jobsCompleted.Load(),
		JobsFailed:    wp.metrics.jobsFailed.Load(),
		JobsInQueue:   len(wp.jobs),
		TotalWorkers:  wp.size,
		BusyWorkers:   wp.metrics.getBusyWorkerCount(),
		IdleWorkers:   wp.metrics.getIdleWorkerCount(),
		Latency:       wp.GetLatencyStats(),
		Throughput:    wp.GetThroughput(),
		SnapshotTime:  time.Now(),
	}
}

// GetWorkerStatuses returns the current status of all workers.
// Returns nil if metrics are not enabled.
func (wp *WorkerPool[T]) GetWorkerStatuses() []WorkerStatus {
	if !wp.metricsEnabled {
		return nil
	}

	statuses := make([]WorkerStatus, wp.size)
	for i := 0; i < wp.size; i++ {
		statuses[i] = WorkerStatus{
			WorkerID: i,
			State:    WorkerState(wp.metrics.workerStates[i].Load()),
		}
	}
	return statuses
}

// GetLatencyStats returns current latency statistics.
// Returns zero values if metrics are not enabled.
func (wp *WorkerPool[T]) GetLatencyStats() LatencyStats {
	if !wp.metricsEnabled {
		return LatencyStats{}
	}

	wp.metrics.latencyMu.Lock()
	defer wp.metrics.latencyMu.Unlock()
	return wp.metrics.latencyHist.getStats()
}

// GetThroughput calculates and returns current throughput statistics.
// Returns zero values if metrics are not enabled.
func (wp *WorkerPool[T]) GetThroughput() ThroughputStats {
	if !wp.metricsEnabled {
		return ThroughputStats{}
	}

	now := time.Now()
	currentCompleted := wp.metrics.jobsCompleted.Load()
	currentFailed := wp.metrics.jobsFailed.Load()

	// Get last snapshot
	lastSnap := wp.metrics.lastSnapshot.Load()
	if lastSnap == nil {
		return ThroughputStats{
			TotalCompleted: currentCompleted,
			TotalFailed:    currentFailed,
		}
	}

	// Calculate rates
	elapsed := now.Sub(lastSnap.timestamp).Seconds()
	var jobsPerSecond float64
	var successRate float64

	if elapsed > 0 {
		completedDelta := currentCompleted - lastSnap.jobsCompleted
		failedDelta := currentFailed - lastSnap.jobsFailed
		totalDelta := completedDelta + failedDelta

		if totalDelta > 0 {
			jobsPerSecond = float64(totalDelta) / elapsed
			successRate = float64(completedDelta) / float64(totalDelta)
		}
	}

	// Update snapshot for next call
	newSnap := &ThroughputSnapshot{
		timestamp:     now,
		jobsCompleted: currentCompleted,
		jobsFailed:    currentFailed,
	}
	wp.metrics.lastSnapshot.Store(newSnap)

	return ThroughputStats{
		JobsPerSecond:  jobsPerSecond,
		SuccessRate:    successRate,
		TotalCompleted: currentCompleted,
		TotalFailed:    currentFailed,
	}
}

// GetIdleWorkerCount returns the number of idle workers.
// Returns 0 if metrics are not enabled.
func (wp *WorkerPool[T]) GetIdleWorkerCount() int {
	if !wp.metricsEnabled {
		return 0
	}
	return wp.metrics.getIdleWorkerCount()
}

// GetBusyWorkerCount returns the number of busy workers.
// Returns 0 if metrics are not enabled.
func (wp *WorkerPool[T]) GetBusyWorkerCount() int {
	if !wp.metricsEnabled {
		return 0
	}
	return wp.metrics.getBusyWorkerCount()
}
