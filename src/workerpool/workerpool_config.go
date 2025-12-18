package workerpool

import (
	"log/slog"
	"time"
)

// WorkerPoolConfig holds configuration options for a WorkerPool with observability features.
type WorkerPoolConfig struct {
	// MetricsEnabled enables metrics collection for the worker pool.
	// When disabled, all metrics methods return zero values with minimal overhead.
	MetricsEnabled bool

	// MetricsExporter allows exporting metrics to external systems (e.g., OpenTelemetry).
	// If nil and MetricsEnabled is true, defaults to NoopMetricsExporter.
	MetricsExporter MetricsExporter

	// TracingEnabled enables distributed tracing for the worker pool.
	// When disabled, all tracing methods are no-ops with minimal overhead.
	TracingEnabled bool

	// TracingExporter allows exporting traces to external systems (e.g., Jaeger, Zipkin).
	// If nil and TracingEnabled is true, defaults to NoopTracingExporter.
	TracingExporter TracingExporter

	// Logger enables structured logging using slog.
	// If nil, logging is disabled.
	Logger *slog.Logger

	// OnError is called when a job processing fails.
	// Maintains backward compatibility with the original WorkerPool API.
	OnError func(error)

	// OnSuccess is called when a job processing succeeds.
	// Maintains backward compatibility with the original WorkerPool API.
	OnSuccess func()

	// SubmitTimeout is the maximum time to wait when submitting a job to a full queue.
	// Defaults to 5 seconds if not specified.
	SubmitTimeout time.Duration
}

// DefaultWorkerPoolConfig returns a configuration with recommended defaults.
// Metrics, tracing, and logging are disabled by default to minimize overhead.
func DefaultWorkerPoolConfig() WorkerPoolConfig {
	return WorkerPoolConfig{
		MetricsEnabled:  false,
		MetricsExporter: &NoopMetricsExporter{},
		TracingEnabled:  false,
		TracingExporter: NewNoopTracingExporter(),
		Logger:          nil,
		OnError:         nil,
		OnSuccess:       nil,
		SubmitTimeout:   5 * time.Second,
	}
}

// WorkerState represents the current state of a worker.
type WorkerState int32

const (
	// WorkerStateIdle indicates the worker is waiting for jobs.
	WorkerStateIdle WorkerState = 0
	// WorkerStateBusy indicates the worker is currently processing a job.
	WorkerStateBusy WorkerState = 1
)

// String returns a human-readable representation of the worker state.
func (ws WorkerState) String() string {
	switch ws {
	case WorkerStateIdle:
		return "idle"
	case WorkerStateBusy:
		return "busy"
	default:
		return "unknown"
	}
}

// MetricsExporter defines an interface for exporting worker pool metrics
// to external monitoring systems (e.g., Prometheus, OpenTelemetry).
type MetricsExporter interface {
	// RecordJobSubmitted is called when a job is submitted to the pool.
	RecordJobSubmitted()

	// RecordJobCompleted is called when a job finishes processing.
	// success indicates whether the job completed without error.
	RecordJobCompleted(latency time.Duration, success bool)

	// RecordWorkerStateChange is called when a worker transitions between idle and busy states.
	RecordWorkerStateChange(workerID int, state WorkerState)

	// RecordQueueDepth is called to report the current depth of the job queue.
	RecordQueueDepth(depth int)
}

// NoopMetricsExporter is a no-op implementation of MetricsExporter.
// Used when metrics export is not needed.
type NoopMetricsExporter struct{}

func (n *NoopMetricsExporter) RecordJobSubmitted()                                     {}
func (n *NoopMetricsExporter) RecordJobCompleted(latency time.Duration, success bool)  {}
func (n *NoopMetricsExporter) RecordWorkerStateChange(workerID int, state WorkerState) {}
func (n *NoopMetricsExporter) RecordQueueDepth(depth int)                              {}
