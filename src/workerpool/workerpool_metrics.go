package workerpool

import (
	"sync"
	"sync/atomic"
	"time"
)

// WorkerMetrics holds all metrics data for a WorkerPool.
// Uses lock-free atomic operations where possible to minimize contention.
type WorkerMetrics struct {
	// Atomic counters for job tracking (lock-free)
	jobsSubmitted atomic.Uint64
	jobsCompleted atomic.Uint64
	jobsFailed    atomic.Uint64

	// Worker state tracking (one atomic slot per worker, no contention)
	workerStates []atomic.Int32 // 0=idle, 1=busy

	// Latency histogram (mutex-protected, acceptable overhead for per-job updates)
	latencyMu   sync.Mutex
	latencyHist *LatencyHistogram

	// Throughput calculation (atomic pointer for lock-free reads)
	lastSnapshot atomic.Pointer[ThroughputSnapshot]
}

// newWorkerMetrics creates a new WorkerMetrics instance.
func newWorkerMetrics(numWorkers int) *WorkerMetrics {
	wm := &WorkerMetrics{
		workerStates: make([]atomic.Int32, numWorkers),
		latencyHist:  newLatencyHistogram(),
	}

	// Initialize first snapshot
	wm.lastSnapshot.Store(&ThroughputSnapshot{
		timestamp:     time.Now(),
		jobsCompleted: 0,
		jobsFailed:    0,
	})

	return wm
}

// recordJobSubmission increments the submitted jobs counter.
func (wm *WorkerMetrics) recordJobSubmission() {
	wm.jobsSubmitted.Add(1)
}

// recordJobCompletion records a completed job with its latency.
func (wm *WorkerMetrics) recordJobCompletion(err error, latency time.Duration) {
	if err != nil {
		wm.jobsFailed.Add(1)
	} else {
		wm.jobsCompleted.Add(1)
	}

	// Record latency
	wm.latencyMu.Lock()
	wm.latencyHist.record(latency)
	wm.latencyMu.Unlock()
}

// setWorkerState updates the state of a worker (idle or busy).
func (wm *WorkerMetrics) setWorkerState(workerID int, state WorkerState) {
	if workerID >= 0 && workerID < len(wm.workerStates) {
		wm.workerStates[workerID].Store(int32(state))
	}
}

// getIdleWorkerCount returns the number of idle workers.
func (wm *WorkerMetrics) getIdleWorkerCount() int {
	count := 0
	for i := range wm.workerStates {
		if wm.workerStates[i].Load() == int32(WorkerStateIdle) {
			count++
		}
	}
	return count
}

// getBusyWorkerCount returns the number of busy workers.
func (wm *WorkerMetrics) getBusyWorkerCount() int {
	return len(wm.workerStates) - wm.getIdleWorkerCount()
}

// LatencyHistogram tracks job latency statistics using logarithmic buckets.
// Provides approximate percentile calculations with O(1) memory.
type LatencyHistogram struct {
	min   time.Duration
	max   time.Duration
	sum   time.Duration
	count uint64

	// Logarithmic buckets for percentile approximation:
	// [0]: <1ms, [1]: <10ms, [2]: <100ms, [3]: <1s, [4]: <10s, [5]: >=10s
	buckets [6]uint64
}

// newLatencyHistogram creates a new LatencyHistogram.
func newLatencyHistogram() *LatencyHistogram {
	return &LatencyHistogram{
		min: time.Duration(0),
		max: time.Duration(0),
	}
}

// record adds a latency measurement to the histogram.
func (lh *LatencyHistogram) record(latency time.Duration) {
	// Update min/max
	if lh.count == 0 {
		lh.min = latency
		lh.max = latency
	} else {
		if latency < lh.min {
			lh.min = latency
		}
		if latency > lh.max {
			lh.max = latency
		}
	}

	// Update sum and count
	lh.sum += latency
	lh.count++

	// Update bucket
	bucketIdx := calculateBucket(latency)
	lh.buckets[bucketIdx]++
}

// calculateBucket returns the bucket index for a given latency.
func calculateBucket(d time.Duration) int {
	if d < time.Millisecond {
		return 0
	} else if d < 10*time.Millisecond {
		return 1
	} else if d < 100*time.Millisecond {
		return 2
	} else if d < time.Second {
		return 3
	} else if d < 10*time.Second {
		return 4
	}
	return 5
}

// percentile calculates an approximate percentile from the histogram buckets.
func (lh *LatencyHistogram) percentile(p float64) time.Duration {
	if lh.count == 0 {
		return 0
	}

	// Calculate target count for the percentile
	targetCount := uint64(float64(lh.count) * p)

	// Find the bucket containing the target percentile
	cumulativeCount := uint64(0)
	for i, bucketCount := range lh.buckets {
		cumulativeCount += bucketCount
		if cumulativeCount >= targetCount {
			// Return the upper bound of this bucket as an approximation
			return bucketUpperBound(i)
		}
	}

	// If we didn't find it (shouldn't happen), return max
	return lh.max
}

// bucketUpperBound returns the upper bound of a bucket.
func bucketUpperBound(bucketIdx int) time.Duration {
	switch bucketIdx {
	case 0:
		return time.Millisecond
	case 1:
		return 10 * time.Millisecond
	case 2:
		return 100 * time.Millisecond
	case 3:
		return time.Second
	case 4:
		return 10 * time.Second
	default:
		return 10 * time.Second // Upper bound for highest bucket
	}
}

// ThroughputSnapshot captures a point-in-time snapshot for throughput calculation.
type ThroughputSnapshot struct {
	timestamp     time.Time
	jobsCompleted uint64
	jobsFailed    uint64
}

// PoolMetrics provides a comprehensive snapshot of all worker pool metrics.
type PoolMetrics struct {
	// Job metrics
	JobsSubmitted uint64
	JobsCompleted uint64
	JobsFailed    uint64
	JobsInQueue   int

	// Worker metrics
	TotalWorkers int
	BusyWorkers  int
	IdleWorkers  int

	// Latency statistics
	Latency LatencyStats

	// Throughput statistics
	Throughput ThroughputStats

	// Timestamp of this snapshot
	SnapshotTime time.Time
}

// LatencyStats contains latency statistics for job processing.
type LatencyStats struct {
	Min   time.Duration
	Max   time.Duration
	Avg   time.Duration
	P50   time.Duration // Median
	P95   time.Duration // 95th percentile
	P99   time.Duration // 99th percentile
	Count uint64
}

// ThroughputStats contains throughput and success rate statistics.
type ThroughputStats struct {
	JobsPerSecond  float64 // Jobs processed per second
	SuccessRate    float64 // Success rate (0.0 to 1.0)
	TotalCompleted uint64
	TotalFailed    uint64
}

// WorkerStatus represents the current status of a single worker.
type WorkerStatus struct {
	WorkerID int
	State    WorkerState
}

// getLatencyStats returns current latency statistics.
// Must be called with latencyMu locked or after copying the histogram.
func (lh *LatencyHistogram) getStats() LatencyStats {
	if lh.count == 0 {
		return LatencyStats{}
	}

	return LatencyStats{
		Min:   lh.min,
		Max:   lh.max,
		Avg:   time.Duration(lh.sum.Nanoseconds() / int64(lh.count)),
		P50:   lh.percentile(0.50),
		P95:   lh.percentile(0.95),
		P99:   lh.percentile(0.99),
		Count: lh.count,
	}
}
