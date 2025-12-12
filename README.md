# Concurrency Patterns in Go

A collection of concurrency patterns implemented in Go, leveraging the new `iter.Seq` package introduced in Go 1.23 and the `errgroup` package for structured concurrency.

## Overview

This project demonstrates various concurrency patterns commonly used in Go applications, implemented using modern Go idioms and the iterator pattern (`iter.Seq`). These patterns help you write efficient, safe, and maintainable concurrent code.

## Requirements

- Go 1.23.3 or later

## Installation

```bash
go mod download
```

## Patterns Implemented

### 1. Generator Patterns (`generator.go`)

Create and transform data streams using iterators:

- **Range**: Generate integers in a range
- **RangeStep**: Generate integers with custom step size
- **FromSlice**: Convert slices to iterators
- **ToSlice**: Collect iterator values into a slice
- **Zip**: Combine two iterators into pairs
- **Merge**: Merge multiple iterators into one
- **Batch**: Group values into batches
- **Distinct**: Filter out duplicate values

### 2. Pipeline Patterns (`pipeline.go`)

Build composable data processing pipelines:

- **Pipeline**: Chain multiple processing stages
- **Map**: Transform each value
- **Filter**: Select values based on a predicate
- **Take**: Limit the number of values
- **Skip**: Skip the first n values

### 3. Fan-Out Patterns (`fanout.go`)

Distribute work across multiple workers:

- **FanOut**: Split input into multiple parallel iterators
- **Process**: Process values in parallel using multiple workers
- **FanOutFanIn**: Convenience function combining fan-out and fan-in

### 4. Fan-In Patterns (`fanin.go`)

Merge multiple input streams into one:

- **FanIn**: Combine multiple iterators into a single stream

### 5. Worker Pool Patterns (`workerpool.go`)

Manage a pool of workers for job processing:

- **WorkerPool**: Fixed-size pool of workers processing jobs concurrently
- Supports job queueing and result collection

### 6. Control Patterns (`ordone.go`)

Advanced control flow and iteration patterns:

- **OrDone**: Stop iteration when context is cancelled
- **Tee**: Split one iterator into two independent iterators
- **Bridge**: Flatten an iterator of iterators
- **Repeat**: Create infinite streams of values
- **RepeatFn**: Create infinite streams by calling a function
- **OrContext**: Combine multiple contexts with OR semantics

### 7. errgroup Patterns (`errgroup_patterns.go`)

Structured concurrency with error handling using `golang.org/x/sync/errgroup`:

- **BasicParallelExecution**: Run tasks in parallel, stop on first error
- **ContextAwareParallelExecution**: Parallel execution with context cancellation
- **LimitedConcurrencyExecution**: Control max concurrent goroutines
- **PipelineProcessing**: Multi-stage pipeline with error handling
- **FanOutFanIn**: Parallel processing with worker pool
- **ParallelHTTPRequests**: Concurrent HTTP requests
- **ExecuteWithRetry**: Retry logic with exponential backoff
- **BatchProcessing**: Process data in batches

## Running Tests

```bash
# Run all tests
go test ./...

# Run tests with verbose output
go test -v ./...

# Run specific test file
go test -v generator_test.go generator.go
```

## Usage Examples

### Example 1: Pipeline Processing

```go
ctx := context.Background()

// Create a pipeline that:
// 1. Generates numbers 1-10
// 2. Filters even numbers
// 3. Doubles each value
// 4. Takes first 3 results
pipeline := NewPipeline(
    Filter(func(n int) bool { return n%2 == 0 }),
    Map(func(n int) int { return n * 2 }),
    Take(3),
)

input := Range(ctx, 1, 11)
results := ToSlice(pipeline.Execute(ctx, input))
fmt.Println(results) // [4, 8, 12]
```

### Example 2: Fan-Out/Fan-In

```go
ctx := context.Background()

// Process numbers in parallel with 3 workers
input := Range(ctx, 1, 10)
results := Process(ctx, input, 3, func(n int) int {
    // Simulate heavy computation
    time.Sleep(100 * time.Millisecond)
    return n * n
})

for result := range results {
    fmt.Println(result)
}
```

### Example 3: Worker Pool

```go
ctx := context.Background()

// Create a worker pool with 5 workers
pool := NewWorkerPool(5, func(job Job) (interface{}, error) {
    // Process the job
    data := job.Data.(int)
    return data * 2, nil
})

// Create jobs
jobs := func(yield func(Job) bool) {
    for i := 0; i < 10; i++ {
        yield(Job{ID: i, Data: i})
    }
}

// Process jobs and collect results
for result := range pool.Process(ctx, jobs) {
    if result.Err != nil {
        fmt.Printf("Job %d failed: %v\n", result.JobID, result.Err)
    } else {
        fmt.Printf("Job %d result: %v\n", result.JobID, result.Value)
    }
}
```

### Example 4: errgroup Patterns

```go
ctx := context.Background()

// Parallel HTTP requests with error handling
urls := []string{
    "https://api.example.com/data1",
    "https://api.example.com/data2",
    "https://api.example.com/data3",
}

results, err := ParallelHTTPRequests(ctx, urls)
if err != nil {
    log.Fatal(err)
}

for url, statusCode := range results {
    fmt.Printf("%s: %d\n", url, statusCode)
}
```

## Key Features

- **Context-Aware**: All patterns support context cancellation for graceful shutdown
- **Type-Safe**: Generic implementations using Go generics
- **Iterator-Based**: Leverages Go 1.23's `iter.Seq` for lazy evaluation
- **Composable**: Patterns can be combined to build complex workflows
- **Error Handling**: Proper error propagation with `errgroup`
- **Resource Management**: Automatic cleanup with defer and proper channel closing

## Project Structure

```
.
├── generator.go              # Data generation and transformation
├── pipeline.go              # Pipeline pattern implementation
├── fanout.go                # Fan-out pattern
├── fanin.go                 # Fan-in pattern
├── workerpool.go            # Worker pool pattern
├── ordone.go                # Control flow patterns
├── errgroup_patterns.go     # errgroup-based patterns
├── *_test.go                # Test files
├── internal/                # Internal utilities
└── main.go                  # Example usage
```

## Contributing

Feel free to contribute new patterns or improvements to existing ones. Please ensure all code includes tests and follows Go best practices.

## License

MIT License

## References

- [Go Concurrency Patterns](https://go.dev/blog/pipelines)
- [Go Iterators (Go 1.23)](https://go.dev/blog/range-functions)
- [errgroup Package](https://pkg.go.dev/golang.org/x/sync/errgroup)