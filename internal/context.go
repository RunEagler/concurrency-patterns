package internal

import (
	"context"
	"iter"
)

// WithContext wraps an iterator with context cancellation support.
// The returned iterator will stop iteration when the context is cancelled.
func WithContext[T any](ctx context.Context, seq iter.Seq[T]) iter.Seq[T] {
	return func(yield func(T) bool) {
		for v := range seq {
			select {
			case <-ctx.Done():
				return
			default:
				if !yield(v) {
					return
				}
			}
		}
	}
}
