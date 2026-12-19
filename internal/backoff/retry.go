package backoff

import (
	"context"
)

// Retry calls fn until it succeeds, isRetryable reports false for its error,
// the policy's attempts are used up, or ctx is done. Each call gets ctx, so fn
// can set its own per-attempt timeout under the overall deadline.
//
// It returns fn's last result and error: when retries run out, or ctx ends
// during a wait, the caller sees the real cause ("connection refused"), not
// just "context canceled". The decision of what is worth retrying belongs to
// the caller, which knows its errors; Retry only knows how to wait.
func Retry[T any](ctx context.Context, p Policy, fn func(ctx context.Context) (T, error), isRetryable func(err error) bool) (T, error) {
	b := New(p)
	for {
		res, err := fn(ctx)
		if err == nil || !isRetryable(err) {
			return res, err
		}
		d, ok := b.Next()
		if !ok {
			return res, err
		}
		if Sleep(ctx, d) != nil {
			return res, err
		}
	}
}
