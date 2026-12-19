package backoff

import (
	"context"
	"errors"
	"testing"
	"time"
)

var (
	errTemp = errors.New("temporary")
	errPerm = errors.New("permanent")
)

func isTemp(err error) bool { return errors.Is(err, errTemp) }

var fast = Policy{Base: time.Millisecond, Max: 5 * time.Millisecond, Attempts: 4}

func TestRetrySucceedsAfterTransientErrors(t *testing.T) {
	calls := 0
	got, err := Retry(context.Background(), fast, func(context.Context) (int, error) {
		calls++
		if calls < 3 {
			return 0, errTemp
		}
		return 42, nil
	}, isTemp)
	if err != nil || got != 42 || calls != 3 {
		t.Fatalf("got %d, %v after %d calls", got, err, calls)
	}
}

func TestRetryStopsOnPermanentError(t *testing.T) {
	calls := 0
	_, err := Retry(context.Background(), fast, func(context.Context) (int, error) {
		calls++
		return 0, errPerm
	}, isTemp)
	if !errors.Is(err, errPerm) || calls != 1 {
		t.Fatalf("got %v after %d calls", err, calls)
	}
}

// Attempts counts calls, not retries; the last error and result come back.
func TestRetryGivesUpWithLastError(t *testing.T) {
	calls := 0
	got, err := Retry(context.Background(), fast, func(context.Context) (int, error) {
		calls++
		return calls, errTemp
	}, isTemp)
	if !errors.Is(err, errTemp) || calls != fast.Attempts || got != fast.Attempts {
		t.Fatalf("got %d, %v after %d calls", got, err, calls)
	}
}

// Cancelled during the wait: the caller gets the real cause, not ctx.Err().
func TestRetryCancelledReturnsCause(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	p := Policy{Base: time.Hour, Max: time.Hour}
	_, err := Retry(ctx, p, func(context.Context) (int, error) {
		cancel()
		return 0, errTemp
	}, isTemp)
	if !errors.Is(err, errTemp) {
		t.Fatalf("got %v, want the last fn error", err)
	}
}
