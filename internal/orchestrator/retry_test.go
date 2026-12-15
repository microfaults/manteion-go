package orchestrator

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestRetryWithBackoff(t *testing.T) {
	waits := []time.Duration{time.Millisecond, time.Millisecond}
	boom := errors.New("db down")

	t.Run("succeeds after failures", func(t *testing.T) {
		calls, retries := 0, 0
		err := retryWithBackoff(context.Background(), waits, func() error {
			calls++
			if calls < 3 {
				return boom
			}
			return nil
		}, func(int, error) { retries++ })
		if err != nil || calls != 3 || retries != 2 {
			t.Fatalf("err = %v, calls = %d, retries = %d; want nil, 3, 2", err, calls, retries)
		}
	})

	t.Run("gives up after the last wait", func(t *testing.T) {
		calls := 0
		err := retryWithBackoff(context.Background(), waits, func() error { calls++; return boom }, nil)
		if !errors.Is(err, boom) || calls != len(waits)+1 {
			t.Fatalf("err = %v, calls = %d; want the last error after %d calls", err, calls, len(waits)+1)
		}
	})

	t.Run("does not retry a success", func(t *testing.T) {
		calls := 0
		if err := retryWithBackoff(context.Background(), waits, func() error { calls++; return nil }, nil); err != nil || calls != 1 {
			t.Fatalf("err = %v, calls = %d; want nil, 1", err, calls)
		}
	})

	t.Run("stops when the context ends during a wait", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		calls := 0
		err := retryWithBackoff(ctx, []time.Duration{time.Hour}, func() error { calls++; cancel(); return boom }, nil)
		if !errors.Is(err, boom) || calls != 1 {
			t.Fatalf("err = %v, calls = %d; want the error after 1 call", err, calls)
		}
	})
}
