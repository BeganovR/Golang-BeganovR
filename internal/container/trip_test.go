package container

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestTripLocksAreIndependentAndCancelable(t *testing.T) {
	first, second := uuid.UUID{1}, uuid.UUID{2}
	var locks tripLocks
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	releaseFirst, err := locks.acquire(ctx, first)
	if err != nil {
		t.Fatal(err)
	}
	releaseSecond, err := locks.acquire(ctx, second)
	if err != nil {
		t.Fatal(err)
	}
	releaseSecond()

	request, abort := context.WithCancel(ctx)
	result := make(chan error, 1)
	go func() {
		release, err := locks.acquire(request, first)
		if err == nil {
			release()
		}
		result <- err
	}()
	abort()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("acquire after cancellation: %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	releaseFirst()
	if len(locks.entries) != 0 {
		t.Fatalf("lock entries after release: %d", len(locks.entries))
	}
}
