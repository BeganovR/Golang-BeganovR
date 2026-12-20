package resilience

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestBackoff(t *testing.T) {
	p := Policy{Attempts: 4, Initial: 100 * time.Millisecond, Max: 400 * time.Millisecond, Multiplier: 2, Jitter: 0.2}
	for i, want := range []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond, 400 * time.Millisecond} {
		if got := p.Delay(i, 0.5); got != want {
			t.Fatalf("delay %d = %s, want %s", i, got, want)
		}
	}
	if p.Delay(0, 0) != 80*time.Millisecond || p.Delay(0, 1) != 120*time.Millisecond {
		t.Fatal("incorrect jitter")
	}
}

func TestRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := Policy{Attempts: 3, Initial: time.Second, Max: 2 * time.Second, Multiplier: 2}
		failure := errors.New("unavailable")
		start := time.Now()
		var calls int
		err := p.Do(t.Context(), func() error { calls++; return failure }, func(error) (bool, time.Duration) { return true, UseBackoff })
		if !errors.Is(err, failure) || calls != 3 || time.Since(start) != 3*time.Second {
			t.Fatalf("attempts=%d duration=%s error=%v", calls, time.Since(start), err)
		}
		calls = 0
		err = p.Do(t.Context(), func() error { calls++; return failure }, func(error) (bool, time.Duration) { return false, UseBackoff })
		if !errors.Is(err, failure) || calls != 1 {
			t.Fatalf("attempts=%d error=%v", calls, err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
		defer cancel()
		start = time.Now()
		err = p.Do(ctx, func() error { return failure }, func(error) (bool, time.Duration) { return true, time.Hour })
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != time.Millisecond {
			t.Fatal(err)
		}
	})
}

func TestLimiter(t *testing.T) {
	now := time.Unix(0, 0)
	l := NewLimiter(10, 4, func() time.Time { return now })
	var count atomic.Int64
	var wg sync.WaitGroup
	for range 100 {
		wg.Go(func() {
			if l.Allow() {
				count.Add(1)
			}
		})
	}
	wg.Wait()
	if count.Load() != 4 {
		t.Fatalf("burst = %d", count.Load())
	}
	for range 10 {
		now = now.Add(100 * time.Millisecond)
		if !l.Allow() || l.Allow() {
			t.Fatal("unexpected token count")
		}
	}
}

func TestBreaker(t *testing.T) {
	now := time.Unix(0, 0)
	b := NewBreaker(2, 2, time.Second, func() time.Time { return now })
	complete := func(success bool) {
		t.Helper()
		done, ok := b.Allow()
		if !ok {
			t.Fatal("call rejected")
		}
		if success {
			done(Success)
		} else {
			done(Failure)
		}
	}
	complete(false)
	complete(false)
	if _, ok := b.Allow(); ok || b.State() != "open" {
		t.Fatal("breaker did not open")
	}
	now = now.Add(time.Second)
	complete(false)
	if b.State() != "open" {
		t.Fatal("failed probe did not open breaker")
	}
	now = now.Add(time.Second)
	complete(true)
	if b.State() != "half-open" {
		t.Fatal("breaker closed prematurely")
	}
	complete(true)
	if b.State() != "closed" {
		t.Fatal("breaker did not close")
	}
}

func TestBreakerIgnoredProbe(t *testing.T) {
	now := time.Unix(0, 0)
	b := NewBreaker(1, 1, time.Second, func() time.Time { return now })
	done, ok := b.Allow()
	if !ok {
		t.Fatal("closed breaker rejected call")
	}
	done(Failure)
	now = now.Add(time.Second)
	done, ok = b.Allow()
	if !ok {
		t.Fatal("probe rejected")
	}
	done(Ignored)
	if b.State() != "half-open" {
		t.Fatal(b.State())
	}
	done, ok = b.Allow()
	if !ok {
		t.Fatal("ignored probe occupied slot")
	}
	done(Success)
	if b.State() != "closed" {
		t.Fatal(b.State())
	}
}

func TestRetryMetrics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader := sdkmetric.NewManualReader()
		provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
		defer func() {
			if err := provider.Shutdown(t.Context()); err != nil {
				t.Error(err)
			}
		}()
		p, err := (Policy{Attempts: 2, Initial: time.Millisecond, Max: time.Millisecond, Multiplier: 2}).WithMetrics(provider.Meter("test"), "push")
		if err != nil {
			t.Fatal(err)
		}
		failure := errors.New("temporary")
		decide := func(error) (bool, time.Duration) { return true, UseBackoff }
		calls := 0
		if err := p.Do(t.Context(), func() error {
			calls++
			if calls == 1 {
				return failure
			}
			return nil
		}, decide); err != nil {
			t.Fatal(err)
		}
		if err := p.Do(t.Context(), func() error { return failure }, decide); !errors.Is(err, failure) {
			t.Fatal(err)
		}
		var data metricdata.ResourceMetrics
		if err := reader.Collect(t.Context(), &data); err != nil {
			t.Fatal(err)
		}
		got := map[string]int64{}
		for _, scope := range data.ScopeMetrics {
			for _, m := range scope.Metrics {
				if m.Name == "tripgo.retry.attempts" {
					for _, point := range m.Data.(metricdata.Sum[int64]).DataPoints {
						op, _ := point.Attributes.Value(attribute.Key("operation"))
						if op.AsString() != "push" {
							t.Error(op)
						}
						outcome, _ := point.Attributes.Value(attribute.Key("outcome"))
						got[outcome.AsString()] = point.Value
					}
				}
			}
		}
		if got["retry"] != 2 || got["success"] != 1 || got["exhausted"] != 1 || len(got) != 3 {
			t.Fatalf("metrics=%v", got)
		}
	})
}

func TestBackoffMaxDuration(t *testing.T) {
	p := Policy{Attempts: 3, Initial: time.Second, Max: time.Duration(math.MaxInt64), Multiplier: 2, Jitter: 0.2}
	if got := p.Delay(100, 1); got != p.Max {
		t.Fatalf("delay = %s, want %s", got, p.Max)
	}
}

func TestBreakerStopsPendingRetries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		breaker := NewBreaker(1, 1, time.Second, time.Now)
		policy := Policy{Attempts: 3, Initial: time.Second, Max: time.Second, Multiplier: 2, Jitter: 0.2, Interrupted: breaker.Interrupted}
		failure := errors.New("unavailable")
		start := time.Now()
		done := make(chan error, 1)
		go func() {
			done <- policy.Do(t.Context(), func() error { return failure }, func(error) (bool, time.Duration) { return true, UseBackoff })
		}()
		synctest.Wait()
		finish, ok := breaker.Allow()
		if !ok {
			t.Fatal("call rejected")
		}
		finish(Failure)
		if err := <-done; err != failure || time.Since(start) != 0 {
			t.Fatalf("elapsed=%s err=%v", time.Since(start), err)
		}
		if breaker.Transitions("open") != 1 {
			t.Fatal("missing open transition")
		}
	})
}
