package cache

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"

	"github.com/BeganovR/Golang-BeganovR/internal/domain/trip"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func repository(t *testing.T, get func(context.Context, uuid.UUID) (trip.Trip, error)) *MockRepository {
	t.Helper()
	source := NewMockRepository(gomock.NewController(t))
	source.EXPECT().GetByID(gomock.Any(), gomock.Any()).DoAndReturn(get).AnyTimes()
	return source
}

func TestCache(t *testing.T) {
	now := time.Unix(0, 0)
	calls := 0
	source := repository(t, func(_ context.Context, id uuid.UUID) (trip.Trip, error) {
		calls++
		return trip.Trip{ID: id, Price: int64(calls)}, nil
	})
	c, err := New(source, 1, 2, time.Second, func() time.Time { return now }, noop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	a, b, d := uuid.New(), uuid.New(), uuid.New()
	get := func(id uuid.UUID) int64 {
		t.Helper()
		value, err := c.GetByID(t.Context(), id)
		if err != nil {
			t.Fatal(err)
		}
		return value.Price
	}
	for _, item := range []struct {
		id    uuid.UUID
		price int64
	}{{a, 1}, {a, 1}, {b, 2}, {a, 1}, {d, 3}, {b, 4}} {
		if got := get(item.id); got != item.price {
			t.Fatalf("price = %d, want %d", got, item.price)
		}
	}
	c.Invalidate(t.Context(), b)
	if get(b) != 5 {
		t.Fatal("invalidation failed")
	}
	now = now.Add(time.Second)
	if get(b) != 6 {
		t.Fatal("TTL failed")
	}
}

func TestSingleFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int64
		release := make(chan struct{})
		source := repository(t, func(_ context.Context, id uuid.UUID) (trip.Trip, error) {
			calls.Add(1)
			<-release
			return trip.Trip{ID: id}, nil
		})
		c, err := New(source, 4, 100, time.Second, time.Now, noop.NewMeterProvider().Meter("test"))
		if err != nil {
			t.Fatal(err)
		}
		id := uuid.New()
		var wg sync.WaitGroup
		for range 100 {
			wg.Go(func() {
				value, err := c.GetByID(t.Context(), id)
				if err != nil || value.ID != id {
					t.Errorf("trip=%v error=%v", value, err)
				}
			})
		}
		synctest.Wait()
		if calls.Load() != 1 {
			t.Fatalf("repository calls = %d", calls.Load())
		}
		close(release)
		wg.Wait()
	})
}

func TestCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		source := repository(t, func(_ context.Context, id uuid.UUID) (trip.Trip, error) {
			return trip.Trip{ID: id}, nil
		})
		c, err := New(source, 1, 2, time.Second, time.Now, noop.NewMeterProvider().Meter("test"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.GetByID(t.Context(), uuid.New()); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan struct{})
		go func() { c.Run(ctx); close(done) }()
		synctest.Wait()
		time.Sleep(time.Second)
		synctest.Wait()
		if len(c.shards[0].entries) != 0 {
			t.Fatal("expired entry was not removed")
		}
		cancel()
		<-done
	})
}

func TestCancelledFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int64
		source := repository(t, func(ctx context.Context, id uuid.UUID) (trip.Trip, error) {
			if calls.Add(1) == 1 {
				<-ctx.Done()
				return trip.Trip{}, ctx.Err()
			}
			return trip.Trip{ID: id}, nil
		})
		c, err := New(source, 1, 2, time.Second, time.Now, noop.NewMeterProvider().Meter("test"))
		if err != nil {
			t.Fatal(err)
		}
		id := uuid.New()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		first := make(chan error, 1)
		go func() { _, err := c.GetByID(ctx, id); first <- err }()
		synctest.Wait()
		var wg sync.WaitGroup
		for range 20 {
			wg.Go(func() {
				got, err := c.GetByID(t.Context(), id)
				if err != nil || got.ID != id {
					t.Errorf("trip=%v err=%v", got, err)
				}
			})
		}
		synctest.Wait()
		cancel()
		if err := <-first; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		wg.Wait()
		if calls.Load() != 2 {
			t.Fatalf("calls=%d", calls.Load())
		}
	})
}

func TestInvalidateDuringLoad(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int64
		release := make(chan struct{})
		source := repository(t, func(_ context.Context, id uuid.UUID) (trip.Trip, error) {
			price := calls.Add(1)
			if price == 1 {
				<-release
			}
			return trip.Trip{ID: id, Price: price}, nil
		})
		c, err := New(source, 1, 2, time.Second, time.Now, noop.NewMeterProvider().Meter("test"))
		if err != nil {
			t.Fatal(err)
		}
		id := uuid.New()
		done := make(chan struct{})
		go func() {
			defer close(done)
			_, err := c.GetByID(t.Context(), id)
			if err != nil {
				t.Error(err)
			}
		}()
		synctest.Wait()
		c.Invalidate(t.Context(), id)
		got, err := c.GetByID(t.Context(), id)
		if err != nil || got.Price != 2 {
			t.Fatalf("trip=%v err=%v", got, err)
		}
		close(release)
		<-done
		got, err = c.GetByID(t.Context(), id)
		if err != nil || got.Price != 2 || calls.Load() != 2 {
			t.Fatalf("trip=%v err=%v calls=%d", got, err, calls.Load())
		}
	})
}

func TestCacheMetrics(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer func() {
		if err := provider.Shutdown(t.Context()); err != nil {
			t.Error(err)
		}
	}()
	c, err := New(repository(t, func(_ context.Context, id uuid.UUID) (trip.Trip, error) { return trip.Trip{ID: id}, nil }), 1, 1, time.Second, time.Now, provider.Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	id := uuid.New()
	other := uuid.New()
	for _, key := range []uuid.UUID{id, id, other} {
		if _, err := c.GetByID(t.Context(), key); err != nil {
			t.Fatal(err)
		}
	}
	c.Invalidate(t.Context(), other)
	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	got := map[string]int64{}
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			switch m.Name {
			case "tripgo.cache.invalidations":
				got["invalidations"] = m.Data.(metricdata.Sum[int64]).DataPoints[0].Value
			case "tripgo.cache.size":
				for _, point := range m.Data.(metricdata.Gauge[int64]).DataPoints {
					got["size"] = point.Value
				}
			case "tripgo.cache.evictions":
				for _, point := range m.Data.(metricdata.Sum[int64]).DataPoints {
					reason, _ := point.Attributes.Value(attribute.Key("reason"))
					got[reason.AsString()+"_eviction"] = point.Value
				}
			case "tripgo.cache.requests":
				for _, point := range m.Data.(metricdata.Sum[int64]).DataPoints {
					result, _ := point.Attributes.Value(attribute.Key("result"))
					got[result.AsString()] = point.Value
				}
			}
		}
	}
	if got["size"] != 0 || got["invalidations"] != 1 || got["size_eviction"] != 1 || got["hit"] != 1 || got["miss"] != 2 {
		t.Fatalf("metrics=%v", got)
	}
}

func TestPanickingLoadReleasesWaiters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int64
		release := make(chan struct{})
		source := repository(t, func(_ context.Context, id uuid.UUID) (trip.Trip, error) {
			if calls.Add(1) == 1 {
				<-release
				panic("repository failure")
			}
			return trip.Trip{ID: id}, nil
		})
		c, err := New(source, 1, 1, time.Second, time.Now, noop.NewMeterProvider().Meter("test"))
		if err != nil {
			t.Fatal(err)
		}
		id := uuid.New()
		var wg sync.WaitGroup
		wg.Go(func() {
			defer func() {
				if recover() == nil {
					t.Error("expected panic")
				}
			}()
			_, _ = c.GetByID(t.Context(), id)
		})
		synctest.Wait()
		wg.Go(func() {
			value, err := c.GetByID(t.Context(), id)
			if err != nil || value.ID != id {
				t.Errorf("trip=%v error=%v", value, err)
			}
		})
		synctest.Wait()
		close(release)
		wg.Wait()
		if calls.Load() != 2 {
			t.Fatalf("repository calls = %d", calls.Load())
		}
	})
}

func TestExpiredEntryBeforeLRU(t *testing.T) {
	now := time.Unix(0, 0)
	source := NewMockRepository(gomock.NewController(t))
	a, b, d := uuid.New(), uuid.New(), uuid.New()
	for _, id := range []uuid.UUID{a, b, d} {
		source.EXPECT().GetByID(gomock.Any(), id).Return(trip.Trip{ID: id}, nil)
	}
	c, err := New(source, 1, 2, 10*time.Second, func() time.Time { return now }, noop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	get := func(id uuid.UUID) {
		t.Helper()
		if _, err := c.GetByID(t.Context(), id); err != nil {
			t.Fatal(err)
		}
	}
	get(a)
	now = now.Add(5 * time.Second)
	get(b)
	get(a)
	now = now.Add(6 * time.Second)
	get(d)
	get(b)
}
