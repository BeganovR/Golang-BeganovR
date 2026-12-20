//go:generate go tool mockgen -source cache.go -destination mocks_test.go -package cache

package cache

import (
	"container/list"
	"context"
	"errors"
	"hash/fnv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/BeganovR/Golang-BeganovR/internal/domain/trip"
)

type Repository interface {
	GetByID(context.Context, uuid.UUID) (trip.Trip, error)
}

type entry struct {
	value   trip.Trip
	expires time.Time
	expiry  *list.Element
}

type flight struct {
	done      chan struct{}
	value     trip.Trip
	err       error
	cancelled bool
}

type shard struct {
	mu       sync.Mutex
	capacity int
	entries  map[uuid.UUID]*list.Element
	order    list.List
	expiry   list.List
	flights  map[uuid.UUID]*flight
}

type Cache struct {
	source        Repository
	shards        []shard
	ttl           time.Duration
	now           func() time.Time
	requests      metric.Int64Counter
	evictions     metric.Int64Counter
	invalidations metric.Int64Counter
	size          atomic.Int64
}

func New(source Repository, count, capacity int, ttl time.Duration, now func() time.Time, meter metric.Meter) (*Cache, error) {
	if count < 1 || capacity < count || ttl <= 0 {
		return nil, errors.New("invalid cache configuration")
	}
	requests, err := meter.Int64Counter("tripgo.cache.requests")
	if err != nil {
		return nil, err
	}
	evictions, err := meter.Int64Counter("tripgo.cache.evictions")
	if err != nil {
		return nil, err
	}
	invalidations, err := meter.Int64Counter("tripgo.cache.invalidations")
	if err != nil {
		return nil, err
	}
	c := &Cache{invalidations: invalidations, source: source, shards: make([]shard, count), ttl: ttl, now: now, requests: requests, evictions: evictions}
	_, err = meter.Int64ObservableGauge("tripgo.cache.size", metric.WithInt64Callback(func(_ context.Context, observer metric.Int64Observer) error {
		observer.Observe(c.size.Load())
		return nil
	}))
	if err != nil {
		return nil, err
	}
	for i := range c.shards {
		s := &c.shards[i]
		s.capacity = capacity / count
		if i < capacity%count {
			s.capacity++
		}
		s.entries = make(map[uuid.UUID]*list.Element)
		s.flights = make(map[uuid.UUID]*flight)
	}
	return c, nil
}

func (c *Cache) shard(id uuid.UUID) *shard {
	h := fnv.New32a()
	_, _ = h.Write(id[:])
	return &c.shards[uint64(h.Sum32())%uint64(len(c.shards))]
}

func clone(t trip.Trip) trip.Trip {
	if t.FinishedAt != nil {
		v := *t.FinishedAt
		t.FinishedAt = &v
	}
	if t.LastPositionAt != nil {
		v := *t.LastPositionAt
		t.LastPositionAt = &v
	}
	return t
}

func (c *Cache) remove(ctx context.Context, s *shard, e *list.Element, reason string) {
	delete(s.entries, e.Value.(entry).value.ID)
	s.expiry.Remove(e.Value.(entry).expiry)
	s.order.Remove(e)
	c.size.Add(-1)
	if reason == "invalidate" {
		c.invalidations.Add(ctx, 1)
		return
	}
	c.evictions.Add(ctx, 1, metric.WithAttributes(attribute.String("reason", reason)))
}

func (c *Cache) GetByID(ctx context.Context, id uuid.UUID) (trip.Trip, error) {
	s := c.shard(id)
	missed := false
	for {
		if err := ctx.Err(); err != nil {
			return trip.Trip{}, err
		}
		s.mu.Lock()
		if e := s.entries[id]; e != nil {
			item := e.Value.(entry)
			if c.now().Before(item.expires) {
				s.order.MoveToFront(e)
				s.mu.Unlock()
				if !missed {
					c.requests.Add(ctx, 1, metric.WithAttributes(attribute.String("result", "hit")))
				}
				return clone(item.value), nil
			}
			c.remove(ctx, s, e, "ttl")
		}
		if !missed {
			c.requests.Add(ctx, 1, metric.WithAttributes(attribute.String("result", "miss")))
			missed = true
		}
		if f := s.flights[id]; f != nil {
			s.mu.Unlock()
			select {
			case <-ctx.Done():
				return trip.Trip{}, ctx.Err()
			case <-f.done:
				if f.cancelled {
					continue
				}
				return clone(f.value), f.err
			}
		}
		f := &flight{done: make(chan struct{})}
		s.flights[id] = f
		s.mu.Unlock()
		return c.load(ctx, id, s, f)
	}
}

func (c *Cache) load(ctx context.Context, id uuid.UUID, s *shard, f *flight) (trip.Trip, error) {
	completed := false
	defer func() {
		f.cancelled = !completed || (f.err != nil && ctx.Err() != nil)
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.flights[id] == f {
			delete(s.flights, id)
			if completed && f.err == nil {
				now := c.now()
				c.expire(ctx, s, now)
				if len(s.entries) == s.capacity {
					c.remove(ctx, s, s.order.Back(), "size")
				}
				deadline := s.expiry.PushBack(id)
				s.entries[id] = s.order.PushFront(entry{value: clone(f.value), expires: now.Add(c.ttl), expiry: deadline})
				c.size.Add(1)
			}
		}
		close(f.done)
	}()
	f.value, f.err = c.source.GetByID(ctx, id)
	completed = true
	return clone(f.value), f.err
}

func (c *Cache) Invalidate(ctx context.Context, id uuid.UUID) {
	s := c.shard(id)
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.flights, id)
	if e := s.entries[id]; e != nil {
		c.remove(ctx, s, e, "invalidate")
	}
}

func (c *Cache) expire(ctx context.Context, s *shard, now time.Time) {
	for s.expiry.Len() > 0 {
		e := s.entries[s.expiry.Front().Value.(uuid.UUID)]
		if now.Before(e.Value.(entry).expires) {
			return
		}
		c.remove(ctx, s, e, "ttl")
	}
}

func (c *Cache) Run(ctx context.Context) {
	ticker := time.NewTicker(c.ttl)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			for i := range c.shards {
				s := &c.shards[i]
				s.mu.Lock()
				c.expire(ctx, s, c.now())
				s.mu.Unlock()
			}
		}
	}
}
