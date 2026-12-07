package watch

import (
	"sync"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/BeganovR/Golang-BeganovR/internal/domain/trip"
)

const queueSize = 16

type Hub struct {
	mu          sync.Mutex
	closed      bool
	subscribers map[uuid.UUID]map[*subscription]struct{}
}

type subscription struct {
	positions chan trip.Position
	finished  chan struct{}
	done      chan struct{}
	draining  bool
	err       error
}

func New() *Hub {
	return &Hub{subscribers: make(map[uuid.UUID]map[*subscription]struct{})}
}

func (h *Hub) subscribe(id uuid.UUID) (*subscription, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil, false
	}
	sub := &subscription{
		positions: make(chan trip.Position, queueSize),
		finished:  make(chan struct{}),
		done:      make(chan struct{}),
	}
	if h.subscribers[id] == nil {
		h.subscribers[id] = make(map[*subscription]struct{})
	}
	h.subscribers[id][sub] = struct{}{}
	return sub, true
}

func (h *Hub) unsubscribe(id uuid.UUID, sub *subscription) {
	h.mu.Lock()
	defer h.mu.Unlock()
	subscribers := h.subscribers[id]
	if _, ok := subscribers[sub]; ok {
		close(sub.done)
		delete(subscribers, sub)
		if len(subscribers) == 0 {
			delete(h.subscribers, id)
		}
	}
}

func (h *Hub) Publish(position trip.Position) {
	h.mu.Lock()
	defer h.mu.Unlock()
	subscribers := h.subscribers[position.TripID]
	for sub := range subscribers {
		if sub.draining {
			continue
		}
		select {
		case sub.positions <- position:
		default:
			sub.err = status.Error(codes.ResourceExhausted, "position stream buffer is full")
			close(sub.done)
			delete(subscribers, sub)
		}
	}
	if len(subscribers) == 0 {
		delete(h.subscribers, position.TripID)
	}
}

func (h *Hub) Finish(id uuid.UUID) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for sub := range h.subscribers[id] {
		sub.finish()
	}
}

func (s *subscription) finish() {
	if !s.draining {
		s.draining = true
		close(s.finished)
		close(s.positions)
	}
}

func (h *Hub) Close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.closed = true
	for _, subscribers := range h.subscribers {
		for sub := range subscribers {
			close(sub.done)
		}
	}
	clear(h.subscribers)
}
