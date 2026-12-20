package container

import (
	"context"
	"errors"
	"sync"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/trace"

	"github.com/BeganovR/Golang-BeganovR/internal/domain/trip"
)

var (
	errEventQueueFull   = errors.New("completion event queue is full")
	errEventQueueClosed = errors.New("completion event queue is closed")
)

type completionPublisher interface {
	PublishCompleted(context.Context, trip.Trip) error
	ReportCompletedFailure(context.Context, uuid.UUID, error)
}

type completedTrip struct {
	trip   trip.Trip
	parent trace.SpanContext
}

type completionEvents struct {
	publisher completionPublisher
	queue     chan completedTrip
	mu        sync.Mutex
	closed    bool
}

func newCompletionEvents(publisher completionPublisher, capacity int) *completionEvents {
	return &completionEvents{publisher: publisher, queue: make(chan completedTrip, capacity)}
}

func (e *completionEvents) enqueue(ctx context.Context, completed trip.Trip) {
	event := completedTrip{trip: completed, parent: trace.SpanContextFromContext(ctx)}
	if err := e.offer(event); err != nil {
		e.publisher.ReportCompletedFailure(ctx, completed.ID, err)
	}
}

func (e *completionEvents) offer(event completedTrip) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return errEventQueueClosed
	}
	select {
	case e.queue <- event:
		return nil
	default:
		return errEventQueueFull
	}
}

func (e *completionEvents) close() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.closed = true
	close(e.queue)
}

func (e *completionEvents) run(ctx context.Context) {
	for event := range e.queue {
		eventCtx := trace.ContextWithSpanContext(ctx, event.parent)
		if err := ctx.Err(); err != nil {
			e.publisher.ReportCompletedFailure(eventCtx, event.trip.ID, err)
			continue
		}
		_ = e.publisher.PublishCompleted(eventCtx, event.trip)
	}
}
