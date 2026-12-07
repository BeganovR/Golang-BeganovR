package container

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/trace"

	"github.com/BeganovR/Golang-BeganovR/internal/domain/trip"
	"github.com/BeganovR/Golang-BeganovR/internal/grpc/trip/watch"
	httpfinish "github.com/BeganovR/Golang-BeganovR/internal/http/trip/finish"
)

type finishFunc func(context.Context, uuid.UUID) (trip.Trip, error)

func (f finishFunc) Execute(ctx context.Context, id uuid.UUID) (trip.Trip, error) {
	return f(ctx, id)
}

type eventPublisher struct {
	publish func(context.Context, trip.Trip) error
	failed  chan error
}

func (p eventPublisher) PublishCompleted(ctx context.Context, event trip.Trip) error {
	return p.publish(ctx, event)
}

func (p eventPublisher) ReportCompletedFailure(_ context.Context, _ uuid.UUID, err error) {
	p.failed <- err
}

func TestFinishRespondsWhileKafkaIsBlocked(t *testing.T) {
	ctx, stop := context.WithCancel(t.Context())
	published := make(chan trace.SpanContext, 1)
	parent := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}, TraceFlags: trace.FlagsSampled,
	})
	events := newCompletionEvents(eventPublisher{
		publish: func(ctx context.Context, _ trip.Trip) error {
			published <- trace.SpanContextFromContext(ctx)
			<-ctx.Done()
			return ctx.Err()
		},
	}, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		events.run(ctx)
	}()
	defer func() {
		stop()
		events.close()
		waitResult(t, done)
	}()
	tripID := uuid.New()
	activity := &tripActivity{events: events, watch: watch.New(), finish: finishFunc(
		func(_ context.Context, id uuid.UUID) (trip.Trip, error) {
			return trip.Trip{ID: id, Status: trip.TripStatusCompleted}, nil
		},
	)}
	handler := httpfinish.New(activity, time.Second)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler.Handle(w, r.WithContext(trace.ContextWithSpanContext(r.Context(), parent)), tripID)
	}))
	server.Config.WriteTimeout = 500 * time.Millisecond
	server.Start()
	t.Cleanup(server.Close)
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL, http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	response, err := server.Client().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	if err := response.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK {
		t.Fatalf("finish status = %d, want 200", response.StatusCode)
	}
	if got := waitResult(t, published); !got.Equal(parent) {
		t.Errorf("publish parent = %v, want %v", got, parent)
	}
}

func TestCompletionQueueReportsFullAndUndrainedEvents(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	publisher := eventPublisher{failed: make(chan error, 2)}
	events := newCompletionEvents(publisher, 1)
	events.enqueue(ctx, trip.Trip{ID: uuid.New()})
	events.enqueue(ctx, trip.Trip{ID: uuid.New()})
	events.close()
	cancel()
	events.run(ctx)

	for _, want := range []error{errEventQueueFull, context.Canceled} {
		if got := waitResult(t, publisher.failed); !errors.Is(got, want) {
			t.Errorf("event failure = %v, want %v", got, want)
		}
	}
}
