package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/BeganovR/Golang-BeganovR/internal/consumer/tripcommands"
	"github.com/BeganovR/Golang-BeganovR/internal/domain/trip"
	"github.com/BeganovR/Golang-BeganovR/internal/infra/resilience"
)

const (
	eventType      = "trip.completed"
	contentTypeKey = "content-type"
	messagingTopic = "messaging.destination.name"
)

type completedEvent struct {
	EventID    uuid.UUID `json:"event_id"`
	EventType  string    `json:"event_type"`
	TripID     uuid.UUID `json:"trip_id"`
	UserID     uuid.UUID `json:"user_id"`
	DriverID   uuid.UUID `json:"driver_id"`
	Price      int64     `json:"price"`
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	OccurredAt time.Time `json:"occurred_at"`
}

func completedRecord(topic string, t trip.Trip, now time.Time) (*kgo.Record, error) {
	if t.FinishedAt == nil {
		return nil, errors.New("completed trip has no finish time")
	}
	id, err := uuid.NewRandom()
	if err != nil {
		return nil, fmt.Errorf("generate event id: %w", err)
	}
	value, err := json.Marshal(completedEvent{
		EventID: id, EventType: eventType, TripID: t.ID, UserID: t.UserID, DriverID: t.DriverID, Price: t.Price,
		StartedAt: t.StartedAt.UTC(), FinishedAt: t.FinishedAt.UTC(), OccurredAt: now.UTC(),
	})
	if err != nil {
		return nil, fmt.Errorf("encode trip completed event: %w", err)
	}
	return &kgo.Record{
		Topic: topic,
		Key:   []byte(t.ID.String()),
		Value: value,
		Headers: []kgo.RecordHeader{
			{Key: "event_type", Value: []byte(eventType)},
			{Key: "event_id", Value: []byte(id.String())},
			{Key: contentTypeKey, Value: []byte(tripcommands.ContentType)},
		},
	}, nil
}

func (b *Broker) PublishCompleted(ctx context.Context, t trip.Trip) error {
	record, err := completedRecord(b.cfg.EventsTopic, t, time.Now())
	if err == nil {
		err = b.publish(ctx, record)
	}
	if err != nil {
		b.ReportCompletedFailure(ctx, t.ID, err)
		return err
	}
	b.metrics.observeEvent(ctx, "ok")
	return nil
}

func (b *Broker) ReportCompletedFailure(ctx context.Context, id uuid.UUID, err error) {
	b.metrics.observeEvent(ctx, "error")
	b.logger.ErrorContext(ctx, "trip completed event publish failed", "trip_id", id, "error", err)
}

func (b *Broker) publish(ctx context.Context, record *kgo.Record) (err error) {
	ctx, cancel := context.WithTimeout(ctx, b.cfg.OperationTimeout)
	defer cancel()
	topic := record.Topic
	ctx, span := b.tracer.Start(ctx, "publish", trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(attribute.String(messagingTopic, topic)))
	start := time.Now()
	defer func() {
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, "publish failed")
		}
		span.End()
		b.metrics.observePublish(ctx, topic, time.Since(start))
	}()
	if topic != b.cfg.DLQTopic {
		recordHeaders := headers(record.Headers)
		b.propagator.Inject(ctx, &recordHeaders)
		record.Headers = recordHeaders
	}

	if err := ctx.Err(); err != nil {
		return err
	}
	err = b.cfg.Retry.Do(ctx, func() error {
		attemptTimeout := b.cfg.AttemptTimeout
		if attemptTimeout <= 0 {
			attemptTimeout = b.cfg.OperationTimeout
			if b.cfg.Retry.Attempts > 1 {
				attemptTimeout = min(attemptTimeout, time.Second)
			}
		}
		attemptCtx, cancel := context.WithTimeout(ctx, attemptTimeout)
		defer cancel()
		copyRecord := *record
		ack := make(chan error, 1)
		b.producer.Produce(attemptCtx, &copyRecord, func(_ *kgo.Record, err error) { ack <- err })
		select {
		case err := <-ack:
			return err
		case <-attemptCtx.Done():
			return fmt.Errorf("broker acknowledgement not observed: %w", attemptCtx.Err())
		}
	}, func(err error) (bool, time.Duration) {
		var networkErr net.Error
		return kerr.IsRetriable(err) || errors.Is(err, context.DeadlineExceeded) ||
			errors.Is(err, kgo.ErrRecordTimeout) || errors.Is(err, kgo.ErrRecordRetries) ||
			errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE) ||
			errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || (errors.As(err, &networkErr) && networkErr.Timeout()), resilience.UseBackoff
	})
	if err != nil {
		return fmt.Errorf("publish to %s: %w", topic, err)
	}
	return nil
}
