package kafka

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/mock/gomock"

	"github.com/BeganovR/Golang-BeganovR/internal/consumer/tripcommands"
	"github.com/BeganovR/Golang-BeganovR/internal/infra/resilience"
)

const commandsTopic = "trip.commands.v1"

func mockBroker(t *testing.T, handler commandHandler, producer recordProducer, traces trace.TracerProvider) *Broker {
	t.Helper()
	instruments, err := newMetrics(noop.NewMeterProvider())
	if err != nil {
		t.Fatal(err)
	}
	return &Broker{
		cfg: Config{
			CommandsTopic: commandsTopic, DLQTopic: commandsTopic + ".dlq",
			EventsTopic: "trip.events.v1", OperationTimeout: 2 * time.Second,
		},
		handler: handler, producer: producer, logger: slog.New(slog.DiscardHandler),
		tracer: traces.Tracer("test/kafka"), metrics: instruments,
	}
}

func commandRecord(offset int64, value string) *kgo.Record {
	return &kgo.Record{
		Topic: commandsTopic, Offset: offset, Value: []byte(value), Key: []byte("driver"),
		Headers: []kgo.RecordHeader{{Key: contentTypeKey, Value: []byte(tripcommands.ContentType)}},
	}
}

func TestDLQLogIncludesSQLStateWithoutDatabaseDetails(t *testing.T) {
	ctrl := gomock.NewController(t)
	producer := NewMockRecordProducer(ctrl)
	b := mockBroker(t, nil, producer, tracenoop.NewTracerProvider())
	var output bytes.Buffer
	b.logger = slog.New(slog.NewJSONHandler(&output, nil))
	cause := fmt.Errorf("create trip: %w", &pgconn.PgError{Code: "23503", Detail: "private database details"})
	producer.EXPECT().Produce(gomock.Any(), gomock.Any(), gomock.Any()).
		Do(func(_ context.Context, r *kgo.Record, ack func(*kgo.Record, error)) {
			recordHeaders := headers(r.Headers)
			if got := recordHeaders.Get("dlq.error"); got != "create trip failed" {
				t.Errorf("dlq.error = %q", got)
			}
			ack(r, nil)
		})

	if err := b.sendToDLQ(t.Context(), commandRecord(0, "private command body"), cause); err != nil {
		t.Fatal(err)
	}
	log := output.String()
	if !strings.Contains(log, `"sqlstate":"23503"`) || strings.Contains(log, "private") {
		t.Errorf("unexpected DLQ log: %s", log)
	}
}

func TestPartitionCommitsAfterDLQ(t *testing.T) {
	ctrl := gomock.NewController(t)
	handler, producer, committer := NewMockCommandHandler(ctrl), NewMockRecordProducer(ctrl), NewMockOffsetCommitter(ctrl)
	b := mockBroker(t, handler, producer, tracenoop.NewTracerProvider())

	first := commandRecord(0, "blocking")
	bad := commandRecord(1, "{")
	next := commandRecord(2, "follows bad command")
	firstCall := handler.EXPECT().Handle(gomock.Any(), first.Key, first.Value, tripcommands.ContentType).
		Return(false, nil)
	badCall := handler.EXPECT().Handle(gomock.Any(), bad.Key, bad.Value, tripcommands.ContentType).
		Return(false, tripcommands.ErrInvalidCommand)
	publishCall := producer.EXPECT().Produce(gomock.Any(), gomock.Any(), gomock.Any()).
		Do(func(_ context.Context, r *kgo.Record, ack func(*kgo.Record, error)) {
			if r.Topic != commandsTopic+".dlq" || string(r.Value) != string(bad.Value) {
				t.Errorf("unexpected DLQ message: %v", r)
			}
			ack(r, nil)
		})
	nextCall := handler.EXPECT().Handle(gomock.Any(), next.Key, next.Value, tripcommands.ContentType).Return(false, nil)
	gomock.InOrder(firstCall, badCall, publishCall, nextCall)
	committer.EXPECT().CommitRecords(gomock.Any(), next).After(nextCall).Return(nil)

	if result := b.processPartition(t.Context(), t.Context(), committer, []*kgo.Record{first, bad, next}, partitionRetry{}); result.err != nil {
		t.Fatal(result.err)
	}
}

func TestPartitionDoesNotAdvancePastFailedDLQ(t *testing.T) {
	ctrl := gomock.NewController(t)
	handler, producer, committer := NewMockCommandHandler(ctrl), NewMockRecordProducer(ctrl), NewMockOffsetCommitter(ctrl)
	b := mockBroker(t, handler, producer, tracenoop.NewTracerProvider())
	first := commandRecord(0, "ok")
	bad := commandRecord(1, "{")
	skipped := commandRecord(2, "must not run")
	brokerErr := kerr.MessageTooLarge

	gomock.InOrder(
		handler.EXPECT().Handle(gomock.Any(), first.Key, first.Value, tripcommands.ContentType).Return(false, nil),
		handler.EXPECT().Handle(gomock.Any(), bad.Key, bad.Value, tripcommands.ContentType).Return(false, tripcommands.ErrInvalidCommand),
		producer.EXPECT().Produce(gomock.Any(), gomock.Any(), gomock.Any()).
			Do(func(_ context.Context, r *kgo.Record, ack func(*kgo.Record, error)) { ack(r, brokerErr) }),
	)
	committer.EXPECT().CommitRecords(gomock.Any(), first).Return(nil)

	if result := b.processPartition(t.Context(), t.Context(), committer, []*kgo.Record{first, bad, skipped}, partitionRetry{}); !errors.Is(result.err, brokerErr) || !result.permanent || result.retry != bad {
		t.Fatalf("partition outcome: %+v", result)
	}
}

func TestPartitionDrainsCurrentRecordWhenStopped(t *testing.T) {
	ctrl := gomock.NewController(t)
	handler, committer := NewMockCommandHandler(ctrl), NewMockOffsetCommitter(ctrl)
	b := mockBroker(t, handler, nil, tracenoop.NewTracerProvider())
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	current := commandRecord(0, "current")
	next := commandRecord(1, "next")
	call := handler.EXPECT().Handle(gomock.Any(), current.Key, current.Value, tripcommands.ContentType).
		DoAndReturn(func(ctx context.Context, _, _ []byte, _ string) (bool, error) {
			stop()
			return false, ctx.Err()
		})
	committer.EXPECT().CommitRecords(gomock.Any(), current).After(call).
		DoAndReturn(func(ctx context.Context, _ ...*kgo.Record) error { return ctx.Err() })

	if result := b.processPartition(ctx, t.Context(), committer, []*kgo.Record{current, next}, partitionRetry{}); result.err != nil {
		t.Fatal(result.err)
	}
}

func TestPartitionRetriesDLQWithoutHandlingCommandAgain(t *testing.T) {
	ctrl := gomock.NewController(t)
	handler, producer, committer := NewMockCommandHandler(ctrl), NewMockRecordProducer(ctrl), NewMockOffsetCommitter(ctrl)
	b := mockBroker(t, handler, producer, tracenoop.NewTracerProvider())
	bad := commandRecord(4, "{")
	publish := func(err error) *gomock.Call {
		return producer.EXPECT().Produce(gomock.Any(), gomock.Any(), gomock.Any()).
			Do(func(_ context.Context, r *kgo.Record, ack func(*kgo.Record, error)) { ack(r, err) })
	}
	gomock.InOrder(
		handler.EXPECT().Handle(gomock.Any(), bad.Key, bad.Value, tripcommands.ContentType).Return(false, tripcommands.ErrInvalidCommand),
		publish(kerr.RequestTimedOut),
		publish(nil),
		committer.EXPECT().CommitRecords(gomock.Any(), bad).Return(nil),
	)
	records := []*kgo.Record{bad}
	first := b.processPartition(t.Context(), t.Context(), committer, records, partitionRetry{})
	if !errors.Is(first.err, kerr.RequestTimedOut) || first.permanent || first.retry != bad {
		t.Fatalf("first attempt: %+v", first)
	}
	second := b.processPartition(t.Context(), t.Context(), committer, records, first.failure)
	if second.err != nil {
		t.Fatal(second.err)
	}
}

func TestPublishRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		producer := NewMockRecordProducer(ctrl)
		b := mockBroker(t, nil, producer, tracenoop.NewTracerProvider())
		b.cfg.Retry = resilience.Policy{Attempts: 3, Initial: time.Millisecond, Max: time.Second, Multiplier: 2}
		original := commandRecord(0, "event")
		original.Topic = b.cfg.EventsTopic
		for _, failure := range []error{kerr.RequestTimedOut, kgo.ErrRecordRetries, nil} {
			producer.EXPECT().Produce(gomock.Any(), gomock.Any(), gomock.Any()).Do(func(_ context.Context, r *kgo.Record, ack func(*kgo.Record, error)) {
				if string(r.Value) != string(original.Value) || string(r.Key) != string(original.Key) {
					t.Error("record changed")
				}
				ack(r, failure)
			})
		}
		if err := b.publish(t.Context(), original); err != nil {
			t.Fatal(err)
		}
		producer.EXPECT().Produce(gomock.Any(), gomock.Any(), gomock.Any()).Do(func(_ context.Context, r *kgo.Record, ack func(*kgo.Record, error)) { ack(r, kerr.MessageTooLarge) })
		if err := b.publish(t.Context(), original); !errors.Is(err, kerr.MessageTooLarge) {
			t.Fatal(err)
		}
	})
}

func TestPublishRetriesMissingAcknowledgement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		producer := NewMockRecordProducer(gomock.NewController(t))
		b := mockBroker(t, nil, producer, tracenoop.NewTracerProvider())
		b.cfg.AttemptTimeout = 100 * time.Millisecond
		b.cfg.Retry = resilience.Policy{Attempts: 2, Initial: time.Millisecond, Max: time.Second, Multiplier: 2}
		gomock.InOrder(
			producer.EXPECT().Produce(gomock.Any(), gomock.Any(), gomock.Any()),
			producer.EXPECT().Produce(gomock.Any(), gomock.Any(), gomock.Any()).Do(func(_ context.Context, r *kgo.Record, ack func(*kgo.Record, error)) { ack(r, nil) }),
		)
		start := time.Now()
		if err := b.publish(t.Context(), &kgo.Record{Topic: b.cfg.EventsTopic}); err != nil {
			t.Fatal(err)
		}
		if elapsed := time.Since(start); elapsed != 101*time.Millisecond {
			t.Fatalf("elapsed = %s", elapsed)
		}
	})
}
