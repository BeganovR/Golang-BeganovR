package kafka

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/mock/gomock"

	"github.com/BeganovR/Golang-BeganovR/internal/consumer/tripcommands"
	"github.com/BeganovR/Golang-BeganovR/internal/domain/trip"
)

func TestKafkaPropagatesTraceContext(t *testing.T) {
	ctrl := gomock.NewController(t)
	handler, producer := NewMockCommandHandler(ctrl), NewMockRecordProducer(ctrl)
	recorder := tracetest.NewSpanRecorder()
	traces := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	b := mockBroker(t, handler, producer, traces)
	ctx, parent := traces.Tracer("test").Start(t.Context(), "request")
	defer parent.End()

	command := commandRecord(0, "command")
	producer.EXPECT().Produce(gomock.Any(), gomock.Any(), gomock.Any()).
		Do(func(_ context.Context, r *kgo.Record, ack func(*kgo.Record, error)) {
			command.Headers = append(command.Headers, r.Headers...)
			ack(r, nil)
		})
	now := time.Now()
	if err := b.PublishCompleted(ctx, trip.Trip{ID: uuid.New(), StartedAt: now, FinishedAt: &now}); err != nil {
		t.Fatal(err)
	}
	handler.EXPECT().Handle(gomock.Any(), command.Key, command.Value, tripcommands.ContentType).
		DoAndReturn(func(ctx context.Context, _, _ []byte, _ string) (bool, error) {
			if got := trace.SpanContextFromContext(ctx).TraceID(); got != parent.SpanContext().TraceID() {
				t.Errorf("trace ID from consumer = %s, want %s", got, parent.SpanContext().TraceID())
			}
			return false, nil
		})
	if err := b.handleRecord(t.Context(), command, nil); err != nil {
		t.Fatal(err)
	}
	spans := recorder.Ended()
	if len(spans) != 2 || spans[0].Name() != "publish" || spans[1].Name() != "consume" ||
		spans[1].Parent().SpanID() != spans[0].SpanContext().SpanID() {
		t.Fatalf("unexpected Kafka spans: %v", spans)
	}
}
