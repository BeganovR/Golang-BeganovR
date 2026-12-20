//go:build integration

package container

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/BeganovR/Golang-BeganovR/internal/consumer/tripcommands"
	"github.com/BeganovR/Golang-BeganovR/internal/domain/trip"
	"github.com/BeganovR/Golang-BeganovR/internal/grpc/trip/watch"
	"github.com/BeganovR/Golang-BeganovR/internal/infra/cache"
	"github.com/BeganovR/Golang-BeganovR/internal/infra/kafka"
	"github.com/BeganovR/Golang-BeganovR/internal/infra/postgres"
	"github.com/BeganovR/Golang-BeganovR/internal/infra/postgres/transaction"
	"github.com/BeganovR/Golang-BeganovR/internal/infra/resilience"
	"github.com/BeganovR/Golang-BeganovR/internal/infra/telemetry"
	commandrepo "github.com/BeganovR/Golang-BeganovR/internal/repository/command"
	"github.com/BeganovR/Golang-BeganovR/internal/repository/history"
	"github.com/BeganovR/Golang-BeganovR/internal/repository/idempotency"
	positionrepo "github.com/BeganovR/Golang-BeganovR/internal/repository/position"
	triprepo "github.com/BeganovR/Golang-BeganovR/internal/repository/trip"
	testdb "github.com/BeganovR/Golang-BeganovR/internal/testutil/postgres"
	"github.com/BeganovR/Golang-BeganovR/internal/usecase/trip/create"
	positionusecase "github.com/BeganovR/Golang-BeganovR/internal/usecase/trip/positions"
	workerpositions "github.com/BeganovR/Golang-BeganovR/internal/worker/positions"
)

func TestKafkaCommands(t *testing.T) {
	brokers := os.Getenv("BROKER_BROKERS")
	if brokers == "" {
		t.Fatal("set BROKER_BROKERS to run Kafka integration tests")
	}
	pool := testdb.NewPool(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	prefix := "tripgo.test." + uuid.NewString()
	cfg := kafka.Config{
		Brokers: strings.Split(brokers, ","), EventsTopic: prefix + ".events",
		CommandsTopic: prefix + ".commands", DLQTopic: prefix + ".dlq", Group: prefix,
		OperationTimeout: 6 * time.Second,
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.ProducerBatchMaxBytes(1<<20), kgo.ProducerBatchCompression(kgo.NoCompression()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	admin := kadm.NewClient(client)
	topics := []string{cfg.CommandsTopic, cfg.DLQTopic, cfg.EventsTopic}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		deletedGroups, err := admin.DeleteGroups(ctx, cfg.Group, cfg.Group+".small-dlq")
		if err := errors.Join(err, deletedGroups.Error()); err != nil {
			t.Errorf("delete test groups: %v", err)
		}
		deleted, err := admin.DeleteTopics(ctx, topics...)
		if err := errors.Join(err, deleted.Error()); err != nil {
			t.Errorf("delete test topics: %v", err)
		}
	})
	limit := strconv.Itoa(kafka.DefaultDLQMaxBatchBytes)
	created, err := admin.CreateTopics(ctx, 1, 1, map[string]*string{"max.message.bytes": &limit}, cfg.DLQTopic, cfg.EventsTopic)
	if err := errors.Join(err, created.Error()); err != nil {
		t.Fatalf("create test topics: %v", err)
	}
	created, err = admin.CreateTopics(ctx, 2, 1, nil, cfg.CommandsTopic)
	if err := errors.Join(err, created.Error()); err != nil {
		t.Fatalf("create test commands topic: %v", err)
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	meter := metricnoop.NewMeterProvider()
	spans := tracetest.NewSpanRecorder()
	traces := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	tracer, err := postgres.NewTracer(traces, meter)
	if err != nil {
		t.Fatal(err)
	}
	pgConfig := pool.Config()
	pgConfig.ConnConfig.Tracer = tracer
	tracedPool, err := pgxpool.NewWithConfig(ctx, pgConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tracedPool.Close)
	trips := triprepo.New(tracedPool)
	metrics, err := telemetry.NewTrips(meter, trips, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	txm := transaction.New(tracedPool, logger, time.Second)
	creator := create.New(txm, trips, history.New(tracedPool), idempotency.New(tracedPool), time.Hour, logger, metrics, time.Now, nil)
	commands := create.NewCommand(creator, commandrepo.New(tracedPool))
	firstID, firstDriver := uuid.New(), uuid.New()
	started, release := make(chan struct{}), make(chan struct{})
	var signalFirst sync.Once
	executor := commandExecutor(func(ctx context.Context, id uuid.UUID, input trip.Trip) (bool, error) {
		if id == firstID {
			signalFirst.Do(func() { close(started) })
			select {
			case <-release:
			case <-ctx.Done():
				return false, ctx.Err()
			}
		}
		return commands.Execute(ctx, id, input)
	})
	handler := tripcommands.New(executor)
	broker, err := kafka.New(cfg, handler, logger, traces, meter)
	if err != nil {
		t.Fatal(err)
	}
	startBroker(t, broker)

	ctxTrace, parent := traces.Tracer("integration").Start(ctx, "finish")
	now := time.Now().UTC()
	err = broker.PublishCompleted(ctxTrace, trip.Trip{ID: uuid.New(), StartedAt: now, FinishedAt: &now})
	parent.End()
	if err != nil {
		t.Fatal(err)
	}
	event := topicRecords(t, ctx, cfg, cfg.EventsTopic, 1)[0]
	valid := commandRecord(t, cfg.CommandsTopic, firstID, firstDriver)
	if err := client.ProduceSync(ctx, valid).FirstErr(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("first partition did not start")
	}
	secondID, secondDriver := uuid.New(), uuid.New()
	independent := commandRecord(t, cfg.CommandsTopic, secondID, secondDriver)
	independent.Partition = 1
	for _, header := range event.Headers {
		if header.Key == "traceparent" {
			independent.Headers = append(independent.Headers, header)
		}
	}
	if err := client.ProduceSync(ctx, independent).FirstErr(); err != nil {
		t.Fatal(err)
	}
	waitForOffset(t, ctx, admin, cfg, independent.Partition, independent.Offset+1)
	close(release)

	conflictID := uuid.New()
	duplicate := commandRecord(t, cfg.CommandsTopic, firstID, firstDriver)
	conflict := commandRecord(t, cfg.CommandsTopic, conflictID, firstDriver)
	broken := commandRecord(t, cfg.CommandsTopic, uuid.New(), secondDriver)
	broken.Value = make([]byte, 1048400)
	if _, err := rand.Read(broken.Value); err != nil {
		t.Fatal(err)
	}
	broken.Value[0], broken.Value[1] = '{', 0xff
	next := commandRecord(t, cfg.CommandsTopic, uuid.New(), uuid.New())
	if err := client.ProduceSync(ctx, duplicate, conflict, broken, next).FirstErr(); err != nil {
		t.Fatal(err)
	}
	waitForOffset(t, ctx, admin, cfg, next.Partition, next.Offset+1)
	assertKafkaTrace(t, spans.Ended(), parent.SpanContext().TraceID())

	if got := testdb.Count(t, pool, "trips"); got != 3 {
		t.Errorf("created %d trips, want 3", got)
	}
	if got := testdb.Count(t, pool, "processed_commands"); got != 3 {
		t.Errorf("recorded %d commands, want 3", got)
	}
	var exists bool
	if err := pool.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM processed_commands WHERE command_id = $1)", conflictID).Scan(&exists); err != nil || exists {
		t.Fatalf("rejected command claimed: exists=%t, err=%v", exists, err)
	}
	assertDLQ(t, ctx, cfg, broken)

	smallDLQ := cfg
	smallDLQ.Group += ".small-dlq"
	smallDLQ.DLQMaxBatchBytes = 1024
	restricted, err := kafka.New(smallDLQ, handler, logger, traces, meter)
	if err != nil {
		t.Fatal(err)
	}
	startBroker(t, restricted)
	waitForOffset(t, ctx, admin, smallDLQ, broken.Partition, broken.Offset)

	follows := commandRecord(t, cfg.CommandsTopic, uuid.New(), uuid.New())
	follows.Partition = 1
	if err := client.ProduceSync(ctx, follows).FirstErr(); err != nil {
		t.Fatal(err)
	}
	waitForOffset(t, ctx, admin, smallDLQ, follows.Partition, follows.Offset+1)
	waitForOffset(t, ctx, admin, smallDLQ, broken.Partition, broken.Offset)
}

func startBroker(t *testing.T, broker *kafka.Broker) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- broker.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		defer broker.Close()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("stop consumer: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("consumer did not stop")
		}
	})
}

func commandRecord(t *testing.T, topic string, id, driver uuid.UUID) *kgo.Record {
	t.Helper()
	point := map[string]float64{"latitude": 59.93, "longitude": 30.31}
	value, err := json.Marshal(map[string]any{
		"command_id": id, "driver_id": driver, "user_id": uuid.New(),
		"start_point": point, "end_point": point, "price": 100, "issued_at": time.Now().UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	return &kgo.Record{
		Topic: topic, Key: []byte(driver.String()), Value: value,
		Headers: []kgo.RecordHeader{{Key: "content-type", Value: []byte("application/json")}},
	}
}

func waitForOffset(t *testing.T, ctx context.Context, admin *kadm.Client, cfg kafka.Config, partition int32, want int64) {
	t.Helper()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		offsets, err := admin.FetchOffsets(ctx, cfg.Group)
		offset, present := offsets.Lookup(cfg.CommandsTopic, partition)
		if err == nil && present && offset.Err == nil && offset.At == want {
			return
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatalf("committed offset = %d, want %d: %v (%v)", offset.At, want, err, ctx.Err())
		}
	}
}

type commandExecutor func(context.Context, uuid.UUID, trip.Trip) (bool, error)

func (e commandExecutor) Execute(ctx context.Context, id uuid.UUID, input trip.Trip) (bool, error) {
	return e(ctx, id, input)
}

func assertDLQ(t *testing.T, ctx context.Context, cfg kafka.Config, broken *kgo.Record) {
	t.Helper()
	for _, record := range topicRecords(t, ctx, cfg, cfg.DLQTopic, 2) {
		if !bytes.Equal(record.Value, broken.Value) || !bytes.Equal(record.Key, broken.Key) {
			continue
		}
		expected := map[string]string{
			"content-type":           "application/json",
			"dlq.reason":             "invalid_command",
			"dlq.error":              "invalid create trip command: invalid JSON or field type",
			"dlq.original_topic":     broken.Topic,
			"dlq.original_partition": strconv.FormatInt(int64(broken.Partition), 10),
			"dlq.original_offset":    strconv.FormatInt(broken.Offset, 10),
		}
		actual := make(map[string]string, len(record.Headers))
		for _, header := range record.Headers {
			actual[header.Key] = string(header.Value)
		}
		for key, value := range expected {
			if actual[key] != value {
				t.Errorf("DLQ %s = %q, want %q", key, actual[key], value)
			}
		}
		if _, err := time.Parse(time.RFC3339Nano, actual["dlq.occurred_at"]); err != nil {
			t.Errorf("invalid DLQ time: %v", err)
		}
		return
	}
	t.Fatal("malformed record missing from DLQ")
}

func topicRecords(t *testing.T, ctx context.Context, cfg kafka.Config, topic string, count int) []*kgo.Record {
	t.Helper()
	reader, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: kgo.NewOffset().AtStart()}}))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	var records []*kgo.Record
	for len(records) < count {
		batch := reader.PollRecords(ctx, count-len(records))
		if err := batch.Err(); err != nil {
			t.Fatal(err)
		}
		records = append(records, batch.Records()...)
	}
	return records
}

func assertKafkaTrace(t *testing.T, spans []sdktrace.ReadOnlySpan, id trace.TraceID) {
	t.Helper()
	var published, consumed trace.SpanID
	for _, span := range spans {
		if span.SpanContext().TraceID() != id {
			continue
		}
		switch span.Name() {
		case "publish":
			published = span.SpanContext().SpanID()
		case "consume":
			if !published.IsValid() || span.Parent().SpanID() != published {
				t.Fatal("consumer did not continue the Kafka publish span")
			}
			consumed = span.SpanContext().SpanID()
		}
	}
	for _, span := range spans {
		if span.SpanContext().TraceID() == id && consumed.IsValid() && span.Parent().SpanID() == consumed &&
			hasAttribute(span.Attributes(), "db.operation.name", "INSERT") &&
			hasAttribute(span.Attributes(), "db.collection.name", "trips") {
			return
		}
	}
	t.Fatal("same trace does not include publish, consume and PostgreSQL trip insert")
}

func hasAttribute(attributes []attribute.KeyValue, key attribute.Key, value string) bool {
	for _, a := range attributes {
		if a.Key == key && a.Value.AsString() == value {
			return true
		}
	}
	return false
}

func TestKafkaPublishRetry(t *testing.T) {
	brokers := os.Getenv("BROKER_BROKERS")
	if brokers == "" {
		t.Fatal("set BROKER_BROKERS to run Kafka integration tests")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	topic := "tripgo.test.retry." + uuid.NewString()
	client, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(brokers, ",")...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	admin := kadm.NewClient(client)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		deleted, err := admin.DeleteTopics(ctx, topic)
		if err := errors.Join(err, deleted.Error()); err != nil {
			t.Error(err)
		}
	})
	reader := sdkmetric.NewManualReader()
	meters := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() {
		if err := meters.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	cfg := kafka.Config{Brokers: strings.Split(brokers, ","), EventsTopic: topic, OperationTimeout: 15 * time.Second, Retry: resilience.Policy{Attempts: 10, Initial: 100 * time.Millisecond, Max: time.Second, Multiplier: 2}}
	broker, err := kafka.New(cfg, nil, slog.New(slog.DiscardHandler), tracenoop.NewTracerProvider(), meters)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(broker.Close)
	done := make(chan error, 1)
	now := time.Now()
	go func() {
		done <- broker.PublishCompleted(ctx, trip.Trip{ID: uuid.New(), StartedAt: now, FinishedAt: &now})
	}()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		var data metricdata.ResourceMetrics
		if err := reader.Collect(ctx, &data); err != nil {
			t.Fatal(err)
		}
		retried := false
		for _, scope := range data.ScopeMetrics {
			for _, m := range scope.Metrics {
				if m.Name == "tripgo.retry.attempts" {
					for _, p := range m.Data.(metricdata.Sum[int64]).DataPoints {
						outcome, _ := p.Attributes.Value(attribute.Key("outcome"))
						if outcome.AsString() == "retry" && p.Value > 0 {
							retried = true
						}
					}
				}
			}
		}
		if retried {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("publish ended before retry: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-ticker.C:
		}
	}
	created, err := admin.CreateTopics(ctx, 1, 1, nil, topic)
	if err := errors.Join(err, created.Error()); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if got := topicRecords(t, ctx, cfg, topic, 1); len(got) != 1 {
		t.Fatalf("records=%d", len(got))
	}
}

func TestCacheInvalidationAfterPosition(t *testing.T) {
	pool := testdb.NewPool(t)
	trips := triprepo.New(pool)
	logger := slog.New(slog.DiscardHandler)
	meters := metricnoop.NewMeterProvider()
	traces := tracenoop.NewTracerProvider()
	metrics, err := telemetry.NewPositions(meters)
	if err != nil {
		t.Fatal(err)
	}
	cached, err := cache.New(trips, 1, 10, time.Minute, time.Now, meters.Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	poller := workerpositions.New(workerpositions.Config{}, trips, nil, metrics, traces, logger)
	activity := tripActivity{
		Usecase:    positionusecase.New(transaction.New(pool, logger, time.Second), trips, positionrepo.New(pool), poller, metrics, time.Now),
		watch:      watch.New(),
		invalidate: cached.Invalidate,
	}
	input := trip.Trip{ID: uuid.New(), UserID: uuid.New(), DriverID: uuid.New(), Status: trip.TripStatusActive, StartedAt: trip.Now()}
	if err := trips.Create(t.Context(), input); err != nil {
		t.Fatal(err)
	}
	before, err := cached.GetByID(t.Context(), input.ID)
	if err != nil || before.LastPositionAt != nil {
		t.Fatalf("before = %v, error = %v", before, err)
	}
	saved, err := activity.Save(t.Context(), trip.Position{TripID: input.ID, RecordedAt: trip.Now()})
	if err != nil {
		t.Fatal(err)
	}
	after, err := cached.GetByID(t.Context(), input.ID)
	if err != nil || after.LastPositionAt == nil || !after.LastPositionAt.Equal(saved.RecordedAt) {
		t.Fatalf("after = %v, error = %v", after, err)
	}
}
