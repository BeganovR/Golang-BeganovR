package kafka

import (
	"fmt"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/BeganovR/Golang-BeganovR/internal/infra/resilience"
)

const DefaultDLQMaxBatchBytes = (1 << 20) + (4 << 10)

type Config struct {
	Retry            resilience.Policy
	Brokers          []string
	EventsTopic      string
	CommandsTopic    string
	DLQTopic         string
	DLQMaxBatchBytes int32
	Group            string
	OperationTimeout time.Duration
	AttemptTimeout   time.Duration
}

type Broker struct {
	cfg        Config
	producer   recordProducer
	admin      *kadm.Client
	handler    commandHandler
	logger     *slog.Logger
	tracer     trace.Tracer
	propagator propagation.TraceContext
	metrics    *metrics
}

func New(cfg Config, handler commandHandler, logger *slog.Logger, traces trace.TracerProvider,
	meters metric.MeterProvider,
) (*Broker, error) {
	instruments, err := newMetrics(meters)
	if err != nil {
		return nil, err
	}
	cfg.Retry, err = cfg.Retry.WithMetrics(meters.Meter("tripgo/kafka"), "kafka")
	if err != nil {
		return nil, err
	}
	if cfg.DLQMaxBatchBytes == 0 {
		cfg.DLQMaxBatchBytes = DefaultDLQMaxBatchBytes
	}
	if cfg.DLQMaxBatchBytes < 512 || cfg.DLQMaxBatchBytes > 1<<30 {
		return nil, fmt.Errorf("DLQ batch size must be between 512 and %d bytes", 1<<30)
	}
	producer, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...),
		kgo.RecordDeliveryTimeout(max(time.Second, cfg.OperationTimeout)),
		kgo.RecordRetries(0),
		kgo.AllowIdempotentProduceCancellation(),
		kgo.ProducerBatchMaxBytesFn(func(topic string) int32 {
			if topic == cfg.DLQTopic {
				return cfg.DLQMaxBatchBytes
			}
			return 1_000_012
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("create Kafka producer: %w", err)
	}
	return &Broker{
		cfg: cfg, producer: producer, admin: kadm.NewClient(producer), handler: handler, logger: logger,
		tracer: traces.Tracer("tripgo/kafka"), metrics: instruments,
	}, nil
}

func (b *Broker) Close() {
	b.producer.Close()
}
