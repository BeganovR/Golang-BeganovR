package config

import (
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strings"
	"time"

	"github.com/caarlos0/env/v11"

	"github.com/BeganovR/Golang-BeganovR/internal/infra/resilience"
)

type Config struct {
	PushBreakerFailures  int           `env:"PUSH_BREAKER_FAILURES" envDefault:"5"`
	PushBreakerSuccesses int           `env:"PUSH_BREAKER_SUCCESSES" envDefault:"2"`
	PushBreakerCooldown  time.Duration `env:"PUSH_BREAKER_COOLDOWN" envDefault:"5s"`

	RetryAttempts     int           `env:"PUSH_RETRY_MAX_ATTEMPTS" envDefault:"3"`
	BackoffInitial    time.Duration `env:"PUSH_BACKOFF_INITIAL" envDefault:"100ms"`
	BackoffMax        time.Duration `env:"PUSH_BACKOFF_MAX" envDefault:"2s"`
	BackoffMultiplier float64       `env:"PUSH_BACKOFF_MULTIPLIER" envDefault:"2.0"`
	BackoffJitter     float64       `env:"PUSH_BACKOFF_JITTER" envDefault:"0.2"`
	PushRateRPS       float64       `env:"PUSH_RATE_LIMIT_RPS" envDefault:"20"`
	PushRateBurst     int           `env:"PUSH_RATE_LIMIT_BURST" envDefault:"40"`
	CacheTTL          time.Duration `env:"CACHE_TTL" envDefault:"30s"`
	CacheMaxEntries   int           `env:"CACHE_MAX_ENTRIES" envDefault:"10000"`
	CacheShards       int           `env:"CACHE_SHARDS" envDefault:"16"`

	HTTPAddr        string        `env:"HTTP_ADDR,required,notEmpty"`
	GRPCAddr        string        `env:"GRPC_ADDR,notEmpty" envDefault:":9091"`
	LogLevel        slog.Level    `env:"LOG_LEVEL,required,notEmpty"`
	ShutdownTimeout time.Duration `env:"SHUTDOWN_TIMEOUT,required,notEmpty"`

	HTTPReadTimeout       time.Duration `env:"HTTP_READ_TIMEOUT" envDefault:"5s"`
	HTTPReadHeaderTimeout time.Duration `env:"HTTP_READ_HEADER_TIMEOUT" envDefault:"5s"`
	HTTPWriteTimeout      time.Duration `env:"HTTP_WRITE_TIMEOUT" envDefault:"10s"`
	HTTPIdleTimeout       time.Duration `env:"HTTP_IDLE_TIMEOUT" envDefault:"60s"`

	IdempotencyKeyTTL        time.Duration `env:"IDEMPOTENCY_KEY_TTL" envDefault:"24h"`
	IdempotencyPurgeInterval time.Duration `env:"IDEMPOTENCY_PURGE_INTERVAL" envDefault:"1h"`

	PositionCheckInterval time.Duration `env:"POSITION_CHECK_INTERVAL" envDefault:"30s"`
	PositionStaleAfter    time.Duration `env:"POSITION_STALE_AFTER" envDefault:"60s"`
	PositionWorkers       int           `env:"POSITION_WORKERS" envDefault:"4"`
	PositionQueueSize     int           `env:"POSITION_QUEUE_SIZE" envDefault:"100"`
	PositionScanBatchSize int           `env:"POSITION_SCAN_BATCH_SIZE" envDefault:"100"`
	PushGRPCAddr          string        `env:"PUSH_GRPC_ADDR,required,notEmpty"`
	PushAttemptTimeout    time.Duration `env:"PUSH_ATTEMPT_TIMEOUT" envDefault:"500ms"`
	PushRequestTimeout    time.Duration `env:"PUSH_REQUEST_TIMEOUT" envDefault:"1s"`

	BrokerBrokers          []string      `env:"BROKER_BROKERS,required,notEmpty"`
	BrokerAttemptTimeout   time.Duration `env:"BROKER_ATTEMPT_TIMEOUT" envDefault:"1s"`
	BrokerTimeout          time.Duration `env:"BROKER_TIMEOUT" envDefault:"3s"`
	BrokerDLQMaxBatchBytes int32         `env:"BROKER_DLQ_MAX_BATCH_BYTES" envDefault:"1052672"`
	EventQueueSize         int           `env:"EVENT_QUEUE_SIZE" envDefault:"64"`
	TripEventsTopic        string        `env:"TRIP_EVENTS_TOPIC,notEmpty" envDefault:"trip.events.v1"`
	TripCommandsTopic      string        `env:"TRIP_COMMANDS_TOPIC,notEmpty" envDefault:"trip.commands.v1"`
	TripCommandsDLQTopic   string        `env:"TRIP_COMMANDS_DLQ_TOPIC,notEmpty" envDefault:"trip.commands.v1.dlq"`
	ConsumerGroup          string        `env:"CONSUMER_GROUP,notEmpty" envDefault:"trip-service"`

	DatabaseURL             string        `env:"DATABASE_URL,required,notEmpty"`
	DatabaseMaxConns        int32         `env:"DATABASE_MAX_CONNS,required,notEmpty"`
	DatabaseMinConns        int32         `env:"DATABASE_MIN_CONNS,required,notEmpty"`
	DatabaseMaxConnLifetime time.Duration `env:"DATABASE_MAX_CONN_LIFETIME,required,notEmpty"`
	DatabaseConnectTimeout  time.Duration `env:"DATABASE_CONNECT_TIMEOUT,required,notEmpty"`
	DatabaseQueryTimeout    time.Duration `env:"DATABASE_QUERY_TIMEOUT,required,notEmpty"`
}

func Load() (Config, error) {
	cfg, err := env.ParseAs[Config]()
	if err != nil {
		return Config{}, err
	}
	for i, broker := range cfg.BrokerBrokers {
		cfg.BrokerBrokers[i] = strings.TrimSpace(broker)
	}
	if err := cfg.validate(); err != nil {
		return Config{}, fmt.Errorf("invalid config: %w", err)
	}
	return cfg, nil
}

func (c Config) RetryPolicy() resilience.Policy {
	return resilience.Policy{Attempts: c.RetryAttempts, Initial: c.BackoffInitial, Max: c.BackoffMax, Multiplier: c.BackoffMultiplier, Jitter: c.BackoffJitter}
}

func (c Config) validate() error {
	durations := []struct {
		name  string
		value time.Duration
	}{
		{"SHUTDOWN_TIMEOUT", c.ShutdownTimeout},
		{"HTTP_READ_TIMEOUT", c.HTTPReadTimeout},
		{"HTTP_READ_HEADER_TIMEOUT", c.HTTPReadHeaderTimeout},
		{"HTTP_WRITE_TIMEOUT", c.HTTPWriteTimeout},
		{"HTTP_IDLE_TIMEOUT", c.HTTPIdleTimeout},
		{"IDEMPOTENCY_KEY_TTL", c.IdempotencyKeyTTL},
		{"IDEMPOTENCY_PURGE_INTERVAL", c.IdempotencyPurgeInterval},
		{"POSITION_CHECK_INTERVAL", c.PositionCheckInterval},
		{"POSITION_STALE_AFTER", c.PositionStaleAfter},
		{"PUSH_REQUEST_TIMEOUT", c.PushRequestTimeout},
		{"PUSH_ATTEMPT_TIMEOUT", c.PushAttemptTimeout},
		{"BROKER_TIMEOUT", c.BrokerTimeout},
		{"BROKER_ATTEMPT_TIMEOUT", c.BrokerAttemptTimeout},
		{"DATABASE_MAX_CONN_LIFETIME", c.DatabaseMaxConnLifetime},
		{"DATABASE_CONNECT_TIMEOUT", c.DatabaseConnectTimeout},
		{"DATABASE_QUERY_TIMEOUT", c.DatabaseQueryTimeout},
	}

	var errs []error
	if c.PushBreakerFailures < 1 || c.PushBreakerSuccesses < 1 || c.PushBreakerCooldown <= 0 {
		errs = append(errs, errors.New("invalid PUSH_BREAKER settings"))
	}

	if !c.RetryPolicy().Valid() {
		errs = append(errs, errors.New("invalid PUSH_RETRY_MAX_ATTEMPTS or PUSH_BACKOFF settings"))
	}
	if !(c.PushRateRPS > 0) || math.IsInf(c.PushRateRPS, 0) || c.PushRateBurst < 1 {
		errs = append(errs, errors.New("PUSH_RATE_LIMIT_RPS and PUSH_RATE_LIMIT_BURST must be positive"))
	}
	if c.CacheTTL <= 0 || c.CacheShards < 1 || c.CacheMaxEntries < c.CacheShards {
		errs = append(errs, errors.New("invalid CACHE_TTL, CACHE_SHARDS or CACHE_MAX_ENTRIES"))
	}

	for _, broker := range c.BrokerBrokers {
		if broker == "" {
			errs = append(errs, errors.New("BROKER_BROKERS contains an empty address"))
			break
		}
	}
	if c.TripEventsTopic == c.TripCommandsTopic || c.TripEventsTopic == c.TripCommandsDLQTopic ||
		c.TripCommandsTopic == c.TripCommandsDLQTopic {
		errs = append(errs, errors.New("event, command, and DLQ topics must be distinct"))
	}
	if c.BrokerDLQMaxBatchBytes < 512 || c.BrokerDLQMaxBatchBytes > 1<<30 {
		errs = append(errs, errors.New("BROKER_DLQ_MAX_BATCH_BYTES must be between 512 and 1073741824"))
	}
	for _, d := range durations {
		if d.value <= 0 {
			errs = append(errs, fmt.Errorf("%s must be positive, got %s", d.name, d.value))
		}
	}
	if c.DatabaseMaxConns < 1 {
		errs = append(errs, fmt.Errorf("DATABASE_MAX_CONNS must be at least 1, got %d", c.DatabaseMaxConns))
	}
	if c.DatabaseMinConns < 0 || c.DatabaseMinConns > c.DatabaseMaxConns {
		errs = append(errs, fmt.Errorf("DATABASE_MIN_CONNS must be between 0 and DATABASE_MAX_CONNS, got %d", c.DatabaseMinConns))
	}
	for _, size := range []struct {
		name  string
		value int
	}{
		{"POSITION_WORKERS", c.PositionWorkers},
		{"POSITION_QUEUE_SIZE", c.PositionQueueSize},
		{"POSITION_SCAN_BATCH_SIZE", c.PositionScanBatchSize},
		{"EVENT_QUEUE_SIZE", c.EventQueueSize},
	} {
		if size.value < 1 {
			errs = append(errs, fmt.Errorf("%s must be at least 1, got %d", size.name, size.value))
		}
	}
	return errors.Join(errs...)
}
