package config_test

import (
	"testing"
	"time"

	"github.com/BeganovR/Golang-BeganovR/internal/config"
)

func TestLoad(t *testing.T) {
	const (
		minConnsEnv = "DATABASE_MIN_CONNS"
		brokersEnv  = "BROKER_BROKERS"
	)
	for _, tc := range []struct {
		name  string
		key   string
		value string
	}{
		{name: "valid"},
		{name: "empty database", key: "DATABASE_URL"},
		{name: "empty address", key: "HTTP_ADDR"},
		{name: "invalid log level", key: "LOG_LEVEL", value: "verbose"},
		{name: "zero shutdown timeout", key: "SHUTDOWN_TIMEOUT", value: "0s"},
		{name: "invalid connection timeout", key: "DATABASE_CONNECT_TIMEOUT", value: "bad"},
		{name: "zero query timeout", key: "DATABASE_QUERY_TIMEOUT", value: "0s"},
		{name: "zero pool size", key: "DATABASE_MAX_CONNS", value: "0"},
		{name: "negative min connections", key: minConnsEnv, value: "-1"},
		{name: "min exceeds max", key: minConnsEnv, value: "11"},
		{name: "missing push address", key: "PUSH_GRPC_ADDR"},
		{name: "missing brokers", key: brokersEnv},
		{name: "empty broker in list", key: brokersEnv, value: "localhost:9092, "},
		{name: "zero broker attempt timeout", key: "BROKER_ATTEMPT_TIMEOUT", value: "0s"},
		{name: "zero broker timeout", key: "BROKER_TIMEOUT", value: "0s"},
		{name: "invalid DLQ batch size", key: "BROKER_DLQ_MAX_BATCH_BYTES", value: "511"},
		{name: "zero event queue size", key: "EVENT_QUEUE_SIZE", value: "0"},
		{name: "shared DLQ and command topic", key: "TRIP_COMMANDS_DLQ_TOPIC", value: "trip.commands.v1"},
		{name: "zero check interval", key: "POSITION_CHECK_INTERVAL", value: "0s"},
		{name: "negative stale threshold", key: "POSITION_STALE_AFTER", value: "-1s"},
		{name: "zero workers", key: "POSITION_WORKERS", value: "0"},
		{name: "zero queue size", key: "POSITION_QUEUE_SIZE", value: "0"},
		{name: "zero batch size", key: "POSITION_SCAN_BATCH_SIZE", value: "0"},
		{name: "zero push timeout", key: "PUSH_REQUEST_TIMEOUT", value: "0s"},
		{name: "zero attempt timeout", key: "PUSH_ATTEMPT_TIMEOUT", value: "0s"},
		{name: "zero attempts", key: "PUSH_RETRY_MAX_ATTEMPTS", value: "0"},
		{name: "invalid initial backoff", key: "PUSH_BACKOFF_INITIAL", value: "0s"},
		{name: "invalid max backoff", key: "PUSH_BACKOFF_MAX", value: "1ns"},
		{name: "constant backoff", key: "PUSH_BACKOFF_MULTIPLIER", value: "1"},
		{name: "no jitter", key: "PUSH_BACKOFF_JITTER", value: "0"},
		{name: "invalid multiplier", key: "PUSH_BACKOFF_MULTIPLIER", value: "NaN"},
		{name: "invalid jitter", key: "PUSH_BACKOFF_JITTER", value: "1.1"},
		{name: "invalid rate", key: "PUSH_RATE_LIMIT_RPS", value: "NaN"},
		{name: "invalid burst", key: "PUSH_RATE_LIMIT_BURST", value: "0"},
		{name: "invalid breaker failures", key: "PUSH_BREAKER_FAILURES", value: "0"},
		{name: "invalid breaker successes", key: "PUSH_BREAKER_SUCCESSES", value: "0"},
		{name: "invalid breaker cooldown", key: "PUSH_BREAKER_COOLDOWN", value: "0s"},
		{name: "invalid cache ttl", key: "CACHE_TTL", value: "0s"},
		{name: "invalid cache shards", key: "CACHE_SHARDS", value: "0"},
		{name: "invalid cache capacity", key: "CACHE_MAX_ENTRIES", value: "1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for key, value := range map[string]string{
				"HTTP_ADDR": ":8080", "LOG_LEVEL": "info", "SHUTDOWN_TIMEOUT": "10s",
				"DATABASE_URL":       "postgres://localhost/tripgo?sslmode=disable",
				"DATABASE_MAX_CONNS": "10", minConnsEnv: "2",
				"DATABASE_MAX_CONN_LIFETIME": "30m", "DATABASE_CONNECT_TIMEOUT": "5s", "DATABASE_QUERY_TIMEOUT": "3s",
				"HTTP_READ_TIMEOUT": "5s", "HTTP_READ_HEADER_TIMEOUT": "5s", "HTTP_WRITE_TIMEOUT": "10s", "HTTP_IDLE_TIMEOUT": "60s",
				"IDEMPOTENCY_KEY_TTL": "24h", "IDEMPOTENCY_PURGE_INTERVAL": "1h", "OTEL_SERVICE_NAME": "trip-service",
				"PUSH_GRPC_ADDR":          "localhost:9090",
				brokersEnv:                "localhost:9092,localhost:9093",
				"GRPC_ADDR":               ":9091",
				"TRIP_EVENTS_TOPIC":       "trip.events.v1",
				"TRIP_COMMANDS_TOPIC":     "trip.commands.v1",
				"TRIP_COMMANDS_DLQ_TOPIC": "trip.commands.v1.dlq",
				"CONSUMER_GROUP":          "trip-service",
				"POSITION_CHECK_INTERVAL": "30s", "POSITION_STALE_AFTER": "60s", "POSITION_WORKERS": "4",
				"POSITION_QUEUE_SIZE": "100", "POSITION_SCAN_BATCH_SIZE": "100", "PUSH_REQUEST_TIMEOUT": "1s",
			} {
				t.Setenv(key, value)
			}
			if tc.key != "" {
				t.Setenv(tc.key, tc.value)
			}
			cfg, err := config.Load()
			if tc.key != "" {
				if err == nil {
					t.Fatalf("expected configuration error for %s, got %v", tc.key, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("load valid configuration: %v", err)
			}
			if cfg.DatabaseQueryTimeout != 3*time.Second || cfg.ShutdownTimeout != 10*time.Second || cfg.DatabaseMaxConns != 10 {
				t.Fatal("configuration values were not loaded")
			}
			if len(cfg.BrokerBrokers) != 2 || cfg.GRPCAddr != ":9091" {
				t.Fatal("broker or gRPC settings were not loaded")
			}
		})
	}
}
