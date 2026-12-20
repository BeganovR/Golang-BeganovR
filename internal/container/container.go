package container

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"

	"github.com/BeganovR/Golang-BeganovR/internal/config"
	"github.com/BeganovR/Golang-BeganovR/internal/consumer/tripcommands"
	"github.com/BeganovR/Golang-BeganovR/internal/gateway/push"
	grpctransport "github.com/BeganovR/Golang-BeganovR/internal/grpc"
	"github.com/BeganovR/Golang-BeganovR/internal/grpc/trip/watch"
	httptransport "github.com/BeganovR/Golang-BeganovR/internal/http"
	"github.com/BeganovR/Golang-BeganovR/internal/http/middleware"
	"github.com/BeganovR/Golang-BeganovR/internal/infra/cache"
	"github.com/BeganovR/Golang-BeganovR/internal/infra/kafka"
	"github.com/BeganovR/Golang-BeganovR/internal/infra/postgres"
	"github.com/BeganovR/Golang-BeganovR/internal/infra/postgres/transaction"
	"github.com/BeganovR/Golang-BeganovR/internal/infra/telemetry"
	commandrepo "github.com/BeganovR/Golang-BeganovR/internal/repository/command"
	"github.com/BeganovR/Golang-BeganovR/internal/repository/history"
	"github.com/BeganovR/Golang-BeganovR/internal/repository/idempotency"
	positionrepo "github.com/BeganovR/Golang-BeganovR/internal/repository/position"
	"github.com/BeganovR/Golang-BeganovR/internal/repository/trip"
	"github.com/BeganovR/Golang-BeganovR/internal/usecase/trip/create"
	"github.com/BeganovR/Golang-BeganovR/internal/usecase/trip/finish"
	"github.com/BeganovR/Golang-BeganovR/internal/usecase/trip/get"
	positionusecase "github.com/BeganovR/Golang-BeganovR/internal/usecase/trip/positions"
	keypurger "github.com/BeganovR/Golang-BeganovR/internal/worker/idempotency"
	positionworker "github.com/BeganovR/Golang-BeganovR/internal/worker/positions"
)

type Container struct {
	server          *http.Server
	grpcServer      *grpc.Server
	grpcHealth      *health.Server
	grpcControlDone chan struct{}
	grpcWatchConns  *grpctransport.WatchConnections
	grpcAddr        string
	watch           *watch.Hub
	broker          commandConsumer
	events          *completionEvents
	cache           *cache.Cache
	pool            *pgxpool.Pool
	purger          *keypurger.Purger
	positions       positionWorker
	push            *push.Gateway
	telemetry       *telemetry.Providers
	logger          *slog.Logger
	shutdownTimeout time.Duration
}

func New(ctx context.Context, cfg config.Config, version string, logger *slog.Logger) (_ *Container, err error) {
	providers, err := telemetry.New(ctx, version)
	if err != nil {
		return nil, err
	}
	c := &Container{telemetry: providers, logger: logger, shutdownTimeout: cfg.ShutdownTimeout}
	defer func() {
		if err != nil {
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.ShutdownTimeout)
			defer cancel()
			err = errors.Join(err, c.close(cleanupCtx))
		}
	}()
	retry := cfg.RetryPolicy()
	c.push, err = push.New(push.Config{
		Addr: cfg.PushGRPCAddr, Timeout: cfg.PushRequestTimeout, Retry: retry, AttemptTimeout: cfg.PushAttemptTimeout,
		Rate: cfg.PushRateRPS, Burst: cfg.PushRateBurst, BreakerFailures: cfg.PushBreakerFailures,
		BreakerSuccesses: cfg.PushBreakerSuccesses, BreakerCooldown: cfg.PushBreakerCooldown,
	}, providers.Traces, providers.Metrics)
	if err != nil {
		return nil, err
	}
	poolCfg, err := pgxpool.ParseConfig(cfg.DatabaseURL)
	if err != nil {
		return nil, errors.New("parse database config: invalid DATABASE_URL")
	}
	poolCfg.MaxConns = cfg.DatabaseMaxConns
	poolCfg.MinConns = cfg.DatabaseMinConns
	poolCfg.MaxConnLifetime = cfg.DatabaseMaxConnLifetime
	poolCfg.ConnConfig.ConnectTimeout = cfg.DatabaseConnectTimeout
	poolCfg.ConnConfig.Tracer, err = postgres.NewTracer(providers.Traces, providers.Metrics)
	if err != nil {
		return nil, err
	}
	connectCtx, cancel := context.WithTimeout(ctx, cfg.DatabaseConnectTimeout)
	defer cancel()
	c.pool, err = pgxpool.NewWithConfig(connectCtx, poolCfg)
	if err != nil {
		return nil, fmt.Errorf("create database pool: %w", err)
	}
	if err := c.pool.Ping(connectCtx); err != nil {
		return nil, fmt.Errorf("ping database: %w", err)
	}
	trips, histories, keys := trip.New(c.pool), history.New(c.pool), idempotency.New(c.pool)
	txm := transaction.New(c.pool, logger, cfg.DatabaseQueryTimeout)
	metrics, err := telemetry.NewTrips(providers.Metrics, trips, cfg.DatabaseQueryTimeout)
	if err != nil {
		return nil, err
	}
	positionMetrics, err := telemetry.NewPositions(providers.Metrics)
	if err != nil {
		return nil, err
	}
	positions := positionworker.New(positionworker.Config{
		CheckInterval:  cfg.PositionCheckInterval,
		StaleAfter:     cfg.PositionStaleAfter,
		QueryTimeout:   cfg.DatabaseQueryTimeout,
		RequestTimeout: cfg.PushRequestTimeout,
		Workers:        cfg.PositionWorkers,
		QueueSize:      cfg.PositionQueueSize,
		BatchSize:      cfg.PositionScanBatchSize,
	}, trips, c.push, positionMetrics, providers.Traces, logger)
	c.positions = positions
	c.cache, err = cache.New(trips, cfg.CacheShards, cfg.CacheMaxEntries, cfg.CacheTTL, time.Now, providers.Metrics.Meter("tripgo/cache"))
	if err != nil {
		return nil, err
	}
	creator := create.New(txm, trips, histories, keys, cfg.IdempotencyKeyTTL, logger, metrics, time.Now, c.cache.Invalidate)
	getter := get.New(c.cache)
	commands := create.NewCommand(creator, commandrepo.New(c.pool))
	broker, err := kafka.New(kafka.Config{
		Brokers: cfg.BrokerBrokers, EventsTopic: cfg.TripEventsTopic, CommandsTopic: cfg.TripCommandsTopic,
		DLQTopic: cfg.TripCommandsDLQTopic, Group: cfg.ConsumerGroup, OperationTimeout: cfg.BrokerTimeout, AttemptTimeout: cfg.BrokerAttemptTimeout,
		DLQMaxBatchBytes: cfg.BrokerDLQMaxBatchBytes, Retry: retry,
	}, tripcommands.New(commands), logger, providers.Traces, providers.Metrics)
	if err != nil {
		return nil, fmt.Errorf("create Kafka broker: %w", err)
	}
	c.broker = broker
	c.watch = watch.New()
	c.events = newCompletionEvents(broker, cfg.EventQueueSize)
	activity := &tripActivity{
		Usecase:    positionusecase.New(txm, trips, positionrepo.New(c.pool), positions, positionMetrics, time.Now),
		finish:     finish.New(txm, trips, histories, logger, metrics, time.Now),
		watch:      c.watch,
		events:     c.events,
		invalidate: c.cache.Invalidate,
	}
	api, err := httptransport.NewServer(httptransport.Deps{
		Create:       creator,
		Get:          getter,
		Finish:       activity,
		Positions:    activity,
		Pinger:       c.pool,
		QueryTimeout: cfg.DatabaseQueryTimeout,
	})
	if err != nil {
		return nil, fmt.Errorf("create HTTP API: %w", err)
	}
	c.grpcAddr = cfg.GRPCAddr
	c.grpcControlDone = make(chan struct{})
	c.grpcWatchConns = &grpctransport.WatchConnections{}
	c.grpcServer, c.grpcHealth, err = grpctransport.NewServer(grpctransport.Deps{
		Create: creator, Get: getter, Finish: activity, Positions: activity, Watch: c.watch,
		QueryTimeout: cfg.DatabaseQueryTimeout, WatchDrainTimeout: cfg.ShutdownTimeout,
		ControlShutdown:  c.grpcControlDone,
		WatchConnections: c.grpcWatchConns,
		Logger:           logger, Traces: providers.Traces, Metrics: providers.Metrics,
	})
	if err != nil {
		return nil, fmt.Errorf("create gRPC API: %w", err)
	}
	instrumentation, err := middleware.New(logger, providers.Traces, providers.Metrics)
	if err != nil {
		return nil, err
	}
	c.server = &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           instrumentation.Wrap(api.Handler()),
		ReadTimeout:       cfg.HTTPReadTimeout,
		ReadHeaderTimeout: cfg.HTTPReadHeaderTimeout,
		WriteTimeout:      cfg.HTTPWriteTimeout,
		IdleTimeout:       cfg.HTTPIdleTimeout,
		ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelError),
	}
	c.purger = keypurger.New(keys, cfg.IdempotencyKeyTTL, cfg.IdempotencyPurgeInterval, cfg.DatabaseQueryTimeout, logger)
	return c, nil
}

func (c *Container) close(ctx context.Context) error {
	var err error
	if c.broker != nil {
		c.broker.Close()
	}
	if c.push != nil {
		err = c.push.Close()
	}
	if err := c.telemetry.Shutdown(ctx); err != nil {
		c.logger.WarnContext(ctx, "telemetry shutdown failed", "error", err)
	}
	if c.pool != nil {
		closed := make(chan struct{})
		go func() {
			c.pool.Close()
			close(closed)
		}()
		select {
		case <-closed:
		case <-ctx.Done():
			return errors.Join(err, ctx.Err())
		}
	}
	return errors.Join(err, ctx.Err())
}
