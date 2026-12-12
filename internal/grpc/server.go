package grpctransport

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	tripv1 "github.com/BeganovR/Golang-BeganovR/internal/generated/trip/v1"
	"github.com/BeganovR/Golang-BeganovR/internal/grpc/trip/addposition"
	"github.com/BeganovR/Golang-BeganovR/internal/grpc/trip/create"
	"github.com/BeganovR/Golang-BeganovR/internal/grpc/trip/finish"
	"github.com/BeganovR/Golang-BeganovR/internal/grpc/trip/get"
	"github.com/BeganovR/Golang-BeganovR/internal/grpc/trip/listpositions"
	"github.com/BeganovR/Golang-BeganovR/internal/grpc/trip/watch"
)

type Deps struct {
	Create            createUsecase
	Get               tripUsecase
	Finish            tripUsecase
	Positions         positionUsecase
	Watch             *watch.Hub
	WatchConnections  *WatchConnections
	ControlShutdown   <-chan struct{}
	QueryTimeout      time.Duration
	WatchDrainTimeout time.Duration
	Logger            *slog.Logger
	Traces            trace.TracerProvider
	Metrics           metric.MeterProvider
}

type tripService struct {
	tripv1.UnimplementedTripServiceServer
	deps Deps
}

func NewServer(deps Deps) (*grpc.Server, *health.Server, error) {
	const scope = "tripgo.grpc"
	duration, err := deps.Metrics.Meter(scope).Float64Histogram("rpc.server.duration", metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10),
	)
	if err != nil {
		return nil, nil, fmt.Errorf("create gRPC duration histogram: %w", err)
	}
	observability := observer{log: deps.Logger, tracer: deps.Traces.Tracer(scope), duration: duration, controlShutdown: deps.ControlShutdown}
	opts := []grpc.ServerOption{grpc.UnaryInterceptor(observability.unary), grpc.StreamInterceptor(observability.stream)}
	if deps.WatchConnections != nil {
		opts = append(opts, grpc.StatsHandler(deps.WatchConnections))
	}
	server := grpc.NewServer(opts...)
	tripv1.RegisterTripServiceServer(server, &tripService{deps: deps})
	healthServer := health.NewServer()
	healthServer.SetServingStatus(tripv1.TripService_ServiceDesc.ServiceName, healthv1.HealthCheckResponse_SERVING)
	healthv1.RegisterHealthServer(server, healthServer)
	reflection.Register(server)
	return server, healthServer, nil
}

func (s *tripService) CreateTrip(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	ctx, cancel := context.WithTimeout(ctx, s.deps.QueryTimeout)
	defer cancel()
	return create.Handle(ctx, s.deps.Create, req)
}

func (s *tripService) GetTrip(ctx context.Context, req *tripv1.GetTripRequest) (*tripv1.Trip, error) {
	ctx, cancel := context.WithTimeout(ctx, s.deps.QueryTimeout)
	defer cancel()
	return get.Handle(ctx, s.deps.Get, req)
}

func (s *tripService) FinishTrip(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	ctx, cancel := context.WithTimeout(ctx, s.deps.QueryTimeout)
	defer cancel()
	return finish.Handle(ctx, s.deps.Finish, req)
}

func (s *tripService) AddPosition(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	ctx, cancel := context.WithTimeout(ctx, s.deps.QueryTimeout)
	defer cancel()
	return addposition.Handle(ctx, s.deps.Positions, req)
}

func (s *tripService) ListPositions(ctx context.Context, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, s.deps.QueryTimeout)
	defer cancel()
	return listpositions.Handle(ctx, s.deps.Positions, req)
}

func (s *tripService) WatchTripPositions(req *tripv1.WatchTripPositionsRequest, stream tripv1.TripService_WatchTripPositionsServer) error {
	drainTimeout := s.deps.WatchDrainTimeout
	if drainTimeout <= 0 {
		drainTimeout = s.deps.QueryTimeout
	}
	return s.deps.Watch.Watch(req, stream, s.deps.Get, s.deps.QueryTimeout, drainTimeout)
}
