package push

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	pushv1 "github.com/BeganovR/Golang-BeganovR/internal/generated/push/v1"
)

const rpcMethod = "SendPush"

type Gateway struct {
	conn     *grpc.ClientConn
	client   pushv1.PushServiceClient
	timeout  time.Duration
	tracer   trace.Tracer
	duration metric.Float64Histogram
}

func New(addr string, timeout time.Duration, traces trace.TracerProvider, meters metric.MeterProvider) (*Gateway, error) {
	host, port, err := net.SplitHostPort(addr)
	portNumber, portErr := strconv.ParseUint(port, 10, 16)
	if err != nil || host == "" || strings.ContainsAny(host, "/@?# \t\r\n") || portErr != nil || portNumber == 0 {
		return nil, errors.New("PUSH_GRPC_ADDR must be a host and numeric port")
	}
	if timeout <= 0 {
		return nil, errors.New("PUSH_REQUEST_TIMEOUT must be positive")
	}

	duration, err := meters.Meter("tripgo/gateway/push").Float64Histogram("rpc.client.duration", metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10),
	)
	if err != nil {
		return nil, fmt.Errorf("create push RPC duration histogram: %w", err)
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("create push gRPC client: %w", err)
	}
	return &Gateway{
		conn:     conn,
		client:   pushv1.NewPushServiceClient(conn),
		timeout:  timeout,
		tracer:   traces.Tracer("tripgo/gateway/push"),
		duration: duration,
	}, nil
}

func (g *Gateway) Close() error {
	return g.conn.Close()
}

func (g *Gateway) RequestPosition(ctx context.Context, tripID, driverID uuid.UUID) error {
	requestID, err := uuid.NewRandom()
	if err != nil {
		return fmt.Errorf("generate push request id: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, g.timeout)
	defer cancel()
	ctx, span := g.tracer.Start(ctx, "push.request_position",
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(attribute.String("rpc.system", "grpc"), attribute.String("rpc.method", rpcMethod)),
	)
	defer span.End()

	propagator := propagation.TraceContext{}
	carrier := propagation.MapCarrier{}
	propagator.Inject(ctx, carrier)
	outgoing, _ := metadata.FromOutgoingContext(ctx)
	if outgoing == nil {
		outgoing = metadata.MD{}
	}
	for _, key := range propagator.Fields() {
		outgoing.Delete(key)
	}
	for key, value := range carrier {
		outgoing.Set(key, value)
	}
	ctx = metadata.NewOutgoingContext(ctx, outgoing)

	started := time.Now()
	_, err = g.client.SendPush(ctx, &pushv1.SendPushRequest{
		RequestId:   requestID.String(),
		RecipientId: driverID.String(),
		Kind:        pushv1.PushKind_PUSH_KIND_REQUEST_POSITION,
		Data:        map[string]string{"trip_id": tripID.String()},
	})
	code := status.Code(err)
	statusAttr := attribute.Int("rpc.grpc.status_code", int(code))
	span.SetAttributes(statusAttr)
	g.duration.Record(ctx, time.Since(started).Seconds(),
		metric.WithAttributes(attribute.String("rpc.method", rpcMethod), statusAttr),
	)
	if err != nil {
		span.SetStatus(codes.Error, code.String())
		return status.Error(code, "push service request failed")
	}
	return nil
}
