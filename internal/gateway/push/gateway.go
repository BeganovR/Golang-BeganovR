package push

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	pushv1 "github.com/BeganovR/Golang-BeganovR/internal/generated/push/v1"
	"github.com/BeganovR/Golang-BeganovR/internal/infra/resilience"
)

const rpcMethod = "SendPush"

var (
	errRateLimited = errors.New("push rate limit exceeded")
	errCircuitOpen = errors.New("push circuit open")
)

type Gateway struct {
	conn           *grpc.ClientConn
	client         pushv1.PushServiceClient
	timeout        time.Duration
	attemptTimeout time.Duration
	tracer         trace.Tracer
	duration       metric.Float64Histogram
	retry          resilience.Policy
	limiter        *resilience.Limiter
	decisions      metric.Int64Counter
	breaker        *resilience.Breaker
}

type Config struct {
	Addr             string
	Timeout          time.Duration
	Retry            resilience.Policy
	AttemptTimeout   time.Duration
	Rate             float64
	Burst            int
	BreakerFailures  int
	BreakerSuccesses int
	BreakerCooldown  time.Duration
}

func New(cfg Config, traces trace.TracerProvider, meters metric.MeterProvider) (*Gateway, error) {
	addr, timeout := cfg.Addr, cfg.Timeout
	host, port, err := net.SplitHostPort(addr)
	portNumber, portErr := strconv.ParseUint(port, 10, 16)
	if err != nil || host == "" || strings.ContainsAny(host, "/@?# \t\r\n") || portErr != nil || portNumber == 0 {
		return nil, errors.New("PUSH_GRPC_ADDR must be a host and numeric port")
	}
	if timeout <= 0 {
		return nil, errors.New("PUSH_REQUEST_TIMEOUT must be positive")
	}

	meter := meters.Meter("tripgo/gateway/push")
	duration, err := meter.Float64Histogram("rpc.client.duration", metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10),
	)
	if err != nil {
		return nil, fmt.Errorf("create push RPC duration histogram: %w", err)
	}
	g := &Gateway{timeout: timeout, attemptTimeout: cfg.AttemptTimeout, tracer: traces.Tracer("tripgo/gateway/push"), duration: duration}
	if cfg.Retry.Attempts > 0 {
		g.retry, err = cfg.Retry.WithMetrics(meter, "push")
		if err != nil {
			return nil, err
		}
	}
	if cfg.Burst > 0 {
		g.decisions, err = meter.Int64Counter("tripgo.ratelimit.decisions")
		if err != nil {
			return nil, err
		}
		g.limiter = resilience.NewLimiter(cfg.Rate, cfg.Burst, time.Now)
	}
	if cfg.BreakerFailures > 0 {
		g.breaker = resilience.NewBreaker(cfg.BreakerFailures, cfg.BreakerSuccesses, cfg.BreakerCooldown, time.Now)
		g.retry.Interrupted = g.breaker.Interrupted
		if err := g.registerBreakerMetrics(meter); err != nil {
			return nil, err
		}
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("create push gRPC client: %w", err)
	}
	g.conn = conn
	g.client = pushv1.NewPushServiceClient(conn)
	return g, nil
}

func retryAfter(md metadata.MD) time.Duration {
	for _, value := range md.Get("retry-after") {
		if seconds, err := strconv.ParseInt(value, 10, 64); err == nil && seconds >= 0 && seconds <= math.MaxInt64/int64(time.Second) {
			return time.Duration(seconds) * time.Second
		}
		if at, err := http.ParseTime(value); err == nil {
			return max(0, time.Until(at))
		}
	}
	return resilience.UseBackoff
}

func (g *Gateway) registerBreakerMetrics(meter metric.Meter) error {
	states := []string{"closed", "open", "half-open"}
	_, err := meter.Int64ObservableCounter("tripgo.circuitbreaker.transitions", metric.WithInt64Callback(func(_ context.Context, observer metric.Int64Observer) error {
		for _, state := range states {
			observer.Observe(g.breaker.Transitions(state), metric.WithAttributes(attribute.String("state", state)))
		}
		return nil
	}))
	if err != nil {
		return err
	}
	_, err = meter.Int64ObservableGauge("tripgo.circuitbreaker.state", metric.WithInt64Callback(func(_ context.Context, observer metric.Int64Observer) error {
		state := g.breaker.State()
		for _, candidate := range states {
			var value int64
			if state == candidate {
				value = 1
			}
			observer.Observe(value, metric.WithAttributes(attribute.String("state", candidate)))
		}
		return nil
	}))
	return err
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

	request := &pushv1.SendPushRequest{
		RequestId: requestID.String(), RecipientId: driverID.String(),
		Kind: pushv1.PushKind_PUSH_KIND_REQUEST_POSITION, Data: map[string]string{"trip_id": tripID.String()},
	}
	var wait time.Duration
	started := time.Now()
	err = g.retry.Do(ctx, func() error {
		var callErr error
		wait, callErr = g.send(ctx, request)
		return callErr
	}, func(err error) (bool, time.Duration) { return retryDecision(err, wait) })
	if errors.Is(err, errCircuitOpen) {
		err = status.Error(codes.Unavailable, "push circuit open")
	}
	if errors.Is(err, errRateLimited) {
		err = status.Error(codes.ResourceExhausted, "local rate limit exceeded")
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		err = status.FromContextError(err).Err()
	}
	code := status.Code(err)
	statusAttr := attribute.Int("rpc.grpc.status_code", int(code))
	span.SetAttributes(statusAttr)
	g.duration.Record(ctx, time.Since(started).Seconds(),
		metric.WithAttributes(attribute.String("rpc.method", rpcMethod), statusAttr),
	)
	if err != nil {
		span.SetStatus(otelcodes.Error, code.String())
		return status.Error(code, "push service request failed")
	}
	return nil
}

func (g *Gateway) send(ctx context.Context, request *pushv1.SendPushRequest) (time.Duration, error) {
	var complete func(resilience.Outcome)
	if g.breaker != nil {
		var allowed bool
		complete, allowed = g.breaker.Allow()
		if !allowed {
			return 0, errCircuitOpen
		}
	}
	if g.limiter != nil {
		allowed := g.limiter.Allow()
		result := "allowed"
		if !allowed {
			result = "throttled"
		}
		g.decisions.Add(ctx, 1, metric.WithAttributes(attribute.String("operation", "push"), attribute.String("result", result)))
		if !allowed {
			if complete != nil {
				complete(resilience.Ignored)
			}
			return 0, errRateLimited
		}
	}
	var header, trailer metadata.MD
	attemptCtx := ctx
	if g.attemptTimeout > 0 {
		var cancel context.CancelFunc
		attemptCtx, cancel = context.WithTimeout(ctx, g.attemptTimeout)
		defer cancel()
	}
	_, callErr := g.client.SendPush(attemptCtx, request, grpc.Header(&header), grpc.Trailer(&trailer))

	if complete != nil {
		code := status.Code(callErr)
		switch code {
		case codes.OK:
			complete(resilience.Success)
		case codes.Unavailable, codes.DeadlineExceeded, codes.Internal, codes.ResourceExhausted:
			complete(resilience.Failure)
		default:
			complete(resilience.Ignored)
		}
	}
	return retryAfter(metadata.Join(header, trailer)), callErr
}

func retryDecision(err error, wait time.Duration) (bool, time.Duration) {
	if errors.Is(err, errRateLimited) || errors.Is(err, errCircuitOpen) {
		return false, resilience.UseBackoff
	}
	switch status.Code(err) {
	case codes.ResourceExhausted:
		return true, wait
	case codes.Unavailable, codes.DeadlineExceeded, codes.Internal:
		return true, resilience.UseBackoff
	default:
		return false, resilience.UseBackoff
	}
}
