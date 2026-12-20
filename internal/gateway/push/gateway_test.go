package push_test

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"github.com/BeganovR/Golang-BeganovR/internal/gateway/push"
	pushv1 "github.com/BeganovR/Golang-BeganovR/internal/generated/push/v1"
	"github.com/BeganovR/Golang-BeganovR/internal/infra/resilience"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type pushServer struct {
	pushv1.UnimplementedPushServiceServer
	send func(context.Context, *pushv1.SendPushRequest) error
}

func (s *pushServer) SendPush(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
	if err := s.send(ctx, req); err != nil {
		return nil, err
	}
	return &pushv1.SendPushResponse{MessageId: "accepted"}, nil
}

func listen(t *testing.T, send func(context.Context, *pushv1.SendPushRequest) error) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	pushv1.RegisterPushServiceServer(server, &pushServer{send: send})
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		if err := <-done; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("serve: %v", err)
		}
	})
	return listener.Addr().String()
}

func TestRequestPosition(t *testing.T) {
	t.Parallel()
	tripID, driverID := uuid.New(), uuid.New()
	type incoming struct {
		addr string
		id   uuid.UUID
		span trace.SpanContext
	}
	received := make(chan incoming, 2)
	addr := listen(t, func(ctx context.Context, req *pushv1.SendPushRequest) error {
		id, err := uuid.Parse(req.GetRequestId())
		if err != nil || id == uuid.Nil || req.GetRecipientId() != driverID.String() ||
			req.GetKind() != pushv1.PushKind_PUSH_KIND_REQUEST_POSITION ||
			len(req.GetData()) != 1 || req.GetData()["trip_id"] != tripID.String() {
			t.Errorf("unexpected Push request: %v", req)
		}
		md, _ := metadata.FromIncomingContext(ctx)
		if len(md.Get("traceparent")) != 1 || strings.Join(md.Get("test-header"), ",") != "kept" {
			t.Errorf("unexpected request metadata: %v", md)
		}
		carrier := propagation.MapCarrier{}
		for _, key := range (propagation.TraceContext{}).Fields() {
			if values := md.Get(key); len(values) > 0 {
				carrier.Set(key, values[0])
			}
		}
		parent := trace.SpanContextFromContext(propagation.TraceContext{}.Extract(ctx, carrier))
		remote, _ := peer.FromContext(ctx)
		received <- incoming{addr: remote.Addr.String(), id: id, span: parent}
		return nil
	})
	recorder := tracetest.NewSpanRecorder()
	traces := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	t.Cleanup(func() {
		if err := traces.Shutdown(context.Background()); err != nil {
			t.Errorf("shutdown tracer: %v", err)
		}
	})
	gateway, err := push.New(push.Config{Addr: addr, Timeout: 3 * time.Second}, traces, metricnoop.NewMeterProvider())
	if err != nil {
		t.Fatal(err)
	}
	closeGateway(t, gateway)
	ctx, worker := traces.Tracer("test").Start(t.Context(), "worker")
	defer worker.End()
	ctx = metadata.AppendToOutgoingContext(ctx, "test-header", "kept", "traceparent", "stale")
	for range 2 {
		if err := gateway.RequestPosition(ctx, tripID, driverID); err != nil {
			t.Fatalf("RequestPosition() = %v", err)
		}
	}
	first, second := <-received, <-received
	if first.addr != second.addr || first.id == second.id {
		t.Fatalf("addresses = (%s, %s), request IDs = (%s, %s)", first.addr, second.addr, first.id, second.id)
	}

	spans := recorder.Ended()
	if len(spans) != 2 {
		t.Fatalf("got %d ended spans, want 2", len(spans))
	}
	for i, call := range []incoming{first, second} {
		span := spans[i]
		if span.SpanKind() != trace.SpanKindClient || span.Parent().SpanID() != worker.SpanContext().SpanID() {
			t.Fatalf("span kind %s, parent %s", span.SpanKind(), span.Parent().SpanID())
		}
		if want := span.SpanContext(); call.span.TraceID() != want.TraceID() || call.span.SpanID() != want.SpanID() || !call.span.IsRemote() {
			t.Fatalf("received trace context = %v, want %v", call.span, want)
		}
	}
}

func TestRequestStatusCodes(t *testing.T) {
	t.Parallel()
	const private = "private upstream details"
	for _, code := range []codes.Code{codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted} {
		t.Run(code.String(), func(t *testing.T) {
			t.Parallel()
			addr := listen(t, func(context.Context, *pushv1.SendPushRequest) error {
				return status.Error(code, private)
			})
			reader := sdkmetric.NewManualReader()
			meters := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
			t.Cleanup(func() {
				if err := meters.Shutdown(context.Background()); err != nil {
					t.Errorf("shutdown meter: %v", err)
				}
			})
			gateway, err := push.New(push.Config{Addr: addr, Timeout: 3 * time.Second}, tracenoop.NewTracerProvider(), meters)
			if err != nil {
				t.Fatal(err)
			}
			closeGateway(t, gateway)
			err = gateway.RequestPosition(t.Context(), uuid.New(), uuid.New())
			if status.Code(err) != code || strings.Contains(err.Error(), private) {
				t.Fatalf("RequestPosition() = %v, want sanitized %s", err, code)
			}
			checkDuration(t, reader, code)
		})
	}
}

func checkDuration(t *testing.T, reader *sdkmetric.ManualReader, code codes.Code) {
	t.Helper()
	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	for _, scope := range data.ScopeMetrics {
		for _, instrument := range scope.Metrics {
			if instrument.Name != "rpc.client.duration" {
				continue
			}
			histogram, ok := instrument.Data.(metricdata.Histogram[float64])
			if !ok || instrument.Unit != "s" || len(histogram.DataPoints) != 1 || histogram.DataPoints[0].Count != 1 {
				t.Fatalf("unexpected duration metric: %+v", instrument)
			}
			attrs := histogram.DataPoints[0].Attributes
			gotCode, _ := attrs.Value(attribute.Key("rpc.grpc.status_code"))
			gotMethod, _ := attrs.Value(attribute.Key("rpc.method"))
			if gotCode.AsInt64() != int64(code) || gotMethod.AsString() != "SendPush" {
				t.Fatalf("duration attributes = %v", attrs)
			}
			return
		}
	}
	t.Fatal("rpc.client.duration was not recorded")
}

func TestRequestTimeout(t *testing.T) {
	t.Parallel()
	addr := listen(t, func(ctx context.Context, _ *pushv1.SendPushRequest) error {
		<-ctx.Done()
		return status.FromContextError(ctx.Err()).Err()
	})
	gateway, err := push.New(push.Config{Addr: addr, Timeout: 100 * time.Millisecond}, tracenoop.NewTracerProvider(), metricnoop.NewMeterProvider())
	if err != nil {
		t.Fatal(err)
	}
	closeGateway(t, gateway)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	err = gateway.RequestPosition(ctx, uuid.New(), uuid.New())
	if status.Code(err) != codes.DeadlineExceeded || ctx.Err() != nil {
		t.Fatalf("RequestPosition() = %v, parent context = %v", err, ctx.Err())
	}
}

func TestNewRejectsInvalidConfig(t *testing.T) {
	t.Parallel()
	const private = "secret-from-push-address"
	for _, addr := range []string{"", "localhost", ":8090", "localhost:0", "localhost:65536", "http://localhost:8090", "user:" + private + "@localhost:8090"} {
		_, err := push.New(push.Config{Addr: addr, Timeout: time.Second}, tracenoop.NewTracerProvider(), metricnoop.NewMeterProvider())
		if err == nil || !strings.Contains(err.Error(), "PUSH_GRPC_ADDR") || strings.Contains(err.Error(), private) {
			t.Errorf("unexpected address validation result: %v", err)
		}
	}
	_, err := push.New(push.Config{Addr: "localhost:8090", Timeout: 0}, tracenoop.NewTracerProvider(), metricnoop.NewMeterProvider())
	if err == nil || !strings.Contains(err.Error(), "PUSH_REQUEST_TIMEOUT") {
		t.Errorf("unexpected timeout validation result: %v", err)
	}
}

func closeGateway(t *testing.T, gateway *push.Gateway) {
	t.Helper()
	t.Cleanup(func() {
		if err := gateway.Close(); err != nil {
			t.Errorf("close push client: %v", err)
		}
	})
}

func TestRetryUsesSameRequestID(t *testing.T) {
	var calls atomic.Int32
	var first string
	addr := listen(t, func(ctx context.Context, req *pushv1.SendPushRequest) error {
		if calls.Add(1) == 1 {
			first = req.GetRequestId()
			if err := grpc.SetHeader(ctx, metadata.Pairs("retry-after", "0")); err != nil {
				return err
			}
			return status.Error(codes.ResourceExhausted, "busy")
		}
		if req.GetRequestId() != first {
			t.Error("request ID changed")
		}
		return nil
	})
	reader := sdkmetric.NewManualReader()
	meters := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() {
		if err := meters.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	gateway, err := push.New(push.Config{Addr: addr, Timeout: time.Second, Retry: resilience.Policy{Attempts: 3, Initial: time.Second, Max: time.Second, Multiplier: 2}, AttemptTimeout: 500 * time.Millisecond, Rate: 1, Burst: 2}, tracenoop.NewTracerProvider(), meters)
	if err != nil {
		t.Fatal(err)
	}
	closeGateway(t, gateway)
	if err := gateway.RequestPosition(t.Context(), uuid.New(), uuid.New()); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 2 {
		t.Fatalf("calls=%d", calls.Load())
	}
	if err := gateway.RequestPosition(t.Context(), uuid.New(), uuid.New()); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("error=%v", err)
	}
	if calls.Load() != 2 {
		t.Fatal("limited request reached the server")
	}
	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	got := map[string]int64{}
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name == "tripgo.ratelimit.decisions" {
				for _, p := range m.Data.(metricdata.Sum[int64]).DataPoints {
					op, _ := p.Attributes.Value(attribute.Key("operation"))
					if op.AsString() != "push" {
						t.Error(op)
					}
					result, _ := p.Attributes.Value(attribute.Key("result"))
					got[result.AsString()] = p.Value
				}
			}
		}
	}
	if got["allowed"] != 2 || got["throttled"] != 1 {
		t.Fatalf("decisions=%v", got)
	}
}

func TestBreakerDoesNotCountRejectedProbeAsSuccess(t *testing.T) {
	var code atomic.Uint32
	code.Store(uint32(codes.Unavailable))
	addr := listen(t, func(context.Context, *pushv1.SendPushRequest) error {
		return status.Error(codes.Code(code.Load()), "test")
	})
	reader := sdkmetric.NewManualReader()
	meters := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() {
		if err := meters.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	gateway, err := push.New(push.Config{Addr: addr, Timeout: time.Second, BreakerFailures: 1, BreakerSuccesses: 1, BreakerCooldown: time.Nanosecond}, tracenoop.NewTracerProvider(), meters)
	if err != nil {
		t.Fatal(err)
	}
	closeGateway(t, gateway)
	call := func() error { return gateway.RequestPosition(t.Context(), uuid.New(), uuid.New()) }
	if err := call(); status.Code(err) != codes.Unavailable {
		t.Fatal(err)
	}
	code.Store(uint32(codes.InvalidArgument))
	if err := call(); status.Code(err) != codes.InvalidArgument {
		t.Fatal(err)
	}
	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name == "tripgo.circuitbreaker.state" {
				for _, p := range m.Data.(metricdata.Gauge[int64]).DataPoints {
					state, _ := p.Attributes.Value(attribute.Key("state"))
					if state.AsString() == "half-open" && p.Value == 1 {
						return
					}
				}
			}
		}
	}
	t.Fatal("rejected probe changed breaker state")
}

func TestOpeningBreakerStopsRetry(t *testing.T) {
	var calls atomic.Int32
	addr := listen(t, func(context.Context, *pushv1.SendPushRequest) error {
		calls.Add(1)
		return status.Error(codes.Unavailable, "down")
	})
	gateway, err := push.New(push.Config{
		Addr: addr, Timeout: time.Second,
		Retry:           resilience.Policy{Attempts: 3, Initial: 2 * time.Second, Max: 2 * time.Second, Multiplier: 2, Jitter: 0.2},
		BreakerFailures: 1, BreakerSuccesses: 1, BreakerCooldown: 5 * time.Second,
	}, tracenoop.NewTracerProvider(), metricnoop.NewMeterProvider())
	if err != nil {
		t.Fatal(err)
	}
	closeGateway(t, gateway)
	for range 2 {
		if err := gateway.RequestPosition(t.Context(), uuid.New(), uuid.New()); status.Code(err) != codes.Unavailable {
			t.Fatal(err)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("calls=%d", calls.Load())
	}
}
