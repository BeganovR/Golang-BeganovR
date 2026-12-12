package grpctransport

import (
	"context"
	"log/slog"
	"runtime/debug"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	reflectionv1 "google.golang.org/grpc/reflection/grpc_reflection_v1"
	reflectionv1alpha "google.golang.org/grpc/reflection/grpc_reflection_v1alpha"
	"google.golang.org/grpc/status"

	"github.com/BeganovR/Golang-BeganovR/internal/grpc/domainerror"
)

type observer struct {
	log             *slog.Logger
	tracer          trace.Tracer
	duration        metric.Float64Histogram
	controlShutdown <-chan struct{}
}

func (o observer) unary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	var response any
	err := o.call(ctx, info.FullMethod, func(ctx context.Context) error {
		var err error
		response, err = handler(ctx, req)
		return err
	})
	return response, err
}

func (o observer) stream(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	return o.call(stream.Context(), info.FullMethod, func(ctx context.Context) error {
		wrapped := serverStream{ServerStream: stream, ctx: ctx}
		if o.controlShutdown != nil {
			switch info.FullMethod {
			case healthv1.Health_Watch_FullMethodName,
				reflectionv1.ServerReflection_ServerReflectionInfo_FullMethodName,
				reflectionv1alpha.ServerReflection_ServerReflectionInfo_FullMethodName:
				return o.controlStream(srv, wrapped, handler)
			}
		}
		return handler(srv, wrapped)
	})
}

func (o observer) controlStream(srv any, stream grpc.ServerStream, handler grpc.StreamHandler) error {
	shutdownError := status.Error(codes.Unavailable, "server is shutting down")
	select {
	case <-o.controlShutdown:
		return shutdownError
	default:
	}

	type outcome struct {
		err        error
		panicValue any
	}
	done := make(chan outcome, 1)
	go func() {
		var result outcome
		defer func() {
			result.panicValue = recover()
			done <- result
		}()
		result.err = handler(srv, stream)
	}()
	select {
	case result := <-done:
		if result.panicValue != nil {
			panic(result.panicValue)
		}
		return result.err
	case <-o.controlShutdown:
		return shutdownError
	}
}

func (o observer) call(ctx context.Context, fullMethod string, handle func(context.Context) error) (err error) {
	incoming, _ := metadata.FromIncomingContext(ctx)
	ctx = propagation.TraceContext{}.Extract(ctx, metadataCarrier(incoming))
	name := strings.TrimPrefix(fullMethod, "/")
	service, method, _ := strings.Cut(name, "/")
	ctx, span := o.tracer.Start(ctx, name, trace.WithSpanKind(trace.SpanKindServer),
		trace.WithAttributes(attribute.String("rpc.system", "grpc"), attribute.String("rpc.service", service), attribute.String("rpc.method", method)))
	start := time.Now()
	defer func() {
		raw := err
		if value := recover(); value != nil {
			o.log.ErrorContext(ctx, "panic in gRPC handler", "method", name, "panic", value, "stack", string(debug.Stack()))
			err = status.Error(codes.Internal, "internal server error")
		} else {
			err = domainerror.Status(err)
			if status.Code(err) == codes.Internal {
				o.log.ErrorContext(ctx, "gRPC request failed", "method", name, "error", raw)
			}
		}

		code := status.Code(err)
		elapsed := time.Since(start)
		o.duration.Record(ctx, elapsed.Seconds(), metric.WithAttributes(
			attribute.String("rpc.method", method), attribute.Int("rpc.grpc.status_code", int(code)),
		))
		o.log.DebugContext(ctx, "gRPC request", "method", name, "code", code.String(), "duration", elapsed)
		span.SetAttributes(attribute.Int("rpc.grpc.status_code", int(code)))
		if code != codes.OK {
			span.SetStatus(otelcodes.Error, code.String())
		}
		span.End()
	}()
	return handle(ctx)
}

type serverStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s serverStream) Context() context.Context {
	return s.ctx
}

type metadataCarrier metadata.MD

func (m metadataCarrier) Get(key string) string {
	values := metadata.MD(m).Get(key)
	if len(values) == 0 {
		return ""
	}
	return values[0]
}

func (m metadataCarrier) Set(key, value string) {
	metadata.MD(m).Set(key, value)
}

func (m metadataCarrier) Keys() []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	return keys
}
