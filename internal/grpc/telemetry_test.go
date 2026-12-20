package grpctransport_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/BeganovR/Golang-BeganovR/internal/domain/trip"
	tripv1 "github.com/BeganovR/Golang-BeganovR/internal/generated/trip/v1"
)

func TestRPCRecoversAndRecordsTraceAndDuration(t *testing.T) {
	deps, mocks := newServerDeps(t)
	reader := sdkmetric.NewManualReader()
	metrics := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	recorder := tracetest.NewSpanRecorder()
	traces := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	t.Cleanup(func() {
		if err := metrics.Shutdown(context.WithoutCancel(t.Context())); err != nil {
			t.Errorf("shutdown meters: %v", err)
		}
		if err := traces.Shutdown(context.WithoutCancel(t.Context())); err != nil {
			t.Errorf("shutdown traces: %v", err)
		}
	})
	deps.Metrics, deps.Traces = metrics, traces
	client := tripv1.NewTripServiceClient(connect(t, deps))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	const traceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	const parentID = "00f067aa0ba902b7"
	ctx = metadata.AppendToOutgoingContext(ctx, "traceparent", "00-"+traceID+"-"+parentID+"-01")
	id := uuid.New()
	mocks.get.EXPECT().Execute(gomock.Any(), id).DoAndReturn(func(context.Context, uuid.UUID) (trip.Trip, error) {
		panic("private failure")
	})

	_, err := client.GetTrip(ctx, &tripv1.GetTripRequest{TripId: id.String()})
	if status.Code(err) != codes.Internal {
		t.Fatalf("panic returned %v", err)
	}
	spans := recorder.Ended()
	if len(spans) != 1 {
		t.Fatalf("got %d spans, want one", len(spans))
	}
	parent := spans[0].Parent()
	if parent.TraceID().String() != traceID || parent.SpanID().String() != parentID || !parent.IsRemote() ||
		spans[0].SpanKind() != trace.SpanKindServer {
		t.Fatalf("unexpected parent %v for span %v", parent, spans[0].SpanContext())
	}
	checkDuration(t, ctx, reader)
}

func checkDuration(t *testing.T, ctx context.Context, reader *sdkmetric.ManualReader) {
	t.Helper()
	var result metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &result); err != nil {
		t.Fatal(err)
	}
	for _, scope := range result.ScopeMetrics {
		for _, metric := range scope.Metrics {
			if metric.Name != "rpc.server.duration" {
				continue
			}
			histogram, ok := metric.Data.(metricdata.Histogram[float64])
			if !ok || metric.Unit != "s" || len(histogram.DataPoints) != 1 {
				t.Fatalf("unexpected duration metric: %+v", metric)
			}
			point := histogram.DataPoints[0]
			method, _ := point.Attributes.Value(attribute.Key("rpc.method"))
			code, _ := point.Attributes.Value(attribute.Key("rpc.grpc.status_code"))
			if point.Count != 1 || point.Sum < 0 || method.AsString() != "GetTrip" || code.AsInt64() != int64(codes.Internal) {
				t.Fatalf("unexpected duration measurement: %+v", point)
			}
			return
		}
	}
	t.Fatal("missing rpc.server.duration")
}
