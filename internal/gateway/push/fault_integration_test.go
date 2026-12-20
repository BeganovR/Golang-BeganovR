package push_test

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/BeganovR/Golang-BeganovR/internal/domain/trip"
	"github.com/BeganovR/Golang-BeganovR/internal/gateway/push"
	"github.com/BeganovR/Golang-BeganovR/internal/infra/resilience"
	"github.com/BeganovR/Golang-BeganovR/internal/infra/telemetry"
	"github.com/BeganovR/Golang-BeganovR/internal/worker/positions"
)

type faultCandidates struct {
	batch   []trip.StaleCandidate
	scanned atomic.Bool
}

func (r *faultCandidates) ListStale(context.Context, time.Time, time.Duration, *trip.StaleCandidate, int) ([]trip.StaleCandidate, error) {
	if r.scanned.Swap(true) {
		return nil, nil
	}
	return r.batch, nil
}

func TestPushFaultComparison(t *testing.T) {
	addr := os.Getenv("PUSH_FAULT_TEST_ADDR")
	if addr == "" {
		t.Skip("PUSH_FAULT_TEST_ADDR is not set")
	}
	for _, name := range []string{"baseline", "resilient"} {
		t.Run(name, func(t *testing.T) {
			reader := sdkmetric.NewManualReader()
			meters := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
			t.Cleanup(func() {
				if err := meters.Shutdown(context.Background()); err != nil {
					t.Error(err)
				}
			})
			cfg := push.Config{Addr: addr, Timeout: time.Second}
			if name == "resilient" {
				cfg.Retry = resilience.Policy{Attempts: 3, Initial: 100 * time.Millisecond, Max: 2 * time.Second, Multiplier: 2, Jitter: 0.2}
				cfg.AttemptTimeout, cfg.Rate, cfg.Burst = 500*time.Millisecond, 20, 40
				cfg.BreakerFailures, cfg.BreakerSuccesses, cfg.BreakerCooldown = 5, 2, 5*time.Second
			}
			gateway, err := push.New(cfg, tracenoop.NewTracerProvider(), meters)
			if err != nil {
				t.Fatal(err)
			}
			closeGateway(t, gateway)
			instruments, err := telemetry.NewPositions(meters)
			if err != nil {
				t.Fatal(err)
			}
			repo := &faultCandidates{}
			for range 12 {
				repo.batch = append(repo.batch, trip.StaleCandidate{TripID: uuid.New(), DriverID: uuid.New(), LastSeenAt: time.Now().Add(-time.Hour)})
			}
			pool := positions.New(positions.Config{
				CheckInterval: 10 * time.Millisecond, StaleAfter: time.Minute, QueryTimeout: time.Second,
				RequestTimeout: time.Second, Workers: 4, QueueSize: 12, BatchSize: 12,
			}, repo, gateway, instruments, tracenoop.NewTracerProvider(), slog.New(slog.DiscardHandler))
			data := runPool(t, pool, reader)
			logMetrics(t, data)
		})
	}
}

func workerMetrics(data metricdata.ResourceMetrics) (completed, failures, queue, active int64) {
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			switch m.Name {
			case "tripgo.position_requests":
				for _, p := range m.Data.(metricdata.Sum[int64]).DataPoints {
					completed += p.Value
					result, _ := p.Attributes.Value(attribute.Key("result"))
					if result.AsString() == "error" {
						failures += p.Value
					}
				}
			case "tripgo.position_requests.queue.size":
				queue = m.Data.(metricdata.Gauge[int64]).DataPoints[0].Value
			case "tripgo.position_requests.workers.active":
				active = m.Data.(metricdata.Gauge[int64]).DataPoints[0].Value
			}
		}
	}

	return completed, failures, queue, active
}

func TestPushBreakerRecovery(t *testing.T) {
	addr, admin := os.Getenv("PUSH_FAULT_TEST_ADDR"), os.Getenv("PUSH_FAULT_TEST_ADMIN_PORT")
	if addr == "" || admin == "" {
		t.Skip("Push fault test addresses are not set")
	}
	port, err := strconv.ParseUint(admin, 10, 16)
	if err != nil || port == 0 {
		t.Fatal("invalid admin port")
	}
	transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", net.JoinHostPort("127.0.0.1", strconv.FormatUint(port, 10)))
	}}
	t.Cleanup(transport.CloseIdleConnections)
	client := http.Client{Timeout: time.Second, Transport: transport}
	patch := func(ctx context.Context, body string) error {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://localhost/admin/behaviour", strings.NewReader(body))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		res, err := client.Do(req)
		if err != nil {
			return err
		}
		defer res.Body.Close()
		if res.StatusCode >= 300 {
			return fmt.Errorf("admin status %d", res.StatusCode)
		}
		return nil
	}
	const reset = `{"fail_rate":0,"latency_ms":0}`
	t.Cleanup(func() {
		if err := patch(context.Background(), reset); err != nil {
			t.Error(err)
		}
	})
	if err := patch(t.Context(), `{"fail_rate":1,"latency_ms":0}`); err != nil {
		t.Fatal(err)
	}
	reader := sdkmetric.NewManualReader()
	meters := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() {
		if err := meters.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	const cooldown = 5 * time.Second
	gateway, err := push.New(push.Config{Addr: addr, Timeout: time.Second, AttemptTimeout: 500 * time.Millisecond, BreakerFailures: 5, BreakerSuccesses: 2, BreakerCooldown: cooldown}, tracenoop.NewTracerProvider(), meters)
	if err != nil {
		t.Fatal(err)
	}
	closeGateway(t, gateway)
	call := func() error { return gateway.RequestPosition(t.Context(), uuid.New(), uuid.New()) }
	for range 5 {
		if err := call(); err == nil {
			t.Fatal("expected failure")
		}
	}
	if err := patch(t.Context(), reset); err != nil {
		t.Fatal(err)
	}
	if err := call(); status.Code(err) != codes.Unavailable {
		t.Fatalf("open breaker: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), cooldown+2*time.Second)
	defer cancel()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-ticker.C:
		}
		err := call()
		if err == nil {
			break
		}
		if status.Code(err) != codes.Unavailable {
			t.Fatal(err)
		}
	}
	for range 2 {
		if err := call(); err != nil {
			t.Fatal(err)
		}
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
					if state.AsString() == "closed" && p.Value == 1 {
						return
					}
				}
			}
		}
	}
	t.Fatal("breaker did not close")
}

func runPool(t *testing.T, pool *positions.Pool, reader *sdkmetric.ManualReader) metricdata.ResourceMetrics {
	t.Helper()
	started := time.Now()
	pool.Start(t.Context())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := pool.Shutdown(ctx); err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	var data metricdata.ResourceMetrics
	var peakQueue, peakWorkers int64
	for {
		if err := reader.Collect(ctx, &data); err != nil {
			t.Fatal(err)
		}
		completed, failures, queue, active := workerMetrics(data)
		peakQueue, peakWorkers = max(peakQueue, queue), max(peakWorkers, active)
		if completed == 12 && queue == 0 && active == 0 {
			if failures != 12 || peakQueue == 0 || peakWorkers != 4 {
				t.Fatalf("failures=%d peak queue=%d peak workers=%d", failures, peakQueue, peakWorkers)
			}
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-ticker.C:
		}
	}
	t.Logf("elapsed: %s, peak queue: %d, peak workers: %d", time.Since(started), peakQueue, peakWorkers)
	return data
}

func logMetrics(t *testing.T, data metricdata.ResourceMetrics) {
	t.Helper()
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			switch points := m.Data.(type) {
			case metricdata.Histogram[float64]:
				for _, p := range points.DataPoints {
					t.Logf("%s %v count=%d sum=%.3fs", m.Name, p.Attributes, p.Count, p.Sum)
				}
			case metricdata.Sum[int64]:
				for _, p := range points.DataPoints {
					t.Logf("%s %v value=%d", m.Name, p.Attributes, p.Value)
				}
			case metricdata.Gauge[int64]:
				for _, p := range points.DataPoints {
					t.Logf("%s %v value=%d", m.Name, p.Attributes, p.Value)
				}
			}
		}
	}
}
