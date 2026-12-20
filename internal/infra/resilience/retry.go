package resilience

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"math"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const UseBackoff time.Duration = -1

type Policy struct {
	Interrupted        func() <-chan struct{}
	Attempts           int
	Initial, Max       time.Duration
	Multiplier, Jitter float64
	attempts           metric.Int64Counter
	operation          string
}

func (p Policy) Valid() bool {
	return p.Attempts > 0 && p.Initial > 0 && p.Max >= p.Initial &&
		p.Multiplier > 1 && !math.IsInf(p.Multiplier, 0) && p.Jitter > 0 && p.Jitter <= 1
}

func (p Policy) Delay(attempt int, random float64) time.Duration {
	base := min(float64(p.Max), float64(p.Initial)*math.Pow(p.Multiplier, float64(attempt)))
	delay := base * (1 + p.Jitter*(2*random-1))
	if delay >= float64(p.Max) {
		return p.Max
	}
	return time.Duration(delay)
}

type Decision func(error) (bool, time.Duration)

func (p Policy) WithMetrics(meter metric.Meter, operation string) (Policy, error) {
	counter, err := meter.Int64Counter("tripgo.retry.attempts")
	if err != nil {
		return Policy{}, err
	}
	p.attempts, p.operation = counter, operation
	return p, nil
}

func (p Policy) record(ctx context.Context, outcome string) {
	if p.attempts != nil {
		p.attempts.Add(ctx, 1, metric.WithAttributes(attribute.String("operation", p.operation), attribute.String("outcome", outcome)))
	}
}

func (p Policy) Do(ctx context.Context, call func() error, decide Decision) error {
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if attempt > 0 {
			p.record(ctx, "retry")
		}
		err := call()
		if err == nil {
			p.record(ctx, "success")
			return nil
		}
		retry, delay := decide(err)
		if !retry || errors.Is(err, context.Canceled) {
			return err
		}
		if attempt+1 >= p.Attempts {
			p.record(ctx, "exhausted")
			return err
		}
		if delay < 0 {
			delay = p.Delay(attempt, randomFraction())
		}
		var interrupted <-chan struct{}
		if p.Interrupted != nil {
			interrupted = p.Interrupted()
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-interrupted:
			timer.Stop()
			return err
		case <-timer.C:
		}
	}
}

func randomFraction() float64 {
	var data [8]byte
	_, _ = rand.Read(data[:])
	return float64(binary.BigEndian.Uint64(data[:])>>11) / (1 << 53)
}
