package kafka

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/BeganovR/Golang-BeganovR/internal/consumer/tripcommands"
	"github.com/BeganovR/Golang-BeganovR/internal/domain/trip"
)

func dlqReason(err error) string {
	var validation *trip.ValidationError
	switch {
	case errors.Is(err, tripcommands.ErrInvalidCommand), errors.As(err, &validation):
		return "invalid_command"
	case errors.Is(err, trip.ErrDriverBusy):
		return "driver_busy"
	default:
		return "processing_failed"
	}
}

func dlqError(err error) string {
	switch {
	case errors.Is(err, tripcommands.ErrInvalidCommand):
		return err.Error()
	case errors.Is(err, trip.ErrDriverBusy):
		return "driver already has an active trip"
	default:
		var validation *trip.ValidationError
		if errors.As(err, &validation) {
			return validation.Error()
		}
		return "create trip failed"
	}
}

func dlqRecord(topic string, original *kgo.Record, cause error, now time.Time) *kgo.Record {
	recordHeaders := append(headers(nil), original.Headers...)
	recordHeaders.Set("dlq.reason", dlqReason(cause))
	recordHeaders.Set("dlq.error", dlqError(cause))
	recordHeaders.Set("dlq.original_topic", original.Topic)
	recordHeaders.Set("dlq.original_partition", strconv.FormatInt(int64(original.Partition), 10))
	recordHeaders.Set("dlq.original_offset", strconv.FormatInt(original.Offset, 10))
	recordHeaders.Set("dlq.occurred_at", now.UTC().Format(time.RFC3339Nano))
	return &kgo.Record{Topic: topic, Key: original.Key, Value: original.Value, Headers: recordHeaders}
}

type dlqFailure struct {
	cause error
	err   error
}

func (e *dlqFailure) Error() string { return e.err.Error() }
func (e *dlqFailure) Unwrap() error { return e.err }

func (b *Broker) sendToDLQ(ctx context.Context, original *kgo.Record, cause error) error {
	record := dlqRecord(b.cfg.DLQTopic, original, cause, time.Now())
	if err := b.publish(ctx, record); err != nil {
		return &dlqFailure{cause: cause, err: err}
	}
	b.metrics.observeCommand(ctx, "dlq")
	attrs := []slog.Attr{
		slog.String("topic", original.Topic),
		slog.Int("partition", int(original.Partition)),
		slog.Int64("offset", original.Offset),
		slog.String("reason", dlqReason(cause)),
		slog.String("error", dlqError(cause)),
	}
	var sqlError interface{ SQLState() string }
	switch {
	case errors.As(cause, &sqlError):
		attrs = append(attrs, slog.String("sqlstate", sqlError.SQLState()))
	case errors.Is(cause, context.DeadlineExceeded):
		attrs = append(attrs, slog.String("error_type", "timeout"))
	case errors.Is(cause, context.Canceled):
		attrs = append(attrs, slog.String("error_type", "canceled"))
	}
	b.logger.LogAttrs(ctx, slog.LevelError, "command sent to DLQ", attrs...)
	return nil
}
