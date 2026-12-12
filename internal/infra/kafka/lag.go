package kafka

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
)

const lagInterval = 5 * time.Second

func (b *Broker) measureLag(ctx context.Context) {
	ticker := time.NewTicker(lagInterval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		queryCtx, cancel := context.WithTimeout(ctx, b.cfg.OperationTimeout)
		lag, err := b.groupLag(queryCtx)
		cancel()
		switch {
		case err == nil:
			b.metrics.lag.Record(ctx, lag)
		case ctx.Err() == nil:
			b.logger.DebugContext(ctx, "measure Kafka consumer lag failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (b *Broker) groupLag(ctx context.Context) (int64, error) {
	starts, err := b.admin.ListStartOffsets(ctx, b.cfg.CommandsTopic)
	if err != nil {
		return 0, fmt.Errorf("list earliest command offsets: %w", err)
	}
	ends, err := b.admin.ListEndOffsets(ctx, b.cfg.CommandsTopic)
	if err != nil {
		return 0, fmt.Errorf("list latest command offsets: %w", err)
	}
	commits, err := b.admin.FetchOffsets(ctx, b.cfg.Group)
	if err != nil && !errors.Is(err, kerr.GroupIDNotFound) {
		return 0, fmt.Errorf("fetch committed command offsets: %w", err)
	}
	return totalLag(b.cfg.CommandsTopic, starts, ends, commits)
}

func totalLag(topic string, starts, ends kadm.ListedOffsets, commits kadm.OffsetResponses) (int64, error) {
	if err := errors.Join(starts.Error(), ends.Error()); err != nil {
		return 0, fmt.Errorf("read command offsets: %w", err)
	}
	var lag int64
	for partition, end := range ends[topic] {
		start, ok := starts.Lookup(topic, partition)
		if !ok {
			return 0, fmt.Errorf("earliest command offset unavailable for partition %d", partition)
		}
		offset := start.Offset
		if commit, ok := commits.Lookup(topic, partition); ok {
			if commit.Err != nil {
				return 0, fmt.Errorf("read committed offset for partition %d: %w", partition, commit.Err)
			}
			offset = max(offset, commit.At)
		}
		lag += max(0, end.Offset-offset)
	}
	return lag, nil
}
