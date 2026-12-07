package kafka

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

const (
	maxPollRecords = 16
	pollInterval   = 50 * time.Millisecond
	reconnectDelay = time.Second
)

func (b *Broker) Run(ctx context.Context) error {
	return b.RunWithDrain(ctx, context.WithoutCancel(ctx))
}

func (b *Broker) RunWithDrain(ctx, drainCtx context.Context) error {
	rebalance := make(chan struct{}, 1)
	retries := &partitionRetries{pending: make(map[int32]partitionRetry)}
	revoke := func(_ context.Context, client *kgo.Client, partitions map[string][]int32) {
		retries.forget(partitions[b.cfg.CommandsTopic])
		client.ResumeFetchPartitions(partitions)
	}
	clientCtx, cancelClient := context.WithCancel(drainCtx)
	defer cancelClient()
	client, err := kgo.NewClient(
		kgo.WithContext(clientCtx),
		kgo.SeedBrokers(b.cfg.Brokers...),
		kgo.ConsumerGroup(b.cfg.Group),
		kgo.ConsumeTopics(b.cfg.CommandsTopic),
		kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.OnPartitionsRevoked(revoke),
		kgo.OnPartitionsLost(revoke),
		kgo.FetchMaxWait(250*time.Millisecond),
		kgo.RebalanceTimeout(max(time.Minute, (2*maxPollRecords+1)*b.cfg.OperationTimeout)),
		kgo.OnPartitionsCallbackBlocked(func(context.Context, *kgo.Client) {
			select {
			case rebalance <- struct{}{}:
			default:
			}
		}),
	)
	if err != nil {
		return fmt.Errorf("create Kafka consumer: %w", err)
	}

	lagCtx, stopLag := context.WithCancel(ctx)
	var lag sync.WaitGroup
	lag.Go(func() { b.measureLag(lagCtx) })
	err = b.consume(ctx, drainCtx, client, rebalance, retries)
	stopLag()
	lag.Wait()

	leaveCtx, cancelLeave := context.WithTimeout(drainCtx, b.cfg.OperationTimeout)
	leaveErr := client.LeaveGroupContext(leaveCtx)
	cancelLeave()
	cancelClient()
	client.Close()
	if leaveErr != nil {
		leaveErr = fmt.Errorf("leave Kafka consumer group: %w", leaveErr)
	}
	return errors.Join(err, leaveErr, drainCtx.Err())
}

func (b *Broker) consume(ctx, drainCtx context.Context, client *kgo.Client, rebalance <-chan struct{}, retries *partitionRetries) error {
	results := make(chan partitionResult, maxPollRecords)
	var active int
	var rebalancing bool
	var drainErr error
	pollAfter := time.Now()

	for ctx.Err() == nil || active > 0 {
		if active == 0 {
			client.AllowRebalance()
			rebalancing = false
		}

		select {
		case <-rebalance:
			rebalancing = active > 0
		default:
		}

		var ready <-chan time.Time
		if ctx.Err() == nil && !rebalancing && active < maxPollRecords {
			ready = time.After(time.Until(pollAfter))
		}
		stopping := ctx.Done()
		if ctx.Err() != nil {
			stopping = nil
		}

		select {
		case <-stopping:
		case <-rebalance:
			rebalancing = active > 0
		case result := <-results:
			active--
			if ctx.Err() != nil {
				drainErr = errors.Join(drainErr, result.err)
			}
			b.finishPartition(ctx, client, result, retries)
		case <-ready:
			now := time.Now()
			if available := retries.ready(now); len(available) > 0 {
				client.ResumeFetchPartitions(map[string][]int32{b.cfg.CommandsTopic: available})
			}
			pollCtx, cancel := context.WithTimeout(ctx, pollInterval)
			fetches := client.PollRecords(pollCtx, maxPollRecords-active)
			cancel()
			pollAfter = now.Add(pollInterval)
			fetches.EachError(func(topic string, partition int32, err error) {
				if topic == "" && (errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)) {
					return
				}
				b.logger.WarnContext(ctx, "Kafka fetch failed", "topic", topic, "partition", partition, "error", err)
				pollAfter = now.Add(reconnectDelay)
			})
			partitions := make(map[int32][]*kgo.Record)
			for _, record := range fetches.Records() {
				partitions[record.Partition] = append(partitions[record.Partition], record)
			}
			for partition, records := range partitions {
				client.PauseFetchPartitions(map[string][]int32{b.cfg.CommandsTopic: {partition}})
				active++
				retry := retries.take(partition)
				go func() { results <- b.processPartition(ctx, drainCtx, client, records, retry) }()
			}
		}
	}
	client.AllowRebalance()
	return drainErr
}

type partitionResult struct {
	partition int32
	retry     *kgo.Record
	failure   partitionRetry
	err       error
	permanent bool
}

func (b *Broker) finishPartition(ctx context.Context, client *kgo.Client, result partitionResult, retries *partitionRetries) {
	if ctx.Err() != nil {
		return
	}
	partitions := map[string][]int32{b.cfg.CommandsTopic: {result.partition}}
	if result.err == nil {
		client.ResumeFetchPartitions(partitions)
		return
	}
	if result.permanent {
		b.logger.ErrorContext(ctx, "Kafka partition paused after permanent DLQ failure",
			"topic", b.cfg.CommandsTopic, "partition", result.partition, "offset", result.retry.Offset, "error", result.err)
		return
	}
	b.logger.WarnContext(ctx, "Kafka partition will resume from uncommitted offset",
		"topic", b.cfg.CommandsTopic, "partition", result.partition, "offset", result.retry.Offset, "error", result.err)
	client.SetOffsets(map[string]map[int32]kgo.EpochOffset{
		b.cfg.CommandsTopic: {result.partition: {Epoch: result.retry.LeaderEpoch, Offset: result.retry.Offset}},
	})
	retries.schedule(result.partition, result.failure)
}

func (b *Broker) processPartition(ctx, drainCtx context.Context, consumer offsetCommitter, records []*kgo.Record, retry partitionRetry) partitionResult {
	result := partitionResult{partition: records[0].Partition, failure: retry}
	var last *kgo.Record
	for _, record := range records {
		if ctx.Err() != nil {
			break
		}
		var cause error
		if record.Offset >= retry.offset {
			if record.Offset == retry.offset && record.LeaderEpoch == retry.epoch {
				cause = retry.cause
			}
			result.failure = partitionRetry{}
		}
		if err := b.handleRecord(drainCtx, record, cause); err != nil {
			var failure *dlqFailure
			if errors.As(err, &failure) {
				result.failure = partitionRetry{offset: record.Offset, epoch: record.LeaderEpoch, cause: failure.cause}
			}
			result.retry = record
			result.err = err
			result.permanent = errors.Is(err, kerr.MessageTooLarge) || errors.Is(err, kerr.TopicAuthorizationFailed) ||
				errors.Is(err, kerr.InvalidRecord) || errors.Is(err, kerr.InvalidTopicException)
			break
		}
		last = record
	}
	if last != nil {
		commitCtx, cancel := context.WithTimeout(drainCtx, b.cfg.OperationTimeout)
		err := consumer.CommitRecords(commitCtx, last)
		cancel()
		if err != nil {
			result.retry = records[0]
			result.err = errors.Join(result.err, fmt.Errorf("commit command offsets: %w", err))
			result.permanent = false
		}
	}
	return result
}

func (b *Broker) handleRecord(ctx context.Context, record *kgo.Record, cause error) error {
	recordHeaders := headers(record.Headers)
	ctx = b.propagator.Extract(ctx, &recordHeaders)
	ctx, span := b.tracer.Start(ctx, "consume", trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(attribute.String(messagingTopic, record.Topic),
			attribute.Int("messaging.destination.partition.id", int(record.Partition)),
			attribute.Int64("messaging.kafka.offset", record.Offset)))
	defer span.End()

	var duplicate bool
	if cause == nil {
		commandCtx, cancel := context.WithTimeout(ctx, b.cfg.OperationTimeout)
		duplicate, cause = b.handler.Handle(commandCtx, record.Key, record.Value, recordHeaders.Get(contentTypeKey))
		cancel()
	}
	if cause != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
		span.SetStatus(codes.Error, dlqReason(cause))
		return b.sendToDLQ(ctx, record, cause)
	}
	if duplicate {
		b.metrics.observeCommand(ctx, "duplicate")
	} else {
		b.metrics.observeCommand(ctx, "ok")
	}
	return nil
}
