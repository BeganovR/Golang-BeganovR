//go:generate go tool mockgen -source contract.go -destination mocks_test.go -package kafka -mock_names recordProducer=MockRecordProducer,offsetCommitter=MockOffsetCommitter,commandHandler=MockCommandHandler

package kafka

import (
	"context"

	"github.com/twmb/franz-go/pkg/kgo"
)

type recordProducer interface {
	Produce(context.Context, *kgo.Record, func(*kgo.Record, error))
	Close()
}

type offsetCommitter interface {
	CommitRecords(context.Context, ...*kgo.Record) error
}

type commandHandler interface {
	Handle(context.Context, []byte, []byte, string) (bool, error)
}
