package kafka

import (
	"slices"

	"github.com/twmb/franz-go/pkg/kgo"
)

type headers []kgo.RecordHeader

func (h *headers) Get(key string) string {
	for _, header := range *h {
		if header.Key == key {
			return string(header.Value)
		}
	}
	return ""
}

func (h *headers) Set(key, value string) {
	*h = slices.DeleteFunc(*h, func(header kgo.RecordHeader) bool { return header.Key == key })
	*h = append(*h, kgo.RecordHeader{Key: key, Value: []byte(value)})
}

func (h *headers) Keys() []string {
	keys := make([]string, 0, len(*h))
	for _, header := range *h {
		keys = append(keys, header.Key)
	}
	return keys
}
