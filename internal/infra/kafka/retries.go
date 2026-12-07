package kafka

import (
	"sync"
	"time"
)

type partitionRetry struct {
	at     time.Time
	offset int64
	epoch  int32
	cause  error
}

type partitionRetries struct {
	mu      sync.Mutex
	pending map[int32]partitionRetry
}

func (r *partitionRetries) schedule(partition int32, retry partitionRetry) {
	r.mu.Lock()
	defer r.mu.Unlock()
	retry.at = time.Now().Add(reconnectDelay)
	r.pending[partition] = retry
}

func (r *partitionRetries) ready(now time.Time) []int32 {
	r.mu.Lock()
	defer r.mu.Unlock()
	var ready []int32
	for partition, retry := range r.pending {
		if !retry.at.IsZero() && !now.Before(retry.at) {
			ready = append(ready, partition)
			retry.at = time.Time{}
			r.pending[partition] = retry
		}
	}
	return ready
}

func (r *partitionRetries) take(partition int32) partitionRetry {
	r.mu.Lock()
	defer r.mu.Unlock()
	retry := r.pending[partition]
	delete(r.pending, partition)
	return retry
}

func (r *partitionRetries) forget(partitions []int32) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, partition := range partitions {
		delete(r.pending, partition)
	}
}
