package resilience

import (
	"sync"
	"time"
)

const halfOpen = "half-open"

type Outcome uint8

const (
	Ignored Outcome = iota
	Success
	Failure
)

type Breaker struct {
	mu                         sync.Mutex
	interrupted                chan struct{}
	transitions                map[string]int64
	failures, successes        int
	failureLimit, successLimit int
	cooldown                   time.Duration
	now                        func() time.Time
	opened                     time.Time
	state                      string
	generation                 uint64
	probing                    bool
}

func NewBreaker(failures, successes int, cooldown time.Duration, now func() time.Time) *Breaker {
	return &Breaker{interrupted: make(chan struct{}), transitions: make(map[string]int64), failureLimit: failures, successLimit: successes, cooldown: cooldown, now: now, state: "closed"}
}

func (b *Breaker) Allow() (func(Outcome), bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state == "open" {
		if b.now().Sub(b.opened) < b.cooldown {
			return nil, false
		}
		b.interrupted = make(chan struct{})
		b.transition(halfOpen)
		b.successes = 0
		b.generation++
	}
	if b.state == halfOpen {
		if b.probing {
			return nil, false
		}
		b.probing = true
	}
	generation := b.generation
	return func(outcome Outcome) { b.complete(generation, outcome) }, true
}

func (b *Breaker) complete(generation uint64, outcome Outcome) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if generation != b.generation {
		return
	}
	if outcome == Ignored {
		if b.state == halfOpen {
			b.probing = false
		}
		return
	}
	switch {
	case b.state == halfOpen:
		b.probing = false
		if outcome == Success {
			b.successes++
			if b.successes >= b.successLimit {
				b.transition("closed")
				b.failures = 0
				b.generation++
			}
			return
		}
	case outcome == Success:
		b.failures = 0
		return
	default:
		b.failures++
		if b.failures < b.failureLimit {
			return
		}
	}
	close(b.interrupted)
	b.transition("open")
	b.opened = b.now()
	b.generation++
}

func (b *Breaker) transition(state string) {
	b.state = state
	b.transitions[state]++
}

func (b *Breaker) Transitions(state string) int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.transitions[state]
}

func (b *Breaker) Interrupted() <-chan struct{} {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.interrupted
}

func (b *Breaker) State() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state
}
