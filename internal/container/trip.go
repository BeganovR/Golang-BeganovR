package container

import (
	"context"
	"sync"

	"github.com/google/uuid"

	"github.com/BeganovR/Golang-BeganovR/internal/domain/trip"
	"github.com/BeganovR/Golang-BeganovR/internal/grpc/trip/watch"
	"github.com/BeganovR/Golang-BeganovR/internal/usecase/trip/positions"
)

type tripFinisher interface {
	Execute(context.Context, uuid.UUID) (trip.Trip, error)
}

type tripActivity struct {
	*positions.Usecase
	finish     tripFinisher
	watch      *watch.Hub
	events     *completionEvents
	locks      tripLocks
	invalidate func(context.Context, uuid.UUID)
}

func (a *tripActivity) Save(ctx context.Context, position trip.Position) (trip.Position, error) {
	unlock, err := a.locks.acquire(ctx, position.TripID)
	if err != nil {
		return trip.Position{}, err
	}
	defer unlock()
	saved, err := a.Usecase.Save(ctx, position)
	if err == nil {
		if a.invalidate != nil {
			a.invalidate(ctx, position.TripID)
		}
		a.watch.Publish(saved)
	}
	return saved, err
}

func (a *tripActivity) Execute(ctx context.Context, id uuid.UUID) (trip.Trip, error) {
	completed, err := a.complete(ctx, id)
	if err == nil {
		a.events.enqueue(ctx, completed)
	}
	return completed, err
}

func (a *tripActivity) complete(ctx context.Context, id uuid.UUID) (trip.Trip, error) {
	unlock, err := a.locks.acquire(ctx, id)
	if err != nil {
		return trip.Trip{}, err
	}
	defer unlock()
	completed, err := a.finish.Execute(ctx, id)
	if err == nil {
		if a.invalidate != nil {
			a.invalidate(ctx, id)
		}
		a.watch.Finish(id)
	}
	return completed, err
}

type tripLocks struct {
	mu      sync.Mutex
	entries map[uuid.UUID]*tripLock
}

type tripLock struct {
	token chan struct{}
	users int
}

func (l *tripLocks) acquire(ctx context.Context, id uuid.UUID) (func(), error) {
	l.mu.Lock()
	if l.entries == nil {
		l.entries = make(map[uuid.UUID]*tripLock)
	}
	lock := l.entries[id]
	if lock == nil {
		lock = &tripLock{token: make(chan struct{}, 1)}
		l.entries[id] = lock
	}
	lock.users++
	l.mu.Unlock()

	select {
	case lock.token <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-lock.token
			l.release(id, lock)
			return nil, err
		}
		return func() {
			<-lock.token
			l.release(id, lock)
		}, nil
	case <-ctx.Done():
		l.release(id, lock)
		return nil, ctx.Err()
	}
}

func (l *tripLocks) release(id uuid.UUID, lock *tripLock) {
	l.mu.Lock()
	defer l.mu.Unlock()
	lock.users--
	if lock.users == 0 {
		delete(l.entries, id)
	}
}
