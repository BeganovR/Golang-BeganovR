package watch

import (
	"context"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/BeganovR/Golang-BeganovR/internal/domain/trip"
	tripv1 "github.com/BeganovR/Golang-BeganovR/internal/generated/trip/v1"
	"github.com/BeganovR/Golang-BeganovR/internal/grpc/trip/codec"
	"github.com/BeganovR/Golang-BeganovR/internal/grpc/trip/get"
)

func (h *Hub) Watch(req *tripv1.WatchTripPositionsRequest, stream tripv1.TripService_WatchTripPositionsServer, usecase get.Usecase, queryTimeout, drainTimeout time.Duration) error {
	id, err := codec.ID("trip_id", req.GetTripId())
	if err != nil {
		return err
	}
	sub, ok := h.subscribe(id)
	if !ok {
		return status.Error(codes.Unavailable, "server is shutting down")
	}
	defer h.unsubscribe(id, sub)

	ctx, cancel := context.WithTimeout(stream.Context(), queryTimeout)
	state, err := usecase.Execute(ctx, id)
	cancel()
	if err != nil {
		return err
	}
	if state.Status == trip.TripStatusCompleted {
		h.mu.Lock()
		sub.finish()
		h.mu.Unlock()
	}
	if err := stream.SendHeader(nil); err != nil {
		return err
	}

	result := make(chan error, 1)
	go func() {
		result <- sub.send(stream)
	}()
	return sub.wait(stream.Context(), result, drainTimeout)
}

func (s *subscription) wait(ctx context.Context, result <-chan error, drainTimeout time.Duration) error {
	finished := (<-chan struct{})(s.finished)
	var deadline <-chan time.Time
	for {
		select {
		case <-s.done:
			return s.err
		case err := <-result:
			return err
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		case <-finished:
			finished = nil
			timer := time.NewTimer(drainTimeout)
			defer timer.Stop()
			deadline = timer.C
		case <-deadline:
			return status.Error(codes.ResourceExhausted, "position stream did not drain in time")
		}
	}
}

func (s *subscription) send(stream tripv1.TripService_WatchTripPositionsServer) error {
	for {
		select {
		case <-s.done:
			return s.err
		default:
		}
		select {
		case <-s.done:
			return s.err
		case <-stream.Context().Done():
			return status.FromContextError(stream.Context().Err()).Err()
		case position, ok := <-s.positions:
			if !ok {
				return nil
			}
			encoded, err := codec.Position(position)
			if err != nil {
				return err
			}
			if err := stream.Send(encoded); err != nil {
				return err
			}
		}
	}
}
