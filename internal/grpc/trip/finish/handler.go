package finish

import (
	"context"

	"github.com/google/uuid"

	"github.com/BeganovR/Golang-BeganovR/internal/domain/trip"
	tripv1 "github.com/BeganovR/Golang-BeganovR/internal/generated/trip/v1"
	"github.com/BeganovR/Golang-BeganovR/internal/grpc/trip/codec"
)

type Usecase interface {
	Execute(ctx context.Context, id uuid.UUID) (trip.Trip, error)
}

func Handle(ctx context.Context, usecase Usecase, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	id, err := codec.ID("trip_id", req.GetTripId())
	if err != nil {
		return nil, err
	}
	result, err := usecase.Execute(ctx, id)
	if err != nil {
		return nil, err
	}
	return codec.Trip(result)
}
