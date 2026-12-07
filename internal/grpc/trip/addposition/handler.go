package addposition

import (
	"context"

	"github.com/BeganovR/Golang-BeganovR/internal/domain/trip"
	tripv1 "github.com/BeganovR/Golang-BeganovR/internal/generated/trip/v1"
	"github.com/BeganovR/Golang-BeganovR/internal/grpc/trip/codec"
)

type Usecase interface {
	Save(ctx context.Context, input trip.Position) (trip.Position, error)
}

func Handle(ctx context.Context, usecase Usecase, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	id, err := codec.ID("trip_id", req.GetTripId())
	if err != nil {
		return nil, err
	}
	point, err := codec.Point("coordinates", req.GetCoordinates())
	if err != nil {
		return nil, err
	}
	recordedAt, err := codec.DateTime("recorded_at", req.GetRecordedAt())
	if err != nil {
		return nil, err
	}
	saved, err := usecase.Save(ctx, trip.Position{TripID: id, Coordinates: point, RecordedAt: recordedAt})
	if err != nil {
		return nil, err
	}
	return codec.Position(saved)
}
