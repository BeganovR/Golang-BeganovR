package create

import (
	"context"

	"github.com/google/uuid"

	"github.com/BeganovR/Golang-BeganovR/internal/domain/trip"
	tripv1 "github.com/BeganovR/Golang-BeganovR/internal/generated/trip/v1"
	"github.com/BeganovR/Golang-BeganovR/internal/grpc/trip/codec"
)

type Usecase interface {
	Execute(ctx context.Context, key *uuid.UUID, hash []byte, input trip.Trip) (trip.Trip, bool, error)
}

func Handle(ctx context.Context, usecase Usecase, request *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	userID, err := codec.ID("user_id", request.GetUserId())
	if err != nil {
		return nil, err
	}
	driverID, err := codec.ID("driver_id", request.GetDriverId())
	if err != nil {
		return nil, err
	}
	start, err := codec.Point("start_point", request.GetStartPoint())
	if err != nil {
		return nil, err
	}
	end, err := codec.Point("end_point", request.GetEndPoint())
	if err != nil {
		return nil, err
	}
	if request.Price == nil {
		return nil, &trip.ValidationError{Field: "price", Message: "is required"}
	}
	saved, _, err := usecase.Execute(ctx, nil, nil, trip.Trip{
		UserID: userID, DriverID: driverID, StartPoint: start, EndPoint: end, Price: request.GetPrice(),
	})
	if err != nil {
		return nil, err
	}
	return codec.Trip(saved)
}
