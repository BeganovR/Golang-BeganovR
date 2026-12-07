package domainerror

import (
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/BeganovR/Golang-BeganovR/internal/domain/trip"
)

func Status(err error) error {
	if err == nil {
		return nil
	}
	var rpcStatus interface{ GRPCStatus() *status.Status }
	if errors.As(err, &rpcStatus) {
		return rpcStatus.GRPCStatus().Err()
	}
	var validation *trip.ValidationError
	switch {
	case errors.As(err, &validation):
		return status.Error(codes.InvalidArgument, validation.Error())
	case errors.Is(err, trip.ErrTripNotFound):
		return status.Error(codes.NotFound, trip.ErrTripNotFound.Error())
	case errors.Is(err, trip.ErrTripCompleted):
		return status.Error(codes.FailedPrecondition, trip.ErrTripCompleted.Error())
	case errors.Is(err, trip.ErrDriverBusy):
		return status.Error(codes.AlreadyExists, trip.ErrDriverBusy.Error())
	default:
		return status.Error(codes.Internal, "internal server error")
	}
}
