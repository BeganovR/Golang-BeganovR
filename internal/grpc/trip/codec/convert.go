package codec

import (
	"fmt"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/BeganovR/Golang-BeganovR/internal/domain/trip"
	tripv1 "github.com/BeganovR/Golang-BeganovR/internal/generated/trip/v1"
)

const required = "is required"

func ID(field, value string) (uuid.UUID, error) {
	id, err := uuid.Parse(value)
	if len(value) != 36 || err != nil || id == uuid.Nil {
		return uuid.Nil, &trip.ValidationError{Field: field, Message: "must be a nonzero UUID"}
	}
	return id, nil
}

func Point(field string, value *tripv1.Coordinates) (trip.Point, error) {
	if value == nil {
		return trip.Point{}, &trip.ValidationError{Field: field, Message: required}
	}
	if value.Latitude == nil {
		return trip.Point{}, &trip.ValidationError{Field: field + ".latitude", Message: required}
	}
	if value.Longitude == nil {
		return trip.Point{}, &trip.ValidationError{Field: field + ".longitude", Message: required}
	}
	return trip.Point{Latitude: value.GetLatitude(), Longitude: value.GetLongitude()}, nil
}

func DateTime(field string, value *timestamppb.Timestamp) (time.Time, error) {
	if value == nil {
		return time.Time{}, &trip.ValidationError{Field: field, Message: required}
	}
	if err := value.CheckValid(); err != nil {
		return time.Time{}, &trip.ValidationError{Field: field, Message: "must be a valid timestamp"}
	}
	return value.AsTime(), nil
}

func Trip(value trip.Trip) (*tripv1.Trip, error) {
	started, err := timestamp("started_at", &value.StartedAt)
	if err != nil {
		return nil, err
	}
	finished, err := timestamp("finished_at", value.FinishedAt)
	if err != nil {
		return nil, err
	}
	lastPosition, err := timestamp("last_position_at", value.LastPositionAt)
	if err != nil {
		return nil, err
	}
	return &tripv1.Trip{
		Id:             value.ID.String(),
		UserId:         value.UserID.String(),
		DriverId:       value.DriverID.String(),
		StartPoint:     coordinates(value.StartPoint),
		EndPoint:       coordinates(value.EndPoint),
		Price:          value.Price,
		Status:         tripStatus(value.Status),
		StartedAt:      started,
		FinishedAt:     finished,
		LastPositionAt: lastPosition,
	}, nil
}

func Position(value trip.Position) (*tripv1.Position, error) {
	recorded, err := timestamp("recorded_at", &value.RecordedAt)
	if err != nil {
		return nil, err
	}
	return &tripv1.Position{
		Id:          value.ID,
		TripId:      value.TripID.String(),
		Coordinates: coordinates(value.Coordinates),
		RecordedAt:  recorded,
	}, nil
}

func timestamp(field string, value *time.Time) (*timestamppb.Timestamp, error) {
	if value == nil {
		return nil, nil
	}
	result := timestamppb.New(*value)
	if err := result.CheckValid(); err != nil {
		return nil, fmt.Errorf("encode %s: %w", field, err)
	}
	return result, nil
}

func coordinates(value trip.Point) *tripv1.Coordinates {
	return &tripv1.Coordinates{Latitude: proto.Float64(value.Latitude), Longitude: proto.Float64(value.Longitude)}
}

func tripStatus(value trip.TripStatus) tripv1.TripStatus {
	switch value {
	case trip.TripStatusActive:
		return tripv1.TripStatus_TRIP_STATUS_ACTIVE
	case trip.TripStatusCompleted:
		return tripv1.TripStatus_TRIP_STATUS_COMPLETED
	default:
		return tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED
	}
}
