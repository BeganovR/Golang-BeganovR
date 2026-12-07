package listpositions

import (
	"context"

	"github.com/google/uuid"

	"github.com/BeganovR/Golang-BeganovR/internal/domain/trip"
	tripv1 "github.com/BeganovR/Golang-BeganovR/internal/generated/trip/v1"
	"github.com/BeganovR/Golang-BeganovR/internal/grpc/trip/codec"
)

type Usecase interface {
	List(ctx context.Context, id uuid.UUID, filter trip.PositionFilter) ([]trip.Position, error)
}

const (
	defaultLimit = 100
	maxLimit     = 1000
)

func Handle(ctx context.Context, usecase Usecase, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	id, err := codec.ID("trip_id", req.GetTripId())
	if err != nil {
		return nil, err
	}
	query, err := parseFilter(req)
	if err != nil {
		return nil, err
	}
	limit := query.Limit
	query.Limit++
	positions, err := usecase.List(ctx, id, query)
	if err != nil {
		return nil, err
	}
	var next int64
	if len(positions) > int(limit) {
		positions = positions[:limit]
		next = positions[len(positions)-1].ID
	}
	result := make([]*tripv1.Position, 0, len(positions))
	for _, position := range positions {
		encoded, err := codec.Position(position)
		if err != nil {
			return nil, err
		}
		result = append(result, encoded)
	}
	return &tripv1.ListPositionsResponse{Positions: result, NextAfterPositionId: next}, nil
}

func parseFilter(req *tripv1.ListPositionsRequest) (trip.PositionFilter, error) {
	query := trip.PositionFilter{Limit: req.GetLimit(), AfterPositionID: req.GetAfterPositionId()}
	if query.Limit < 0 || query.Limit > maxLimit {
		return trip.PositionFilter{}, &trip.ValidationError{Field: "limit", Message: "must be between 0 and 1000"}
	}
	if query.Limit == 0 {
		query.Limit = defaultLimit
	}
	if query.AfterPositionID < 0 {
		return trip.PositionFilter{}, &trip.ValidationError{Field: "after_position_id", Message: "must be non-negative"}
	}
	if req.GetFrom() != nil {
		from, err := codec.DateTime("from", req.GetFrom())
		if err != nil {
			return trip.PositionFilter{}, err
		}
		query.From = &from
	}
	if req.GetTo() != nil {
		to, err := codec.DateTime("to", req.GetTo())
		if err != nil {
			return trip.PositionFilter{}, err
		}
		if query.From != nil && to.Before(*query.From) {
			return trip.PositionFilter{}, &trip.ValidationError{Field: "to", Message: "must not precede from"}
		}
		query.To = &to
	}
	return query, nil
}
