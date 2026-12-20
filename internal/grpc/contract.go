//go:generate go tool mockgen -source=contract.go -destination=mocks_test.go -package=grpctransport_test -mock_names=createUsecase=MockCreateUsecase,tripUsecase=MockTripUsecase,positionUsecase=MockPositionUsecase

package grpctransport

import (
	"context"

	"github.com/google/uuid"

	"github.com/BeganovR/Golang-BeganovR/internal/domain/trip"
)

type createUsecase interface {
	Execute(ctx context.Context, key *uuid.UUID, hash []byte, input trip.Trip) (trip.Trip, bool, error)
}

type tripUsecase interface {
	Execute(ctx context.Context, id uuid.UUID) (trip.Trip, error)
}

type positionUsecase interface {
	Save(ctx context.Context, input trip.Position) (trip.Position, error)
	List(ctx context.Context, id uuid.UUID, filter trip.PositionFilter) ([]trip.Position, error)
}
