//go:generate go tool mockgen -source contract.go -destination mocks_test.go -package tripcommands_test

package tripcommands

import (
	"context"

	"github.com/google/uuid"

	"github.com/BeganovR/Golang-BeganovR/internal/domain/trip"
)

type Executor interface {
	Execute(context.Context, uuid.UUID, trip.Trip) (bool, error)
}
