package create

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/BeganovR/Golang-BeganovR/internal/domain/trip"
)

type commandRepository interface {
	Claim(context.Context, uuid.UUID, uuid.UUID) (bool, error)
}

type Command struct {
	create   *Usecase
	commands commandRepository
}

func NewCommand(create *Usecase, commands commandRepository) *Command {
	return &Command{create: create, commands: commands}
}

func (u *Command) Execute(ctx context.Context, id uuid.UUID, input trip.Trip) (bool, error) {
	input, err := u.create.prepare(input)
	if err != nil {
		return false, err
	}
	var claimed bool
	err = u.create.txm.Do(ctx, func(ctx context.Context) error {
		var err error
		claimed, err = u.commands.Claim(ctx, id, input.ID)
		if err != nil {
			return fmt.Errorf("claim command: %w", err)
		}
		if !claimed {
			return nil
		}
		return u.create.save(ctx, input)
	})
	if err != nil {
		return false, fmt.Errorf("create trip from command: %w", err)
	}
	if claimed {
		u.create.reportCreated(ctx, input.ID)
	}
	return !claimed, nil
}
