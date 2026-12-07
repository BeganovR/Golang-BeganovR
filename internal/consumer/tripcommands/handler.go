package tripcommands

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"mime"
	"time"

	"github.com/google/uuid"

	"github.com/BeganovR/Golang-BeganovR/internal/domain/trip"
)

var ErrInvalidCommand = errors.New("invalid create trip command")

const ContentType = "application/json"

type Handler struct {
	executor Executor
}

func New(executor Executor) *Handler {
	return &Handler{executor: executor}
}

type point struct {
	Latitude  *float64 `json:"latitude"`
	Longitude *float64 `json:"longitude"`
}

type command struct {
	ID         uuid.UUID  `json:"command_id"`
	UserID     uuid.UUID  `json:"user_id"`
	DriverID   uuid.UUID  `json:"driver_id"`
	StartPoint point      `json:"start_point"`
	EndPoint   point      `json:"end_point"`
	Price      *int64     `json:"price"`
	IssuedAt   *time.Time `json:"issued_at"`
}

func (h *Handler) Handle(ctx context.Context, key, value []byte, contentType string) (bool, error) {
	mediaType, _, err := mime.ParseMediaType(contentType)
	if err != nil || mediaType != ContentType {
		return false, fmt.Errorf("%w: content-type must be %s", ErrInvalidCommand, ContentType)
	}
	var cmd command
	if err := json.Unmarshal(value, &cmd); err != nil {
		return false, fmt.Errorf("%w: invalid JSON or field type", ErrInvalidCommand)
	}
	if err := cmd.validate(key); err != nil {
		return false, err
	}
	input := trip.Trip{
		UserID:     cmd.UserID,
		DriverID:   cmd.DriverID,
		StartPoint: trip.Point{Latitude: *cmd.StartPoint.Latitude, Longitude: *cmd.StartPoint.Longitude},
		EndPoint:   trip.Point{Latitude: *cmd.EndPoint.Latitude, Longitude: *cmd.EndPoint.Longitude},
		Price:      *cmd.Price,
	}
	return h.executor.Execute(ctx, cmd.ID, input)
}

func (c command) validate(key []byte) error {
	switch {
	case c.ID == uuid.Nil:
		return fmt.Errorf("%w: command_id is required", ErrInvalidCommand)
	case c.UserID == uuid.Nil:
		return fmt.Errorf("%w: user_id is required", ErrInvalidCommand)
	case c.DriverID == uuid.Nil:
		return fmt.Errorf("%w: driver_id is required", ErrInvalidCommand)
	case string(key) != c.DriverID.String():
		return fmt.Errorf("%w: key must match driver_id", ErrInvalidCommand)
	case c.StartPoint.Latitude == nil || c.StartPoint.Longitude == nil:
		return fmt.Errorf("%w: start_point requires latitude and longitude", ErrInvalidCommand)
	case c.EndPoint.Latitude == nil || c.EndPoint.Longitude == nil:
		return fmt.Errorf("%w: end_point requires latitude and longitude", ErrInvalidCommand)
	case c.Price == nil:
		return fmt.Errorf("%w: price is required", ErrInvalidCommand)
	case c.IssuedAt == nil:
		return fmt.Errorf("%w: issued_at is required", ErrInvalidCommand)
	default:
		_, offset := c.IssuedAt.Zone()
		if offset != 0 {
			return fmt.Errorf("%w: issued_at must be in UTC", ErrInvalidCommand)
		}
		return nil
	}
}
