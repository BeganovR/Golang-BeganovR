package trip

import (
	"time"

	"github.com/google/uuid"
)

type Position struct {
	ID          int64
	TripID      uuid.UUID
	Coordinates Point
	RecordedAt  time.Time
}

type PositionFilter struct {
	From            *time.Time
	To              *time.Time
	Limit           int32
	AfterPositionID int64
}

func NormalizePositionTime(recordedAt time.Time) time.Time {
	if recordedAt.Before(time.Time{}) {
		return time.Time{}
	}
	return recordedAt.UTC()
}

type StaleCandidate struct {
	TripID     uuid.UUID
	DriverID   uuid.UUID
	LastSeenAt time.Time
}

func (p Position) Validate(now time.Time) error {
	if err := p.Coordinates.validate("coordinates"); err != nil {
		return err
	}
	if year := p.RecordedAt.UTC().Year(); year < 1 || year > 9999 {
		return &ValidationError{Field: "recorded_at", Message: "UTC year must be between 1 and 9999"}
	}
	if p.RecordedAt.After(now.Add(time.Minute)) {
		return &ValidationError{Field: "recorded_at", Message: "must be no more than one minute in the future"}
	}
	return nil
}
