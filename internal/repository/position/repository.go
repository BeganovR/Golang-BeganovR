package position

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/BeganovR/Golang-BeganovR/internal/domain/trip"
	"github.com/BeganovR/Golang-BeganovR/internal/infra/postgres/transaction"
)

type Repository struct {
	pool *pgxpool.Pool
}

func New(pool *pgxpool.Pool) *Repository {
	return &Repository{pool: pool}
}

func (r *Repository) Add(ctx context.Context, p trip.Position) (trip.Position, error) {
	const query = `
INSERT INTO trip_positions (trip_id, latitude, longitude, recorded_at)
VALUES ($1, $2, $3, $4)
RETURNING id`
	err := transaction.ExecutorFrom(ctx, r.pool).
		QueryRow(ctx, query, p.TripID, p.Coordinates.Latitude, p.Coordinates.Longitude, p.RecordedAt).Scan(&p.ID)
	if err != nil {
		return trip.Position{}, fmt.Errorf("insert trip position: %w", err)
	}
	return p, nil
}

func (r *Repository) List(ctx context.Context, id uuid.UUID, filter trip.PositionFilter) ([]trip.Position, error) {
	const query = `
SELECT id, trip_id, latitude, longitude, recorded_at
FROM trip_positions
WHERE trip_id = $1
  AND ($2::timestamptz IS NULL OR recorded_at >= $2)
  AND ($3::timestamptz IS NULL OR recorded_at <= $3)
  AND ($5::bigint = 0 OR (recorded_at, id) > (
    SELECT recorded_at, id FROM trip_positions WHERE id = $5 AND trip_id = $1
  ))
ORDER BY recorded_at, id
LIMIT NULLIF($4::integer, 0)`
	from := filter.From
	if from != nil {
		if from.IsZero() {
			from = nil
		} else if truncated := from.Truncate(time.Microsecond); from.After(truncated) {
			rounded := truncated.Add(time.Microsecond)
			from = &rounded
		}
	}
	rows, err := transaction.ExecutorFrom(ctx, r.pool).Query(ctx, query, id, from, filter.To, filter.Limit, filter.AfterPositionID)
	if err != nil {
		return nil, fmt.Errorf("query trip positions: %w", err)
	}
	positions, err := pgx.CollectRows(rows, scanPosition)
	if err != nil {
		return nil, fmt.Errorf("read trip positions: %w", err)
	}
	return positions, nil
}

func scanPosition(row pgx.CollectableRow) (trip.Position, error) {
	var p trip.Position
	err := row.Scan(&p.ID, &p.TripID, &p.Coordinates.Latitude, &p.Coordinates.Longitude, &p.RecordedAt)
	p.RecordedAt = trip.NormalizePositionTime(p.RecordedAt)
	return p, err
}
