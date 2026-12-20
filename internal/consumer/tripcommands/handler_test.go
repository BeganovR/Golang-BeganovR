package tripcommands_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	"github.com/BeganovR/Golang-BeganovR/internal/consumer/tripcommands"
	"github.com/BeganovR/Golang-BeganovR/internal/domain/trip"
)

const commandJSON = `{
  "command_id":"3a7c1e55-2f90-4b6d-9a11-6d4e0f2b8c73",
  "user_id":"5cb72c04-7650-45c9-a79b-bcdba0631e0c",
  "driver_id":"8860b315-ec86-42eb-a17c-7c163d721ff5",
  "start_point":{"latitude":0,"longitude":30.3146},
  "end_point":{"latitude":59.929,"longitude":0},
  "price":0,
  "issued_at":"2026-08-24T12:00:00Z",
  "future_field":true
}`

const driverID = "8860b315-ec86-42eb-a17c-7c163d721ff5"

func TestHandleValidAndDuplicateCommand(t *testing.T) {
	executor := NewMockExecutor(gomock.NewController(t))
	h := tripcommands.New(executor)
	id := uuid.MustParse("3a7c1e55-2f90-4b6d-9a11-6d4e0f2b8c73")
	input := trip.Trip{
		UserID: uuid.MustParse("5cb72c04-7650-45c9-a79b-bcdba0631e0c"), DriverID: uuid.MustParse(driverID),
		StartPoint: trip.Point{Longitude: 30.3146}, EndPoint: trip.Point{Latitude: 59.929},
	}
	gomock.InOrder(
		executor.EXPECT().Execute(t.Context(), id, input).Return(false, nil),
		executor.EXPECT().Execute(t.Context(), id, input).Return(true, nil),
	)
	for _, want := range []bool{false, true} {
		got, err := h.Handle(t.Context(), []byte(driverID), []byte(commandJSON), "application/json; charset=utf-8")
		if err != nil || got != want {
			t.Fatalf("duplicate = %v, error = %v; want %v, nil", got, err, want)
		}
	}
}

func TestHandleRejectsMalformedCommands(t *testing.T) {
	tests := []struct {
		name      string
		key       string
		value     string
		mediaType string
	}{
		{"wrong content type", driverID, commandJSON, "text/plain"},
		{"bit JSON", driverID, "{", tripcommands.ContentType},
		{"trailing data", driverID, commandJSON + "{}", tripcommands.ContentType},
		{"null", driverID, "null", tripcommands.ContentType},
		{"wrong key", "someone else", commandJSON, tripcommands.ContentType},
		{"null price", driverID, strings.Replace(commandJSON, `"price":0`, `"price":null`, 1), tripcommands.ContentType},
		{"missing latitude", driverID, strings.Replace(commandJSON, `"latitude":0,`, "", 1), tripcommands.ContentType},
		{"non-UTC time", driverID, strings.Replace(commandJSON, "2026-08-24T12:00:00Z", "2026-08-24T12:00:00+03:00", 1), tripcommands.ContentType},
		{"missing time", driverID, strings.Replace(commandJSON, `"issued_at":"2026-08-24T12:00:00Z",`, "", 1), tripcommands.ContentType},
		{"bad command id", driverID, strings.Replace(commandJSON, "3a7c1e55-2f90-4b6d-9a11-6d4e0f2b8c73", "bad", 1), tripcommands.ContentType},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := tripcommands.New(NewMockExecutor(gomock.NewController(t)))
			_, err := h.Handle(t.Context(), []byte(tt.key), []byte(tt.value), tt.mediaType)
			if !errors.Is(err, tripcommands.ErrInvalidCommand) {
				t.Fatalf("error = %v, want invalid command", err)
			}
		})
	}
}
