package codec_test

import (
	"errors"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/BeganovR/Golang-BeganovR/internal/domain/trip"
	tripv1 "github.com/BeganovR/Golang-BeganovR/internal/generated/trip/v1"
	"github.com/BeganovR/Golang-BeganovR/internal/grpc/trip/codec"
)

func TestTimestampPresence(t *testing.T) {
	var zero time.Time
	at, err := codec.DateTime("recorded_at", timestamppb.New(zero))
	if err != nil || !at.IsZero() {
		t.Fatalf("got %v, %v", at, err)
	}
	epoch, err := codec.DateTime("recorded_at", &timestamppb.Timestamp{})
	if err != nil || !epoch.Equal(time.Unix(0, 0)) {
		t.Fatalf("epoch = %v, %v", epoch, err)
	}
	encoded, err := codec.Trip(trip.Trip{StartedAt: zero, LastPositionAt: &zero})
	if err != nil {
		t.Fatal(err)
	}
	if encoded.GetStatus() != tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED {
		t.Fatalf("unexpected status %s", encoded.GetStatus())
	}
	if encoded.GetStartedAt() == nil || !encoded.GetStartedAt().AsTime().IsZero() ||
		encoded.GetLastPositionAt() == nil || !encoded.GetLastPositionAt().AsTime().IsZero() || encoded.GetFinishedAt() != nil {
		t.Fatalf("unexpected timestamp presence: %v", encoded)
	}
	position, err := codec.Position(trip.Position{RecordedAt: zero})
	if err != nil {
		t.Fatal(err)
	}
	if position.GetRecordedAt() == nil || !position.GetRecordedAt().AsTime().IsZero() {
		t.Fatalf("recorded_at = %v", position.GetRecordedAt())
	}
	var missing *trip.ValidationError
	if _, err := codec.DateTime("recorded_at", nil); !errors.As(err, &missing) {
		t.Fatalf("missing timestamp returned %v", err)
	}
}
