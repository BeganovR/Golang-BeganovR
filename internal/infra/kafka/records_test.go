package kafka

import (
	"bytes"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/BeganovR/Golang-BeganovR/internal/consumer/tripcommands"
	"github.com/BeganovR/Golang-BeganovR/internal/domain/trip"
)

const invalidCommandReason = "invalid_command"

func TestCompletedRecord(t *testing.T) {
	now := time.Date(2026, 8, 24, 15, 0, 0, 0, time.FixedZone("MSK", 3*3600))
	finished := now.Add(-time.Minute)
	input := trip.Trip{
		ID: uuid.New(), UserID: uuid.New(), DriverID: uuid.New(), Price: 1450,
		StartedAt: now.Add(-time.Hour), FinishedAt: &finished,
	}
	record, err := completedRecord("trip.events.v1", input, now)
	if err != nil {
		t.Fatal(err)
	}
	if record.Topic != "trip.events.v1" || string(record.Key) != input.ID.String() {
		t.Fatalf("wrong topic or key: %s %s", record.Topic, record.Key)
	}
	var event completedEvent
	if err := json.Unmarshal(record.Value, &event); err != nil {
		t.Fatal(err)
	}
	if event.EventID == uuid.Nil {
		t.Fatal("event_id is empty")
	}
	want := completedEvent{
		EventID: event.EventID, EventType: "trip.completed", TripID: input.ID, UserID: input.UserID,
		DriverID: input.DriverID, Price: input.Price, StartedAt: input.StartedAt.UTC(),
		FinishedAt: finished.UTC(), OccurredAt: now.UTC(),
	}
	if event != want {
		t.Fatalf("decoded event = %+v, want %+v", event, want)
	}
	eventHeaders := headers(record.Headers)
	expected := map[string]string{
		"event_type": "trip.completed", "event_id": event.EventID.String(), "content-type": "application/json",
	}
	if len(eventHeaders) != len(expected) {
		t.Fatalf("headers = %v", eventHeaders.Keys())
	}
	for name, value := range expected {
		if got := eventHeaders.Get(name); got != value {
			t.Errorf("%s = %q, want %q", name, got, value)
		}
	}
}

func TestDLQRecord(t *testing.T) {
	now := time.Date(2026, 8, 24, 12, 0, 0, 0, time.UTC)
	input := &kgo.Record{
		Topic: "trip.commands.v1", Partition: 2, Offset: 18,
		Key: []byte("key"), Value: []byte{0xff, 0, 'a'},
		Headers: []kgo.RecordHeader{{Key: "test", Value: []byte("kept")}, {Key: "dlq.reason", Value: []byte("forged")}},
	}
	record := dlqRecord("trip.commands.v1.dlq", input, tripcommands.ErrInvalidCommand, now)
	if record.Topic != "trip.commands.v1.dlq" || !bytes.Equal(record.Key, input.Key) || !bytes.Equal(record.Value, input.Value) {
		t.Fatalf("DLQ record did not copy original key/value: %+v", record)
	}
	recordHeaders := headers(record.Headers)
	expected := map[string]string{
		"test": "kept", "dlq.reason": invalidCommandReason, "dlq.error": "invalid create trip command",
		"dlq.original_topic": "trip.commands.v1", "dlq.original_partition": "2",
		"dlq.original_offset": "18", "dlq.occurred_at": "2026-08-24T12:00:00Z",
	}
	if len(recordHeaders) != len(expected) {
		t.Fatalf("headers = %v", recordHeaders.Keys())
	}
	for name, value := range expected {
		if got := recordHeaders.Get(name); got != value {
			t.Errorf("%s = %q, want %q", name, got, value)
		}
	}
}

func TestDLQReasons(t *testing.T) {
	tests := []struct {
		cause error
		want  string
	}{
		{tripcommands.ErrInvalidCommand, invalidCommandReason},
		{&trip.ValidationError{Field: "price", Message: "must be non-negative"}, invalidCommandReason},
		{trip.ErrDriverBusy, "driver_busy"},
		{errors.New("connection failed"), "processing_failed"},
	}
	for _, tt := range tests {
		if got := dlqReason(tt.cause); got != tt.want {
			t.Errorf("reason %s = %s, want %s", tt.cause, got, tt.want)
		}
	}
}
