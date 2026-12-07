package watch

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/BeganovR/Golang-BeganovR/internal/domain/trip"
)

func TestPublishDisconnectsOnlySlowSubscriber(t *testing.T) {
	hub := New()
	t.Cleanup(hub.Close)
	id := uuid.New()
	slow, ok := hub.subscribe(id)
	if !ok {
		t.Fatal("subscribe slow client")
	}
	fast, ok := hub.subscribe(id)
	if !ok {
		t.Fatal("subscribe fast client")
	}

	for i := range queueSize + 1 {
		want := trip.Position{ID: int64(i + 1), TripID: id}
		hub.Publish(want)
		select {
		case got := <-fast.positions:
			if got != want {
				t.Fatalf("got %+v, want %+v", got, want)
			}
		default:
			t.Fatal("fast subscriber did not receive published position")
		}
	}
	select {
	case <-slow.done:
		if got := status.Code(slow.err); got != codes.ResourceExhausted {
			t.Fatalf("slow subscriber got %s", got)
		}
	default:
		t.Fatal("slow subscriber remains connected")
	}
	select {
	case <-fast.done:
		t.Fatal("fast subscriber was disconnected")
	default:
	}
}

func TestFinishBoundsBlockedSend(t *testing.T) {
	hub := New()
	t.Cleanup(hub.Close)
	id := uuid.New()
	sub, ok := hub.subscribe(id)
	if !ok {
		t.Fatal("subscribe")
	}
	hub.Finish(id)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := sub.wait(ctx, nil, 0); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("blocked stream returned %v", err)
	}
}
