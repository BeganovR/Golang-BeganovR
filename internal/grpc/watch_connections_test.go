package grpctransport_test

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	tripv1 "github.com/BeganovR/Golang-BeganovR/internal/generated/trip/v1"
	grpctransport "github.com/BeganovR/Golang-BeganovR/internal/grpc"
)

type blockedWatch struct {
	tripv1.UnimplementedTripServiceServer
	written  chan error
	started  chan struct{}
	release  chan struct{}
	overflow bool
}

func (s blockedWatch) WatchTripPositions(_ *tripv1.WatchTripPositionsRequest, stream tripv1.TripService_WatchTripPositionsServer) error {
	err := stream.Send(&tripv1.Position{TripId: strings.Repeat("a", 128*1024)})
	s.written <- err
	if err == nil && s.overflow {
		select {
		case <-s.release:
		case <-stream.Context().Done():
			return stream.Context().Err()
		}
		return status.Error(codes.ResourceExhausted, "position stream buffer is full")
	}
	return err
}

func (s blockedWatch) GetTrip(ctx context.Context, _ *tripv1.GetTripRequest) (*tripv1.Trip, error) {
	close(s.started)
	select {
	case <-s.release:
		return &tripv1.Trip{}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestGracefulStopWithBlockedWatchTransport(t *testing.T) {
	testBlockedWatchTransport(t, false)
}

func TestOverflowPreservesOtherRPCs(t *testing.T) {
	testBlockedWatchTransport(t, true)
}

func testBlockedWatchTransport(t *testing.T, overflow bool) {
	t.Helper()
	conns := &grpctransport.WatchConnections{}
	server := grpc.NewServer(grpc.StatsHandler(conns))
	written := make(chan error, 1)
	started, release := make(chan struct{}), make(chan struct{})
	tripv1.RegisterTripServiceServer(server, blockedWatch{written: written, started: started, release: release, overflow: overflow})
	var listen net.ListenConfig
	listener, err := listen.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan error, 1)
	go func() { served <- server.Serve(conns.Wrap(listener)) }()
	t.Cleanup(func() {
		server.Stop()
		if err := <-served; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("serve: %v", err)
		}
	})
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStaticStreamWindowSize(64*1024))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	client := tripv1.NewTripServiceClient(conn)
	stream, err := client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-written:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if overflow {
		if _, err := stream.Header(); err != nil {
			t.Fatal(err)
		}
		unary := make(chan error, 1)
		go func() {
			_, err := client.GetTrip(ctx, &tripv1.GetTripRequest{})
			unary <- err
		}()
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		close(release)
		for {
			_, err := stream.Recv()
			if err != nil {
				if status.Code(err) != codes.ResourceExhausted {
					t.Fatalf("watch: %v", err)
				}
				break
			}
		}
		if err := <-unary; err != nil {
			t.Fatalf("in-flight unary RPC: %v", err)
		}
		return
	}
	unary := make(chan error, 1)
	go func() {
		_, err := client.GetTrip(ctx, &tripv1.GetTripRequest{})
		unary <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	stopped := make(chan struct{})
	go func() {
		server.GracefulStop()
		close(stopped)
	}()
	conns.CloseIdle()
	close(release)
	if err := <-unary; err != nil {
		t.Fatalf("in-flight unary RPC: %v", err)
	}
	select {
	case <-stopped:
		t.Fatal("expected gRPC to wait on buffered stream data")
	case <-time.After(20 * time.Millisecond):
	}
	conns.CloseIdle()
	select {
	case <-stopped:
	case <-ctx.Done():
		t.Fatal("graceful stop waited on a blocked watch transport")
	}
}
