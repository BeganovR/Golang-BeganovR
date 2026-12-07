package grpctransport_test

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	reflectionv1 "google.golang.org/grpc/reflection/grpc_reflection_v1"
	reflectionv1alpha "google.golang.org/grpc/reflection/grpc_reflection_v1alpha"
	"google.golang.org/grpc/status"

	"github.com/BeganovR/Golang-BeganovR/internal/domain/trip"
	tripv1 "github.com/BeganovR/Golang-BeganovR/internal/generated/trip/v1"
	grpctransport "github.com/BeganovR/Golang-BeganovR/internal/grpc"
)

func TestGracefulStopWithOpenControlStreams(t *testing.T) {
	deps, mocks := newServerDeps(t)
	shutdown := make(chan struct{})
	deps.ControlShutdown = shutdown
	deps.QueryTimeout = 5 * time.Second
	server, health, err := grpctransport.NewServer(deps)
	if err != nil {
		t.Fatal(err)
	}
	var listen net.ListenConfig
	listener, err := listen.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		if err := <-served; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("serve: %v", err)
		}
	})
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Errorf("close client: %v", err)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	watch, err := healthv1.NewHealthClient(conn).Watch(ctx, &healthv1.HealthCheckRequest{})
	if err != nil {
		t.Fatal(err)
	}
	initial, err := watch.Recv()
	if err != nil || initial.GetStatus() != healthv1.HealthCheckResponse_SERVING {
		t.Fatalf("initial health status = %v, %v", initial, err)
	}

	reflectionMethods := []string{
		reflectionv1.ServerReflection_ServerReflectionInfo_FullMethodName,
		reflectionv1alpha.ServerReflection_ServerReflectionInfo_FullMethodName,
	}
	reflectionStreams := make([]grpc.ClientStream, 0, len(reflectionMethods))
	for _, method := range reflectionMethods {
		stream, err := conn.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true, ClientStreams: true}, method)
		if err != nil {
			t.Fatal(err)
		}
		req := &reflectionv1.ServerReflectionRequest{MessageRequest: &reflectionv1.ServerReflectionRequest_ListServices{}}
		if err := stream.SendMsg(req); err != nil {
			t.Fatal(err)
		}
		var response reflectionv1.ServerReflectionResponse
		if err := stream.RecvMsg(&response); err != nil || len(response.GetListServicesResponse().GetService()) == 0 {
			t.Fatalf("%s list services = %v, %v", method, &response, err)
		}
		reflectionStreams = append(reflectionStreams, stream)
	}

	id := uuid.New()
	started, release := make(chan struct{}), make(chan struct{})
	mocks.get.EXPECT().Execute(gomock.Any(), id).DoAndReturn(func(ctx context.Context, _ uuid.UUID) (trip.Trip, error) {
		close(started)
		select {
		case <-release:
			return trip.Trip{ID: id}, nil
		case <-ctx.Done():
			return trip.Trip{}, ctx.Err()
		}
	})
	call := make(chan error, 1)
	go func() {
		_, err := tripv1.NewTripServiceClient(conn).GetTrip(ctx, &tripv1.GetTripRequest{TripId: id.String()})
		call <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	health.Shutdown()
	close(shutdown)
	stopped := make(chan struct{})
	go func() {
		server.GracefulStop()
		close(stopped)
	}()
	for _, stream := range reflectionStreams {
		if err := stream.RecvMsg(&reflectionv1.ServerReflectionResponse{}); status.Code(err) != codes.Unavailable {
			t.Errorf("reflection shutdown status = %v", err)
		}
	}
	for {
		if _, err := watch.Recv(); err != nil {
			if status.Code(err) != codes.Unavailable {
				t.Errorf("health watch shutdown status = %v", err)
			}
			break
		}
	}

	close(release)
	if err := <-call; err != nil {
		t.Fatalf("in-flight request: %v", err)
	}
	select {
	case <-stopped:
	case <-ctx.Done():
		t.Fatal("graceful stop waited on a control stream")
	}
}
