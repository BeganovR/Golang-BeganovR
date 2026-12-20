package grpctransport_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	reflectionv1 "google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/BeganovR/Golang-BeganovR/internal/domain/trip"
	tripv1 "github.com/BeganovR/Golang-BeganovR/internal/generated/trip/v1"
	grpctransport "github.com/BeganovR/Golang-BeganovR/internal/grpc"
	"github.com/BeganovR/Golang-BeganovR/internal/grpc/trip/watch"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type backend struct {
	create    *MockCreateUsecase
	get       *MockTripUsecase
	finish    *MockTripUsecase
	positions *MockPositionUsecase
}

func newServerDeps(t *testing.T) (grpctransport.Deps, backend) {
	t.Helper()
	ctrl := gomock.NewController(t)
	mock := backend{
		create: NewMockCreateUsecase(ctrl), get: NewMockTripUsecase(ctrl),
		finish: NewMockTripUsecase(ctrl), positions: NewMockPositionUsecase(ctrl),
	}
	return grpctransport.Deps{
		Create: mock.create, Get: mock.get, Finish: mock.finish, Positions: mock.positions,
		Watch: watch.New(), QueryTimeout: time.Second, Logger: slog.New(slog.DiscardHandler),
		Traces: tracenoop.NewTracerProvider(), Metrics: metricnoop.NewMeterProvider(),
	}, mock
}

func connect(t *testing.T, deps grpctransport.Deps) *grpc.ClientConn {
	t.Helper()
	server, _, err := grpctransport.NewServer(deps)
	if err != nil {
		t.Fatal(err)
	}
	listener := bufconn.Listen(1 << 20)
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	t.Cleanup(func() {
		deps.Watch.Close()
		server.Stop()
		if err := <-served; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("serve: %v", err)
		}
	})
	conn, err := grpc.NewClient("passthrough:///test",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStaticStreamWindowSize(64<<10),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Errorf("close client: %v", err)
		}
	})
	return conn
}

type tripFixture struct {
	input      trip.Trip
	saved      trip.Trip
	position   trip.Position
	create     *tripv1.CreateTripRequest
	add        *tripv1.AddPositionRequest
	savedProto *tripv1.Trip
	pointProto *tripv1.Position
}

func sampleTrip() tripFixture {
	input := trip.Trip{
		UserID: uuid.New(), DriverID: uuid.New(), Price: 500,
		StartPoint: trip.Point{Latitude: 58, Longitude: 32}, EndPoint: trip.Point{Latitude: 57, Longitude: 31},
	}
	start := &tripv1.Coordinates{Latitude: proto.Float64(58), Longitude: proto.Float64(32)}
	end := &tripv1.Coordinates{Latitude: proto.Float64(57), Longitude: proto.Float64(31)}
	saved := input
	saved.ID = uuid.New()
	saved.StartedAt = time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	saved.Status = trip.TripStatusActive
	p := trip.Position{TripID: saved.ID, Coordinates: input.StartPoint, RecordedAt: saved.StartedAt}
	return tripFixture{
		input:    input,
		saved:    saved,
		position: p,
		create: &tripv1.CreateTripRequest{
			UserId: input.UserID.String(), DriverId: input.DriverID.String(), StartPoint: start, EndPoint: end, Price: proto.Int64(input.Price),
		},
		add: &tripv1.AddPositionRequest{
			TripId: saved.ID.String(), Coordinates: start, RecordedAt: timestamppb.New(p.RecordedAt),
		},
		savedProto: &tripv1.Trip{
			Id: saved.ID.String(), UserId: input.UserID.String(), DriverId: input.DriverID.String(), StartPoint: start, EndPoint: end,
			Price: input.Price, Status: tripv1.TripStatus_TRIP_STATUS_ACTIVE, StartedAt: timestamppb.New(saved.StartedAt),
		},
		pointProto: &tripv1.Position{Id: 1, TripId: saved.ID.String(), Coordinates: start, RecordedAt: timestamppb.New(p.RecordedAt)},
	}
}

func checkProto(t *testing.T, want, got proto.Message, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(want, got) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestTripMethods(t *testing.T) {
	deps, mocks := newServerDeps(t)
	client := tripv1.NewTripServiceClient(connect(t, deps))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	fixture := sampleTrip()
	id := fixture.saved.ID

	mocks.create.EXPECT().Execute(gomock.Any(), nil, nil, fixture.input).Return(fixture.saved, false, nil)
	created, err := client.CreateTrip(ctx, fixture.create)
	checkProto(t, fixture.savedProto, created, err)

	mocks.get.EXPECT().Execute(gomock.Any(), id).Return(fixture.saved, nil)
	got, err := client.GetTrip(ctx, &tripv1.GetTripRequest{TripId: id.String()})
	checkProto(t, fixture.savedProto, got, err)

	saved := fixture.position
	saved.ID = 1
	mocks.positions.EXPECT().Save(gomock.Any(), fixture.position).Return(saved, nil)
	added, err := client.AddPosition(ctx, fixture.add)
	checkProto(t, fixture.pointProto, added, err)

	filter := trip.PositionFilter{From: &saved.RecordedAt, To: &saved.RecordedAt, Limit: 2}
	mocks.positions.EXPECT().List(gomock.Any(), id, filter).Return([]trip.Position{saved}, nil)
	listed, err := client.ListPositions(ctx, &tripv1.ListPositionsRequest{
		TripId: id.String(), From: fixture.add.GetRecordedAt(), To: fixture.add.GetRecordedAt(), Limit: 1,
	})
	checkProto(t, &tripv1.ListPositionsResponse{Positions: []*tripv1.Position{fixture.pointProto}}, listed, err)

	finished := fixture.saved
	at := fixture.saved.StartedAt.Add(time.Hour)
	if err := finished.Finish(at); err != nil {
		t.Fatal(err)
	}
	finished.LastPositionAt = &saved.RecordedAt
	wantFinished := proto.CloneOf(fixture.savedProto)
	wantFinished.Status = tripv1.TripStatus_TRIP_STATUS_COMPLETED
	wantFinished.FinishedAt = timestamppb.New(at)
	wantFinished.LastPositionAt = fixture.add.GetRecordedAt()
	mocks.finish.EXPECT().Execute(gomock.Any(), id).Return(finished, nil)
	completed, err := client.FinishTrip(ctx, &tripv1.FinishTripRequest{TripId: id.String()})
	checkProto(t, wantFinished, completed, err)
}

func TestEachRPCMapsUsecaseErrors(t *testing.T) {
	cases := []struct {
		code codes.Code
		err  error
	}{
		{codes.InvalidArgument, &trip.ValidationError{Field: "test", Message: "invalid field"}},
		{codes.NotFound, trip.ErrTripNotFound},
		{codes.FailedPrecondition, trip.ErrTripCompleted},
		{codes.AlreadyExists, trip.ErrDriverBusy},
		{codes.Internal, errors.New("private database error")},
	}
	for _, tt := range cases {
		t.Run(tt.code.String(), func(t *testing.T) {
			deps, mocks := newServerDeps(t)
			client := tripv1.NewTripServiceClient(connect(t, deps))
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			fixture := sampleTrip()
			id := fixture.saved.ID
			wrapped := fmt.Errorf("operation: %w", tt.err)
			mocks.create.EXPECT().Execute(gomock.Any(), nil, nil, fixture.input).Return(trip.Trip{}, false, wrapped)
			mocks.get.EXPECT().Execute(gomock.Any(), id).Return(trip.Trip{}, wrapped)
			mocks.finish.EXPECT().Execute(gomock.Any(), id).Return(trip.Trip{}, wrapped)
			mocks.positions.EXPECT().Save(gomock.Any(), fixture.position).Return(trip.Position{}, wrapped)
			mocks.positions.EXPECT().List(gomock.Any(), id, trip.PositionFilter{Limit: 101}).Return(nil, wrapped)

			_, createErr := client.CreateTrip(ctx, fixture.create)
			_, getErr := client.GetTrip(ctx, &tripv1.GetTripRequest{TripId: id.String()})
			_, finishErr := client.FinishTrip(ctx, &tripv1.FinishTripRequest{TripId: id.String()})
			_, addErr := client.AddPosition(ctx, fixture.add)
			_, listErr := client.ListPositions(ctx, &tripv1.ListPositionsRequest{TripId: id.String()})
			for method, err := range map[string]error{
				"CreateTrip": createErr, "GetTrip": getErr, "FinishTrip": finishErr,
				"AddPosition": addErr, "ListPositions": listErr,
			} {
				if got := status.Code(err); got != tt.code {
					t.Errorf("%s: got %v, want %v", method, err, tt.code)
				}
				if tt.code == codes.Internal && status.Convert(err).Message() != "internal server error" {
					t.Errorf("%s leaked internal error: %v", method, err)
				}
			}
		})
	}
}

func TestMalformedRequests(t *testing.T) {
	deps, mocks := newServerDeps(t)
	client := tripv1.NewTripServiceClient(connect(t, deps))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	fixture := sampleTrip()
	missingPrice := proto.CloneOf(fixture.create)
	missingPrice.Price = nil
	_, priceError := client.CreateTrip(ctx, missingPrice)
	emptyPoint := proto.CloneOf(fixture.create)
	emptyPoint.StartPoint = &tripv1.Coordinates{}
	_, emptyPointError := client.CreateTrip(ctx, emptyPoint)
	fixture.create.StartPoint = nil
	_, pointError := client.CreateTrip(ctx, fixture.create)
	_, idError := client.GetTrip(ctx, &tripv1.GetTripRequest{TripId: "bad uuid"})
	_, timestampMissing := client.AddPosition(ctx, &tripv1.AddPositionRequest{
		TripId: fixture.add.GetTripId(), Coordinates: fixture.add.GetCoordinates(),
	})
	fixture.add.RecordedAt.Nanos = -1
	_, timestampError := client.AddPosition(ctx, fixture.add)
	_, filterError := client.ListPositions(ctx, &tripv1.ListPositionsRequest{
		TripId: fixture.add.GetTripId(), From: timestamppb.New(time.Time{}.Add(time.Hour)), To: timestamppb.New(time.Time{}),
	})
	for _, err := range []error{priceError, emptyPointError, pointError, idError, timestampMissing, timestampError, filterError} {
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("got %v, want INVALID_ARGUMENT", err)
		}
	}

	fixture = sampleTrip()
	fixture.create.Price = proto.Int64(0)
	fixture.create.StartPoint = &tripv1.Coordinates{Latitude: proto.Float64(0), Longitude: proto.Float64(0)}
	fixture.input.Price, fixture.input.StartPoint = 0, trip.Point{}
	mocks.create.EXPECT().Execute(gomock.Any(), nil, nil, fixture.input).Return(fixture.saved, false, nil)
	if _, err := client.CreateTrip(ctx, fixture.create); err != nil {
		t.Fatalf("explicit zero values rejected: %v", err)
	}
}

func TestListPositionsPages(t *testing.T) {
	deps, mocks := newServerDeps(t)
	client := tripv1.NewTripServiceClient(connect(t, deps))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	fixture := sampleTrip()
	id := fixture.saved.ID
	first, second := fixture.position, fixture.position
	first.ID, second.ID = 1, 2
	mocks.positions.EXPECT().List(gomock.Any(), id, trip.PositionFilter{Limit: 2}).Return([]trip.Position{first, second}, nil)
	mocks.positions.EXPECT().List(gomock.Any(), id, trip.PositionFilter{Limit: 2, AfterPositionID: first.ID}).Return([]trip.Position{second}, nil)

	req := &tripv1.ListPositionsRequest{TripId: id.String(), Limit: 1}
	page, err := client.ListPositions(ctx, req)
	if err != nil || len(page.GetPositions()) != 1 || page.GetPositions()[0].GetId() != first.ID || page.GetNextAfterPositionId() != first.ID {
		t.Fatalf("first page = %v, %v", page, err)
	}
	req.AfterPositionId = page.GetNextAfterPositionId()
	page, err = client.ListPositions(ctx, req)
	if err != nil || len(page.GetPositions()) != 1 || page.GetPositions()[0].GetId() != second.ID || page.GetNextAfterPositionId() != 0 {
		t.Fatalf("last page = %v, %v", page, err)
	}
}

func TestHealthAndReflection(t *testing.T) {
	deps, _ := newServerDeps(t)
	conn := connect(t, deps)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	service := tripv1.TripService_ServiceDesc.ServiceName
	health, err := healthv1.NewHealthClient(conn).Check(ctx, &healthv1.HealthCheckRequest{Service: service})
	if err != nil || health.GetStatus() != healthv1.HealthCheckResponse_SERVING {
		t.Fatalf("health = %v, %v", health, err)
	}
	reflection, err := reflectionv1.NewServerReflectionClient(conn).ServerReflectionInfo(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := reflection.Send(&reflectionv1.ServerReflectionRequest{MessageRequest: &reflectionv1.ServerReflectionRequest_ListServices{}}); err != nil {
		t.Fatal(err)
	}
	response, err := reflection.Recv()
	if err != nil {
		t.Fatal(err)
	}
	for _, found := range response.GetListServicesResponse().GetService() {
		if found.GetName() == service {
			return
		}
	}
	t.Fatalf("reflection did not list %s", service)
}

func TestWatchPositions(t *testing.T) {
	deps, mocks := newServerDeps(t)
	client := tripv1.NewTripServiceClient(connect(t, deps))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	fixture := sampleTrip()
	id := fixture.saved.ID
	mocks.get.EXPECT().Execute(gomock.Any(), id).Return(fixture.saved, nil).Times(2)
	streams := make([]tripv1.TripService_WatchTripPositionsClient, 0, 2)
	for range 2 {
		stream, err := client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: id.String()})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := stream.Header(); err != nil {
			t.Fatal(err)
		}
		streams = append(streams, stream)
	}

	position := fixture.position
	position.ID = 1
	deps.Watch.Publish(position)
	deps.Watch.Finish(id)
	for _, stream := range streams {
		got, err := stream.Recv()
		checkProto(t, fixture.pointProto, got, err)
	}
	for _, stream := range streams {
		if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
			t.Fatalf("finished stream returned %v", err)
		}
	}
}

func TestWatchClosesOnCancelAndShutdown(t *testing.T) {
	deps, mocks := newServerDeps(t)
	client := tripv1.NewTripServiceClient(connect(t, deps))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	fixture := sampleTrip()
	id := fixture.saved.ID
	mocks.get.EXPECT().Execute(gomock.Any(), id).Return(fixture.saved, nil).Times(2)
	request := &tripv1.WatchTripPositionsRequest{TripId: id.String()}

	clientCtx, disconnect := context.WithCancel(ctx)
	defer disconnect()
	disconnected, err := client.WatchTripPositions(clientCtx, request)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := disconnected.Header(); err != nil {
		t.Fatal(err)
	}
	disconnect()
	if _, err := disconnected.Recv(); status.Code(err) != codes.Canceled {
		t.Fatalf("canceled stream returned %v", err)
	}

	shutdown, err := client.WatchTripPositions(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := shutdown.Header(); err != nil {
		t.Fatal(err)
	}
	deps.Watch.Close()
	if _, err := shutdown.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("shutdown returned %v", err)
	}
}

func TestWatchDisconnectsSlowClient(t *testing.T) {
	deps, mocks := newServerDeps(t)
	client := tripv1.NewTripServiceClient(connect(t, deps))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	fixture := sampleTrip()
	id := fixture.saved.ID
	mocks.get.EXPECT().Execute(gomock.Any(), id).Return(fixture.saved, nil)
	stream, err := client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: id.String()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Header(); err != nil {
		t.Fatal(err)
	}
	point := fixture.position
	for i := range 10_000 {
		point.ID = int64(i + 1)
		deps.Watch.Publish(point)
	}
	for {
		if _, err := stream.Recv(); err != nil {
			if status.Code(err) != codes.ResourceExhausted {
				t.Fatalf("slow stream returned %v", err)
			}
			return
		}
	}
}
