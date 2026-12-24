package engine

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	contentapi "github.com/containerd/containerd/api/services/content/v1"
	controlapi "github.com/moby/buildkit/api/services/control"
	types "github.com/moby/buildkit/api/types"
	exptypes "github.com/moby/buildkit/exporter/containerimage/exptypes"
	gwapi "github.com/moby/buildkit/frontend/gateway/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
)

type fakeBuildKitControl struct {
	controlapi.UnimplementedControlServer

	mu          sync.Mutex
	solve       *controlapi.SolveRequest
	session     []byte
	omitConfig  bool
	sessionMeta metadata.MD
	sessionDial func(grpc.BidiStreamingServer[controlapi.BytesMessage, controlapi.BytesMessage]) error
	workerLabel string
}

func (f *fakeBuildKitControl) Info(context.Context, *controlapi.InfoRequest) (*controlapi.InfoResponse, error) {
	return &controlapi.InfoResponse{}, nil
}

func (f *fakeBuildKitControl) Solve(_ context.Context, req *controlapi.SolveRequest) (*controlapi.SolveResponse, error) {
	f.mu.Lock()
	f.solve = proto.Clone(req).(*controlapi.SolveRequest)
	omitConfig := f.omitConfig
	f.mu.Unlock()
	response := map[string]string{
		exptypes.ExporterImageDigestKey:       "sha256:" + strings.Repeat("a", 64),
		exptypes.ExporterImageConfigDigestKey: "sha256:" + strings.Repeat("b", 64),
	}
	if !omitConfig {
		response[exptypes.ExporterImageConfigKey] = `{"architecture":"amd64","os":"linux","created":"2024-01-01T00:00:00Z","config":{"Cmd":["/app"],"Labels":{"org.example":"1"}}}`
	}
	return &controlapi.SolveResponse{ExporterResponse: response}, nil
}

func (f *fakeBuildKitControl) Session(stream grpc.BidiStreamingServer[controlapi.BytesMessage, controlapi.BytesMessage]) error {
	f.mu.Lock()
	dial := f.sessionDial
	f.sessionMeta, _ = metadata.FromIncomingContext(stream.Context())
	f.mu.Unlock()
	if dial != nil {
		return dial(stream)
	}
	for {
		if true {
			message, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				return nil
			}
			if err != nil {
				return err
			}
			f.mu.Lock()
			f.session = append(f.session, message.Data...)
			f.mu.Unlock()
			if err := stream.Send(&controlapi.BytesMessage{Data: message.Data}); err != nil {
				return err
			}
		}
	}
}

func (f *fakeBuildKitControl) ListWorkers(context.Context, *controlapi.ListWorkersRequest) (*controlapi.ListWorkersResponse, error) {
	labels := map[string]string{}
	if f.workerLabel != "" {
		labels["org.mobyproject.buildkit.worker.snapshotter"] = f.workerLabel
	}
	return &controlapi.ListWorkersResponse{Record: []*types.WorkerRecord{{ID: "worker-one", Labels: labels}}}, nil
}

func (f *fakeBuildKitControl) DiskUsage(context.Context, *controlapi.DiskUsageRequest) (*controlapi.DiskUsageResponse, error) {
	return &controlapi.DiskUsageResponse{}, nil
}

func (f *fakeBuildKitControl) Status(_ *controlapi.StatusRequest, stream grpc.ServerStreamingServer[controlapi.StatusResponse]) error {
	if err := stream.Send(&controlapi.StatusResponse{}); err != nil {
		return err
	}
	return stream.Send(&controlapi.StatusResponse{})
}

func (f *fakeBuildKitControl) Prune(_ *controlapi.PruneRequest, stream grpc.ServerStreamingServer[controlapi.UsageRecord]) error {
	for _, id := range []string{"one", "two"} {
		if err := stream.Send(&controlapi.UsageRecord{ID: id}); err != nil {
			return err
		}
	}
	return nil
}

type fakeUnknownServer interface{}

type fakeUnknownService struct{}

func (s *fakeUnknownService) Ping(context.Context, *emptypb.Empty) (*emptypb.Empty, error) {
	return &emptypb.Empty{}, nil
}

func (s *fakeUnknownService) Fail(ctx context.Context, _ *emptypb.Empty) (*emptypb.Empty, error) {
	_ = grpc.SetTrailer(ctx, metadata.Pairs("x-backend-trailer", "denied-by-backend"))
	return nil, status.Error(codes.PermissionDenied, "backend denied this method")
}

func (s *fakeUnknownService) Chat(stream grpc.BidiStreamingServer[emptypb.Empty, emptypb.Empty]) error {
	for {
		if _, err := stream.Recv(); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		if err := stream.Send(&emptypb.Empty{}); err != nil {
			return err
		}
	}
}

func (s *fakeUnknownService) EndEarly(stream grpc.BidiStreamingServer[emptypb.Empty, emptypb.Empty]) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	return stream.Send(&emptypb.Empty{})
}

var fakeUnknownServiceDesc = grpc.ServiceDesc{
	ServiceName: "test.unknown.v1",
	HandlerType: (*fakeUnknownServer)(nil),
	Methods: []grpc.MethodDesc{
		{MethodName: "Ping", Handler: func(_ any, ctx context.Context, decode func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
			var request emptypb.Empty
			if err := decode(&request); err != nil {
				return nil, err
			}
			return (&fakeUnknownService{}).Ping(ctx, &request)
		}},
		{MethodName: "Fail", Handler: func(_ any, ctx context.Context, decode func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
			var request emptypb.Empty
			if err := decode(&request); err != nil {
				return nil, err
			}
			return (&fakeUnknownService{}).Fail(ctx, &request)
		}},
	},
	Streams: []grpc.StreamDesc{
		{StreamName: "Chat", Handler: func(_ any, stream grpc.ServerStream) error {
			return (&fakeUnknownService{}).Chat(&emptyServerStream{ServerStream: stream})
		}, ServerStreams: true, ClientStreams: true},
		{StreamName: "EndEarly", Handler: func(_ any, stream grpc.ServerStream) error {
			return (&fakeUnknownService{}).EndEarly(&emptyServerStream{ServerStream: stream})
		}, ServerStreams: true, ClientStreams: true},
	},
	Metadata: "test.unknown.v1",
}

// emptyServerStream adapts a raw grpc.ServerStream to the generic bidi stream
// type used by the fake service handlers.
type emptyServerStream struct {
	grpc.ServerStream
}

func (s *emptyServerStream) Send(message *emptypb.Empty) error {
	return s.ServerStream.SendMsg(message)
}
func (s *emptyServerStream) Recv() (*emptypb.Empty, error) {
	message := &emptypb.Empty{}
	if err := s.ServerStream.RecvMsg(message); err != nil {
		return nil, err
	}
	return message, nil
}

type fakeBuildKitContent struct {
	contentapi.UnimplementedContentServer
}

func (c *fakeBuildKitContent) Info(context.Context, *contentapi.InfoRequest) (*contentapi.InfoResponse, error) {
	return &contentapi.InfoResponse{Info: &contentapi.Info{Digest: "sha256:" + strings.Repeat("d", 64), Size: 15}}, nil
}

func (c *fakeBuildKitContent) Read(_ *contentapi.ReadContentRequest, stream contentapi.Content_ReadServer) error {
	return stream.Send(&contentapi.ReadContentResponse{Data: []byte("provenance-blob")})
}

type fakeBuildKitGateway struct {
	gwapi.UnimplementedLLBBridgeServer

	mu      sync.Mutex
	pings   int
	resolve *gwapi.ResolveImageConfigRequest
}

func (g *fakeBuildKitGateway) ResolveImageConfig(_ context.Context, req *gwapi.ResolveImageConfigRequest) (*gwapi.ResolveImageConfigResponse, error) {
	g.mu.Lock()
	g.resolve = proto.Clone(req).(*gwapi.ResolveImageConfigRequest)
	g.mu.Unlock()
	return &gwapi.ResolveImageConfigResponse{
		Digest: "sha256:" + strings.Repeat("c", 64),
		Config: []byte(`{"architecture":"amd64","os":"linux"}`),
		Ref:    req.Ref,
	}, nil
}

func (g *fakeBuildKitGateway) Ping(context.Context, *gwapi.PingRequest) (*gwapi.PongResponse, error) {
	g.mu.Lock()
	g.pings++
	g.mu.Unlock()
	return &gwapi.PongResponse{}, nil
}

func startFakeBuildKit(t *testing.T) (*fakeBuildKitControl, *fakeBuildKitGateway, string) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	control := &fakeBuildKitControl{}
	gateway := &fakeBuildKitGateway{}
	server := grpc.NewServer()
	controlapi.RegisterControlServer(server, control)
	gwapi.RegisterLLBBridgeServer(server, gateway)
	contentapi.RegisterContentServer(server, &fakeBuildKitContent{})
	server.RegisterService(&fakeUnknownServiceDesc, &fakeUnknownService{})
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	return control, gateway, listener.Addr().String()
}

type readerConn struct {
	net.Conn
	reader *bufio.Reader
}

func (c *readerConn) Read(payload []byte) (int, error) {
	return c.reader.Read(payload)
}

func upgradeDialer(t *testing.T, address, path string, headers map[string]string) func(context.Context, string) (net.Conn, error) {
	t.Helper()
	return func(ctx context.Context, _ string) (net.Conn, error) {
		connection, err := (&net.Dialer{}).DialContext(ctx, "tcp", address)
		if err != nil {
			return nil, err
		}
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+address+path, nil)
		if err != nil {
			_ = connection.Close()
			return nil, err
		}
		request.Header.Set("Connection", "Upgrade")
		request.Header.Set("Upgrade", "h2c")
		for key, value := range headers {
			request.Header.Set(key, value)
		}
		if err := request.Write(connection); err != nil {
			_ = connection.Close()
			return nil, err
		}
		reader := bufio.NewReader(connection)
		response, err := http.ReadResponse(reader, request)
		if err != nil {
			_ = connection.Close()
			return nil, err
		}
		if response.StatusCode != http.StatusSwitchingProtocols {
			_ = response.Body.Close()
			_ = connection.Close()
			return nil, fmt.Errorf("upgrade returned %d", response.StatusCode)
		}
		if reader.Buffered() > 0 {
			return &readerConn{Conn: connection, reader: reader}, nil
		}
		return connection, nil
	}
}

type buildObservation struct {
	tags           []string
	manifestDigest string
	configDigest   string
	config         []byte
}

func TestBuildKitGatewayResolvesLocallyKnownImageToRegistryDigest(t *testing.T) {
	backend, gateway, backendAddress := startFakeBuildKit(t)
	_ = backend
	proxy, err := NewBuildKitProxy(context.Background(), BuildKitOptions{
		Endpoint:          "h2c://" + backendAddress,
		BuildRepository:   "127.0.0.1:5000/dink",
		RuntimeRepository: "127.0.0.1:5000/runtime",
		OnBuild:           func(context.Context, []string, string, string, []byte) error { return nil },
		ResolveLocalImage: func(_ context.Context, ref string) (string, bool) {
			if ref == "base-service:latest" {
				return "127.0.0.1:5000/runtime/base-service@sha256:" + strings.Repeat("e", 64), true
			}
			return "", false
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()
	mux := http.NewServeMux()
	mux.HandleFunc("POST /grpc", func(w http.ResponseWriter, r *http.Request) {
		if err := proxy.ServeGRPC(w, r); err != nil {
			http.Error(w, err.Error(), statusOf(err))
		}
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	address := strings.TrimPrefix(server.URL, "http://")
	connection, err := grpc.NewClient("passthrough:///dink-buildkit-gateway",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(upgradeDialer(t, address, "/grpc", nil)))
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	client := gwapi.NewLLBBridgeClient(connection)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	response, err := client.ResolveImageConfig(ctx, &gwapi.ResolveImageConfigRequest{Ref: "base-service:latest"})
	if err != nil {
		t.Fatalf("ResolveImageConfig: %v", err)
	}
	if response.Digest == "" || len(response.Config) == 0 {
		t.Fatalf("empty gateway response: %+v", response)
	}
	gateway.mu.Lock()
	resolved := gateway.resolve
	gateway.mu.Unlock()
	if resolved == nil || resolved.Ref != "127.0.0.1:5000/runtime/base-service@sha256:"+strings.Repeat("e", 64) {
		t.Fatalf("local image was not rewritten for the builder: %+v", resolved)
	}
}

func TestBuildKitGRPCDispatchControlUnknownAndTrailers(t *testing.T) {
	backend, _, backendAddress := startFakeBuildKit(t)
	backend.workerLabel = "overlayfs"
	var verified atomic.Bool
	proxy, err := NewBuildKitProxy(context.Background(), BuildKitOptions{
		Endpoint:          "h2c://" + backendAddress,
		BuildRepository:   "127.0.0.1:5000/dink",
		RuntimeRepository: "127.0.0.1:5000/runtime",
		OnBuild:           func(context.Context, []string, string, string, []byte) error { return nil },
		BackendVerified:   func(context.Context) bool { return verified.Load() },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()
	mux := http.NewServeMux()
	mux.HandleFunc("POST /grpc", func(w http.ResponseWriter, r *http.Request) {
		if err := proxy.ServeGRPC(w, r); err != nil {
			http.Error(w, err.Error(), statusOf(err))
		}
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	address := strings.TrimPrefix(server.URL, "http://")
	connection, err := grpc.NewClient("passthrough:///dink-buildkit-dispatch",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(upgradeDialer(t, address, "/grpc", nil)))
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	client := controlapi.NewControlClient(connection)

	if _, err := client.Info(ctx, &controlapi.InfoRequest{}); err != nil {
		t.Fatalf("Info: %v", err)
	}
	workers, err := client.ListWorkers(ctx, &controlapi.ListWorkersRequest{})
	if err != nil {
		t.Fatalf("ListWorkers: %v", err)
	}
	if len(workers.Record) != 1 {
		t.Fatalf("ListWorkers returned %d records", len(workers.Record))
	}
	if _, ok := workers.Record[0].Labels["org.mobyproject.buildkit.worker.snapshotter"]; ok {
		t.Fatal("unverified backend exposed the Moby snapshotter label")
	}
	verified.Store(true)
	workers, err = client.ListWorkers(ctx, &controlapi.ListWorkersRequest{})
	if err != nil {
		t.Fatalf("ListWorkers after verification: %v", err)
	}
	if workers.Record[0].Labels["org.mobyproject.buildkit.worker.snapshotter"] != "overlayfs" {
		t.Fatalf("verified backend labels = %#v", workers.Record[0].Labels)
	}
	if _, err := client.DiskUsage(ctx, &controlapi.DiskUsageRequest{}); err != nil {
		t.Fatalf("DiskUsage: %v", err)
	}
	statusStream, err := client.Status(ctx, &controlapi.StatusRequest{})
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	statusCount := 0
	for {
		if _, err := statusStream.Recv(); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatalf("Status recv: %v", err)
		}
		statusCount++
	}
	if statusCount != 2 {
		t.Fatalf("Status returned %d messages, want 2", statusCount)
	}
	pruneStream, err := client.Prune(ctx, &controlapi.PruneRequest{})
	if err != nil {
		t.Fatalf("Prune: %v", err)
	}
	pruned := 0
	for {
		if _, err := pruneStream.Recv(); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatalf("Prune recv: %v", err)
		}
		pruned++
	}
	if pruned != 2 {
		t.Fatalf("Prune returned %d records, want 2", pruned)
	}

	session, err := client.Session(ctx)
	if err != nil {
		t.Fatalf("Session: %v", err)
	}
	if err := session.Send(&controlapi.BytesMessage{Data: []byte("session-bytes")}); err != nil {
		t.Fatalf("Session send: %v", err)
	}
	echo, err := session.Recv()
	if err != nil || string(echo.Data) != "session-bytes" {
		t.Fatalf("Session echo = %q, %v", echo.GetData(), err)
	}
	if err := session.CloseSend(); err != nil {
		t.Fatal(err)
	}
	if _, err := session.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("Session did not end after CloseSend: %v", err)
	}

	if err := connection.Invoke(ctx, "/test.unknown.v1/Ping", &emptypb.Empty{}, &emptypb.Empty{}); err != nil {
		t.Fatalf("unknown unary: %v", err)
	}
	var trailer metadata.MD
	err = connection.Invoke(ctx, "/test.unknown.v1/Fail", &emptypb.Empty{}, &emptypb.Empty{}, grpc.Trailer(&trailer))
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("unknown failing unary code = %v, want PermissionDenied (err=%v)", status.Code(err), err)
	}
	if values := trailer.Get("x-backend-trailer"); len(values) != 1 || values[0] != "denied-by-backend" {
		t.Fatalf("backend trailer was not preserved: %v", trailer)
	}

	chat, err := connection.NewStream(ctx, &grpc.StreamDesc{StreamName: "Chat", ServerStreams: true, ClientStreams: true}, "/test.unknown.v1/Chat")
	if err != nil {
		t.Fatalf("unknown bidi open: %v", err)
	}
	if err := chat.SendMsg(&emptypb.Empty{}); err != nil {
		t.Fatalf("unknown bidi send: %v", err)
	}
	if err := chat.RecvMsg(&emptypb.Empty{}); err != nil {
		t.Fatalf("unknown bidi recv: %v", err)
	}
	if err := chat.CloseSend(); err != nil {
		t.Fatal(err)
	}
	if err := chat.RecvMsg(&emptypb.Empty{}); !errors.Is(err, io.EOF) {
		t.Fatalf("unknown bidi did not end: %v", err)
	}

	earlyCtx, earlyCancel := context.WithTimeout(ctx, 3*time.Second)
	defer earlyCancel()
	early, err := connection.NewStream(earlyCtx, &grpc.StreamDesc{StreamName: "EndEarly", ServerStreams: true, ClientStreams: true}, "/test.unknown.v1/EndEarly")
	if err != nil {
		t.Fatalf("EndEarly open: %v", err)
	}
	if err := early.SendMsg(&emptypb.Empty{}); err != nil {
		t.Fatalf("EndEarly send: %v", err)
	}
	if err := early.RecvMsg(&emptypb.Empty{}); err != nil {
		t.Fatalf("EndEarly recv: %v", err)
	}
	if err := early.RecvMsg(&emptypb.Empty{}); !errors.Is(err, io.EOF) {
		t.Fatalf("streaming dispatch did not finish when the backend ended before the client half-closed: %v", err)
	}
}

func TestBuildKitUpgradeRejectsPlainHTTP(t *testing.T) {
	proxy := &BuildKitProxy{}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /grpc", func(w http.ResponseWriter, r *http.Request) {
		if err := proxy.ServeGRPC(w, r); err != nil {
			http.Error(w, err.Error(), statusOf(err))
		}
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	response, err := http.Post(server.URL+"/grpc", "application/grpc", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusBadRequest {
		t.Fatalf("plain HTTP /grpc returned %d, want 400", response.StatusCode)
	}
	request, err := http.NewRequest(http.MethodGet, server.URL+"/grpc", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Connection", "Upgrade")
	request.Header.Set("Upgrade", "h2c")
	response, err = http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("GET /grpc returned %d, want 405 from method routing", response.StatusCode)
	}
}

func TestBuildKitGRPCUpgradeForwardsAndTranslatesMobyExporter(t *testing.T) {
	backend, _, backendAddress := startFakeBuildKit(t)
	observations := make(chan buildObservation, 1)
	proxy, err := NewBuildKitProxy(context.Background(), BuildKitOptions{
		Endpoint:          "h2c://" + backendAddress,
		BuildRepository:   "127.0.0.1:5000/dink",
		RuntimeRepository: "127.0.0.1:5001/dink",
		OnBuild: func(_ context.Context, tags []string, manifestDigest, configDigest string, config []byte) error {
			observations <- buildObservation{tags: tags, manifestDigest: manifestDigest, configDigest: configDigest, config: config}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()

	mux := http.NewServeMux()
	mux.HandleFunc("POST /grpc", func(w http.ResponseWriter, r *http.Request) {
		if err := proxy.ServeGRPC(w, r); err != nil {
			code := statusOf(err)
			if code == 0 {
				code = 500
			}
			http.Error(w, err.Error(), code)
		}
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	address := strings.TrimPrefix(server.URL, "http://")

	connection, err := grpc.NewClient("passthrough:///dink-buildkit",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(upgradeDialer(t, address, "/grpc", nil)))
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	client := controlapi.NewControlClient(connection)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := client.Info(ctx, &controlapi.InfoRequest{}); err != nil {
		t.Fatalf("Info through upgrade: %v", err)
	}
	response, err := client.Solve(ctx, &controlapi.SolveRequest{
		Session:  "session-one",
		Frontend: "dockerfile.v0",
		Exporters: []*controlapi.Exporter{{
			Type:  "moby",
			Attrs: map[string]string{"name": "example/app:latest", "push": "false"},
		}},
	})
	if err != nil {
		t.Fatalf("Solve through upgrade: %v", err)
	}
	backend.mu.Lock()
	captured := backend.solve
	backend.mu.Unlock()
	if captured == nil || len(captured.Exporters) != 1 {
		t.Fatalf("backend did not receive one translated exporter: %+v", captured)
	}
	exporter := captured.Exporters[0]
	if exporter.Type != "image" {
		t.Fatalf("exporter type = %q, want image", exporter.Type)
	}
	if !strings.HasPrefix(exporter.Attrs["name"], "127.0.0.1:5000/dink:dinkbuild-") {
		t.Fatalf("exporter name = %q, want a unique scoped build tag", exporter.Attrs["name"])
	}
	if exporter.Attrs["push"] != "true" || exporter.Attrs["oci-mediatypes"] != "true" {
		t.Fatalf("exporter was not converted to a scoped OCI push: %+v", exporter.Attrs)
	}
	if _, exists := exporter.Attrs["push-by-digest"]; exists {
		t.Fatalf("push-by-digest must not be used, it omits the required tag: %+v", exporter.Attrs)
	}
	if response.ExporterResponse[exptypes.ExporterImageDigestKey] == "" {
		t.Fatalf("response digest missing: %+v", response.ExporterResponse)
	}
	observation := <-observations
	if len(observation.tags) != 1 || observation.tags[0] != "docker.io/example/app:latest" {
		t.Fatalf("registered tags = %v", observation.tags)
	}
	if observation.manifestDigest != "sha256:"+strings.Repeat("a", 64) {
		t.Fatalf("manifest digest = %q", observation.manifestDigest)
	}
	if observation.configDigest != "sha256:"+strings.Repeat("b", 64) {
		t.Fatalf("config digest = %q", observation.configDigest)
	}
	if !strings.Contains(string(observation.config), `"Cmd":["/app"]`) {
		t.Fatalf("config was not forwarded: %s", observation.config)
	}
}

type infoMarkerServer struct {
	controlapi.UnimplementedControlServer
}

func (s *infoMarkerServer) Info(context.Context, *controlapi.InfoRequest) (*controlapi.InfoResponse, error) {
	return &controlapi.InfoResponse{BuildkitVersion: &types.BuildkitVersion{Version: "session-tunnel-ok"}}, nil
}

// serverStreamConn adapts a server-side bidi Control.Session stream to
// net.Conn, mirroring BuildKit's own grpchijack.streamToConn. It lets the test
// act like buildkitd: accept the tunnel and speak gRPC over it.
type serverStreamConn struct {
	stream  grpc.BidiStreamingServer[controlapi.BytesMessage, controlapi.BytesMessage]
	pending []byte
}

func (c *serverStreamConn) Read(payload []byte) (int, error) {
	if len(c.pending) > 0 {
		n := copy(payload, c.pending)
		c.pending = c.pending[n:]
		return n, nil
	}
	message, err := c.stream.Recv()
	if err != nil {
		return 0, err
	}
	n := copy(payload, message.Data)
	if n < len(message.Data) {
		c.pending = append([]byte{}, message.Data[n:]...)
	}
	return n, nil
}

func (c *serverStreamConn) Write(payload []byte) (int, error) {
	if err := c.stream.Send(&controlapi.BytesMessage{Data: payload}); err != nil {
		return 0, err
	}
	return len(payload), nil
}

func (c *serverStreamConn) Close() error                     { return nil }
func (c *serverStreamConn) LocalAddr() net.Addr              { return dummyAddr("session") }
func (c *serverStreamConn) RemoteAddr() net.Addr             { return dummyAddr("session") }
func (c *serverStreamConn) SetDeadline(time.Time) error      { return nil }
func (c *serverStreamConn) SetReadDeadline(time.Time) error  { return nil }
func (c *serverStreamConn) SetWriteDeadline(time.Time) error { return nil }

type dummyAddr string

func (a dummyAddr) Network() string { return string(a) }
func (a dummyAddr) String() string  { return string(a) }

func TestBuildKitSessionUpgradeForwardsBytes(t *testing.T) {
	backend, _, backendAddress := startFakeBuildKit(t)
	sessionResult := make(chan error, 1)
	backend.sessionDial = func(stream grpc.BidiStreamingServer[controlapi.BytesMessage, controlapi.BytesMessage]) error {
		err := func() error {
			conn := &serverStreamConn{stream: stream}
			client, err := grpc.NewClient("passthrough:///session-tunnel",
				grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return conn, nil }))
			if err != nil {
				return err
			}
			// Production grpchijack conns close their stream; this test
			// adapter cannot, so closing the ClientConn here would block on
			// the reader goroutine. The fake server is torn down with the test.
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			response, err := controlapi.NewControlClient(client).Info(ctx, &controlapi.InfoRequest{})
			if err != nil {
				return err
			}
			if response.BuildkitVersion == nil || response.BuildkitVersion.Version != "session-tunnel-ok" {
				return fmt.Errorf("tunneled Info response = %v", response.BuildkitVersion)
			}
			return nil
		}()
		sessionResult <- err
		return err
	}

	proxy, err := NewBuildKitProxy(context.Background(), BuildKitOptions{
		Endpoint:          "h2c://" + backendAddress,
		BuildRepository:   "127.0.0.1:5000/dink",
		RuntimeRepository: "127.0.0.1:5001/dink",
		OnBuild:           func(context.Context, []string, string, string, []byte) error { return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()
	mux := http.NewServeMux()
	mux.HandleFunc("POST /session", func(w http.ResponseWriter, r *http.Request) {
		if err := proxy.ServeSession(w, r); err != nil {
			http.Error(w, err.Error(), 500)
		}
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	address := strings.TrimPrefix(server.URL, "http://")

	dial := upgradeDialer(t, address, "/session", map[string]string{"X-Docker-Expose-Session-Uuid": "session-test"})
	conn, err := dial(context.Background(), address)
	if err != nil {
		t.Fatalf("session upgrade: %v", err)
	}
	// buildx serves a gRPC session manager on its side of the tunnel;
	// the backend dials into it. Model that with a real gRPC server.
	grpcServer := grpc.NewServer()
	controlapi.RegisterControlServer(grpcServer, &infoMarkerServer{})
	go func() { _ = grpcServer.Serve(newSingleConnListener(conn)) }()
	defer grpcServer.Stop()

	select {
	case err := <-sessionResult:
		if err != nil {
			t.Fatalf("session tunnel: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for tunneled session request")
	}
	backend.mu.Lock()
	recorded := backend.sessionMeta
	backend.mu.Unlock()
	if !strings.Contains(strings.Join(recorded.Get("x-docker-expose-session-uuid"), ","), "session-test") {
		t.Fatalf("backend session metadata = %v", recorded)
	}
}

func TestBuildKitRejectsNonUpgradeAndPlaintextRemote(t *testing.T) {
	proxy := &BuildKitProxy{buildRepository: "127.0.0.1:5000/dink"}
	request := httptest.NewRequest(http.MethodPost, "/grpc", nil)
	recorder := httptest.NewRecorder()
	err := proxy.ServeGRPC(recorder, request)
	if code := statusOf(err); code != http.StatusBadRequest {
		t.Fatalf("non-upgrade status = %d, err = %v", code, err)
	}
	if _, err := NewBuildKitProxy(context.Background(), BuildKitOptions{
		Endpoint: "http://192.0.2.1:1234", BuildRepository: "example.com/dink/build",
		RuntimeRepository: "example.com/dink/runtime", OnBuild: func(context.Context, []string, string, string, []byte) error { return nil },
	}); err == nil {
		t.Fatal("plaintext non-loopback BuildKit endpoint was accepted")
	}
	if _, err := NewBuildKitProxy(context.Background(), BuildKitOptions{
		Endpoint: "h2c://127.0.0.1:1234", BuildRepository: "example.com/dink/build",
		RuntimeRepository: "example.com/dink/runtime", OnBuild: func(context.Context, []string, string, string, []byte) error { return nil },
	}); err != nil {
		t.Fatalf("loopback h2c endpoint rejected: %v", err)
	}
}

func TestBuildKitContentProxyIsReadOnly(t *testing.T) {
	_, _, backendAddress := startFakeBuildKit(t)
	proxy, err := NewBuildKitProxy(context.Background(), BuildKitOptions{
		Endpoint:          "h2c://" + backendAddress,
		BuildRepository:   "127.0.0.1:5000/dink",
		RuntimeRepository: "127.0.0.1:5001/dink",
		OnBuild:           func(context.Context, []string, string, string, []byte) error { return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()
	address := serveProxy(t, proxy, "/grpc")
	connection, err := grpc.NewClient("passthrough:///dink-buildkit",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(upgradeDialer(t, address, "/grpc", nil)))
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	client := contentapi.NewContentClient(connection)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := client.Read(ctx, &contentapi.ReadContentRequest{Digest: "sha256:" + strings.Repeat("d", 64)})
	if err != nil {
		t.Fatalf("content read through proxy: %v", err)
	}
	message, err := stream.Recv()
	if err != nil {
		t.Fatalf("content read message: %v", err)
	}
	if string(message.Data) != "provenance-blob" {
		t.Fatalf("content blob = %q", message.Data)
	}
	if _, err := client.Info(ctx, &contentapi.InfoRequest{Digest: "sha256:" + strings.Repeat("d", 64)}); err != nil {
		t.Fatalf("content info through proxy: %v", err)
	}
	if _, err := client.Delete(ctx, &contentapi.DeleteContentRequest{Digest: "sha256:" + strings.Repeat("d", 64)}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("content delete code = %v, want Unimplemented", status.Code(err))
	}
}

func TestBuildKitGatewayForwardsToBackend(t *testing.T) {
	backend, gateway, backendAddress := startFakeBuildKit(t)
	_ = backend
	proxy, err := NewBuildKitProxy(context.Background(), BuildKitOptions{
		Endpoint:          "h2c://" + backendAddress,
		BuildRepository:   "127.0.0.1:5000/dink",
		RuntimeRepository: "127.0.0.1:5001/dink",
		OnBuild:           func(context.Context, []string, string, string, []byte) error { return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()
	address := serveProxy(t, proxy, "/grpc")

	connection, err := grpc.NewClient("passthrough:///dink-buildkit",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(upgradeDialer(t, address, "/grpc", nil)))
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := gwapi.NewLLBBridgeClient(connection).Ping(ctx, &gwapi.PingRequest{}); err != nil {
		t.Fatalf("LLBBridge Ping through proxy: %v", err)
	}
	gateway.mu.Lock()
	pings := gateway.pings
	gateway.mu.Unlock()
	if pings != 1 {
		t.Fatalf("backend gateway pings = %d, want 1", pings)
	}
}

func serveProxy(t *testing.T, proxy *BuildKitProxy, path string) string {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+path, func(w http.ResponseWriter, r *http.Request) {
		if err := proxy.ServeGRPC(w, r); err != nil {
			code := statusOf(err)
			if code == 0 {
				code = 500
			}
			http.Error(w, err.Error(), code)
		}
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	return strings.TrimPrefix(server.URL, "http://")
}

func TestBuildKitFetchesConfigWhenExporterOmitsIt(t *testing.T) {
	backend, _, backendAddress := startFakeBuildKit(t)
	backend.mu.Lock()
	backend.omitConfig = true
	backend.mu.Unlock()
	observations := make(chan buildObservation, 1)
	fetched := make(chan string, 1)
	proxy, err := NewBuildKitProxy(context.Background(), BuildKitOptions{
		Endpoint:          "h2c://" + backendAddress,
		BuildRepository:   "127.0.0.1:5000/dink/build",
		RuntimeRepository: "127.0.0.1:5001/dink/runtime",
		OnBuild: func(_ context.Context, tags []string, manifestDigest, configDigest string, config []byte) error {
			observations <- buildObservation{tags: tags, manifestDigest: manifestDigest, configDigest: configDigest, config: config}
			return nil
		},
		FetchConfig: func(_ context.Context, manifestDigest, _ string) (string, []byte, error) {
			fetched <- manifestDigest
			return "sha256:" + strings.Repeat("c", 64), []byte(`{"architecture":"arm64","os":"linux"}`), nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()
	address := serveProxy(t, proxy, "/grpc")
	connection, err := grpc.NewClient("passthrough:///dink-buildkit",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(upgradeDialer(t, address, "/grpc", nil)))
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := controlapi.NewControlClient(connection).Solve(ctx, &controlapi.SolveRequest{
		Frontend:  "dockerfile.v0",
		Exporters: []*controlapi.Exporter{{Type: "moby", Attrs: map[string]string{"name": "app"}}},
	}); err != nil {
		t.Fatalf("Solve through proxy: %v", err)
	}
	if got := <-fetched; got != "sha256:"+strings.Repeat("a", 64) {
		t.Fatalf("fetch requested digest %q", got)
	}
	observation := <-observations
	if observation.configDigest != "sha256:"+strings.Repeat("c", 64) {
		t.Fatalf("registered config digest = %q", observation.configDigest)
	}
	if !strings.Contains(string(observation.config), `"arm64"`) {
		t.Fatalf("fetched config was not registered: %s", observation.config)
	}
}

func TestBuildKitExporterPolicy(t *testing.T) {
	proxy := &BuildKitProxy{buildRepository: "registry.example/dink/build"}
	cases := []struct {
		name     string
		request  *controlapi.SolveRequest
		wantCode codes.Code
		wantTags []string
	}{
		{
			name: "entitlement",
			request: &controlapi.SolveRequest{
				Entitlements: []string{"security.insecure"},
				Exporters:    []*controlapi.Exporter{{Type: "moby", Attrs: map[string]string{"name": "app"}}},
			},
			wantCode: codes.PermissionDenied,
		},
		{
			name: "user push",
			request: &controlapi.SolveRequest{
				Exporters: []*controlapi.Exporter{{Type: "moby", Attrs: map[string]string{"name": "app", "push": "true"}}},
			},
			wantCode: codes.PermissionDenied,
		},
		{
			name: "explicit image exporter uses the same scoped handoff",
			request: &controlapi.SolveRequest{
				Exporters: []*controlapi.Exporter{{Type: "image", Attrs: map[string]string{"name": "registry.example/app"}}},
			},
			wantTags: []string{"registry.example/app:latest"},
		},
		{
			name: "image exporter user push",
			request: &controlapi.SolveRequest{
				Exporters: []*controlapi.Exporter{{Type: "image", Attrs: map[string]string{"name": "app", "push": "true"}}},
			},
			wantCode: codes.PermissionDenied,
		},
		{
			name: "multiple exporters",
			request: &controlapi.SolveRequest{
				Exporters: []*controlapi.Exporter{{Type: "moby"}, {Type: "oci"}},
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "bake internal solve without exporter",
			request: &controlapi.SolveRequest{
				Frontend: "dockerfile.v0",
			},
			wantTags: nil,
		},
		{
			name: "short name",
			request: &controlapi.SolveRequest{
				Exporters: []*controlapi.Exporter{{Type: "moby", Attrs: map[string]string{"name": "app"}}},
			},
			wantTags: []string{"docker.io/library/app:latest"},
		},
		{
			name: "two component name",
			request: &controlapi.SolveRequest{
				Exporters: []*controlapi.Exporter{{Type: "moby", Attrs: map[string]string{"name": "example/app:latest"}}},
			},
			wantTags: []string{"docker.io/example/app:latest"},
		},
		{
			name: "digest pinned output",
			request: &controlapi.SolveRequest{
				Exporters: []*controlapi.Exporter{{Type: "moby", Attrs: map[string]string{"name": "example/app@sha256:" + strings.Repeat("a", 64)}}},
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "registry port",
			request: &controlapi.SolveRequest{
				Exporters: []*controlapi.Exporter{{Type: "moby", Attrs: map[string]string{"name": "localhost:5000/team/app:v1"}}},
			},
			wantTags: []string{"localhost:5000/team/app:v1"},
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			tags, buildTag, err := proxy.rewriteSolve(test.request)
			if test.wantCode != codes.OK {
				if err == nil {
					t.Fatalf("rewriteSolve succeeded, want %v", test.wantCode)
				}
				if status.Code(err) != test.wantCode {
					t.Fatalf("rewriteSolve code = %v, want %v (err=%v)", status.Code(err), test.wantCode, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if strings.Join(tags, ",") != strings.Join(test.wantTags, ",") {
				t.Fatalf("tags = %v, want %v", tags, test.wantTags)
			}
			if len(tags) > 0 && !strings.HasPrefix(buildTag, "registry.example/dink/build:dinkbuild-") {
				t.Fatalf("build tag = %q, want a unique tag under the scoped build repository", buildTag)
			}
		})
	}
}

func TestBuildCacheExportsStayInsideScopedRepository(t *testing.T) {
	proxy := &BuildKitProxy{buildRepository: "127.0.0.1:5000/dink/scope"}
	tests := []struct {
		name    string
		cache   *controlapi.CacheOptions
		wantErr bool
	}{
		{name: "inline export", cache: &controlapi.CacheOptions{Exports: []*controlapi.CacheOptionsEntry{{Type: "inline"}}}},
		{name: "scoped registry export", cache: &controlapi.CacheOptions{Exports: []*controlapi.CacheOptionsEntry{{Type: "registry", Attrs: map[string]string{"ref": "127.0.0.1:5000/dink/scope/cache:latest"}}}}},
		{name: "registry import", cache: &controlapi.CacheOptions{Imports: []*controlapi.CacheOptionsEntry{{Type: "registry", Attrs: map[string]string{"ref": "registry.example/base/cache:latest"}}}}},
		{name: "outside registry export", wantErr: true, cache: &controlapi.CacheOptions{Exports: []*controlapi.CacheOptionsEntry{{Type: "registry", Attrs: map[string]string{"ref": "registry.example/evil/cache:latest"}}}}},
		{name: "local export", wantErr: true, cache: &controlapi.CacheOptions{Exports: []*controlapi.CacheOptionsEntry{{Type: "local", Attrs: map[string]string{"dest": "/tmp/cache"}}}}},
		{name: "local import", wantErr: true, cache: &controlapi.CacheOptions{Imports: []*controlapi.CacheOptionsEntry{{Type: "local", Attrs: map[string]string{"src": "/etc"}}}}},
		{name: "legacy outside export", wantErr: true, cache: &controlapi.CacheOptions{ExportRefDeprecated: "registry.example/evil/cache:latest"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			request := &controlapi.SolveRequest{Cache: test.cache}
			_, _, err := proxy.rewriteSolve(request)
			if test.wantErr && err == nil {
				t.Fatal("expected cache policy rejection")
			}
			if !test.wantErr && err != nil {
				t.Fatalf("unexpected cache policy rejection: %v", err)
			}
		})
	}
}

// TestMobyAndImageExporterPreserveSolveFields ports the supervisor's no-cluster
// regression: both the literal moby and image exporters keep every requested
// canonical tag, leave the non-export Solve fields untouched, and receive a
// fresh unique scoped dinkbuild tag with OCI media types.
func TestMobyAndImageExporterPreserveSolveFields(t *testing.T) {
	proxy := &BuildKitProxy{buildRepository: "127.0.0.1:5000/scoped/builds"}
	previous := ""
	for _, original := range []string{"moby", "image"} {
		frontendAttrs := map[string]string{"platform": "linux/amd64,linux/arm64/v8", "filename": "Team.Dockerfile"}
		request := &controlapi.SolveRequest{
			Ref: "request-" + original, Session: "session-proof", Frontend: "dockerfile.v0",
			FrontendAttrs: map[string]string{"platform": frontendAttrs["platform"], "filename": frontendAttrs["filename"]},
			Exporters:     []*controlapi.Exporter{{Type: original, Attrs: map[string]string{"name": "dink-proof:v1,docker.io/library/dink-proof:latest"}}},
		}
		tags, pushed, err := proxy.rewriteSolve(request)
		if err != nil {
			t.Fatalf("%s rewrite: %v", original, err)
		}
		sort.Strings(tags)
		want := []string{"docker.io/library/dink-proof:latest", "docker.io/library/dink-proof:v1"}
		if !reflect.DeepEqual(tags, want) {
			t.Fatalf("%s tags = %v, want %v", original, tags, want)
		}
		if request.Session != "session-proof" || request.Ref != "request-"+original || request.Frontend != "dockerfile.v0" || !reflect.DeepEqual(request.FrontendAttrs, frontendAttrs) {
			t.Fatalf("%s changed non-export Solve fields: %+v", original, request)
		}
		exporter := request.Exporters[0]
		if exporter.Attrs["name"] != pushed || !strings.HasPrefix(pushed, proxy.buildRepository+":dinkbuild-") || pushed == previous || exporter.Type != "image" || exporter.Attrs["oci-mediatypes"] != "true" {
			t.Fatalf("%s emitted unexpected output: %+v push=%q previous=%q", original, exporter, pushed, previous)
		}
		previous = pushed
	}
}
