package engine

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	controlapi "github.com/moby/buildkit/api/services/control"
	"github.com/moby/buildkit/session"
	"github.com/moby/buildkit/session/grpchijack"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type backendSessionControl struct {
	controlapi.UnimplementedControlServer
	manager *session.Manager
	calls   chan struct{}
}

func (b *backendSessionControl) Session(stream controlapi.Control_SessionServer) error {
	if b.calls != nil {
		select {
		case b.calls <- struct{}{}:
		default:
		}
	}
	conn, _, opts := grpchijack.Hijack(stream)
	defer conn.Close()
	return b.manager.HandleConn(stream.Context(), conn, opts)
}

type echoSessionServer interface {
	Echo(context.Context, *wrapperspb.BytesValue) (*wrapperspb.BytesValue, error)
}

type echoSessionService struct{}

func (*echoSessionService) Echo(_ context.Context, request *wrapperspb.BytesValue) (*wrapperspb.BytesValue, error) {
	return &wrapperspb.BytesValue{Value: request.Value}, nil
}

func (*echoSessionService) Register(server *grpc.Server) {
	server.RegisterService(&echoSessionServiceDesc, &echoSessionService{})
}

var echoSessionServiceDesc = grpc.ServiceDesc{
	ServiceName: "test.session.v1.Echo",
	HandlerType: (*echoSessionServer)(nil),
	Methods: []grpc.MethodDesc{{
		MethodName: "Echo",
		Handler: func(_ any, ctx context.Context, decode func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
			request := new(wrapperspb.BytesValue)
			if err := decode(request); err != nil {
				return nil, err
			}
			return &wrapperspb.BytesValue{Value: request.Value}, nil
		},
	}},
	Metadata: "test/session.proto",
}

// startSessionBackend runs a BuildKit-like Control.Session server with its own
// session manager, proving the relay registers a real backend-side session.
func startSessionBackend(t *testing.T) (*session.Manager, controlapi.ControlClient, <-chan struct{}, func()) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	manager, err := session.NewManager()
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	calls := make(chan struct{}, 1)
	controlapi.RegisterControlServer(server, &backendSessionControl{manager: manager, calls: calls})
	go func() { _ = server.Serve(listener) }()
	connection, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	return manager, controlapi.NewControlClient(connection), calls, func() {
		_ = connection.Close()
		server.Stop()
		_ = listener.Close()
	}
}

// dialSessionUpgrade performs the same HTTP upgrade Buildx's docker driver
// uses for its session dialer and returns the buffered connection plus the
// response status.
func dialSessionUpgrade(host string, meta map[string][]string) (net.Conn, int, error) {
	connection, err := net.Dial("tcp", host)
	if err != nil {
		return nil, 0, err
	}
	var request strings.Builder
	request.WriteString("POST /session HTTP/1.1\r\n")
	request.WriteString("Host: " + host + "\r\n")
	request.WriteString("Connection: Upgrade\r\n")
	request.WriteString("Upgrade: h2c\r\n")
	request.WriteString("Content-Length: 0\r\n")
	for key, values := range meta {
		for _, value := range values {
			request.WriteString(key + ": " + value + "\r\n")
		}
	}
	request.WriteString("\r\n")
	if _, err := io.WriteString(connection, request.String()); err != nil {
		connection.Close()
		return nil, 0, err
	}
	reader := bufio.NewReader(connection)
	statusLine, err := reader.ReadString('\n')
	if err != nil {
		connection.Close()
		return nil, 0, err
	}
	fields := strings.Fields(statusLine)
	if len(fields) < 2 {
		connection.Close()
		return nil, 0, fmt.Errorf("invalid response status %q", statusLine)
	}
	var status int
	if _, err := fmt.Sscanf(fields[1], "%d", &status); err != nil {
		connection.Close()
		return nil, 0, err
	}
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			connection.Close()
			return nil, 0, err
		}
		if line == "\r\n" {
			break
		}
	}
	if status != http.StatusSwitchingProtocols {
		// Error responses may keep the connection alive; closing without
		// draining avoids blocking on a body that is not length-delimited.
		connection.Close()
		return nil, status, nil
	}
	return &bufferedConn{Conn: connection, reader: reader}, status, nil
}

func sessionDialer(t *testing.T, host string) session.Dialer {
	t.Helper()
	return func(_ context.Context, _ string, meta map[string][]string) (net.Conn, error) {
		connection, status, err := dialSessionUpgrade(host, meta)
		if err != nil {
			return nil, err
		}
		if status != http.StatusSwitchingProtocols {
			return nil, fmt.Errorf("session upgrade returned %d", status)
		}
		return connection, nil
	}
}

// TestSessionBridgeForwardsBytesAndHeaders exercises the single-owner
// manager plus backend relay: duplicate UUIDs are rejected before upgrade,
// session headers/shared key/methods reach the backend unchanged, a unary call
// carries bytes end-to-end, and the UUID is reusable after the session ends.
func TestSessionBridgeForwardsBytesAndHeaders(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	backendManager, backendControl, backendCalls, stopBackend := startSessionBackend(t)
	defer stopBackend()

	localManager, err := session.NewManager()
	if err != nil {
		t.Fatal(err)
	}
	proxy := &BuildKitProxy{
		ctx: ctx, control: backendControl, sessions: localManager, sessionIDs: map[string]struct{}{},
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /session", func(w http.ResponseWriter, r *http.Request) {
		if err := proxy.ServeSession(w, r); err != nil {
			http.Error(w, err.Error(), statusOf(err))
		}
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	host := strings.TrimPrefix(server.URL, "http://")

	clientSession, err := session.NewSession(ctx, "shared-key")
	if err != nil {
		t.Fatal(err)
	}
	clientSession.Allow(&echoSessionService{})
	sessionRun := make(chan error, 1)
	go func() { sessionRun <- clientSession.Run(ctx, sessionDialer(t, host)) }()
	defer func() {
		_ = clientSession.Close()
		<-sessionRun
	}()
	for {
		localCtx, localCancel := context.WithTimeout(ctx, 200*time.Millisecond)
		_, getErr := localManager.Get(localCtx, clientSession.ID(), false)
		localCancel()
		if getErr == nil {
			break
		}
		select {
		case err := <-sessionRun:
			t.Fatalf("client session ended before registering: %v", err)
		case <-time.After(50 * time.Millisecond):
		}
		if ctx.Err() != nil {
			t.Fatalf("client session never registered: %v", getErr)
		}
	}

	localCtx, localCancel := context.WithTimeout(ctx, 5*time.Second)
	if _, err := localManager.Get(localCtx, clientSession.ID(), false); err != nil {
		localCancel()
		t.Fatalf("local session manager did not register the accepted session: %v", err)
	}
	localCancel()
	select {
	case <-backendCalls:
	case <-time.After(5 * time.Second):
		t.Fatal("dink never opened a backend Control.Session stream")
	}

	caller, err := backendManager.Get(ctx, clientSession.ID(), false)
	if err != nil {
		t.Fatalf("backend did not register the relayed session: %v", err)
	}
	if caller.SharedKey() != "shared-key" {
		t.Fatalf("shared key = %q, want unchanged shared-key", caller.SharedKey())
	}
	if !caller.Supports("/test.session.v1.Echo/Echo") {
		t.Fatal("backend session did not receive the unchanged gRPC method set")
	}

	response := new(wrapperspb.BytesValue)
	if err := caller.Conn().Invoke(ctx, "/test.session.v1.Echo/Echo", &wrapperspb.BytesValue{Value: []byte("session-bridge-bytes")}, response); err != nil {
		t.Fatalf("backend-to-CLI session call failed: %v", err)
	}
	if string(response.Value) != "session-bridge-bytes" {
		t.Fatalf("session bytes changed: %q", response.Value)
	}

	// A second upgrade with the same UUID must be rejected while the first
	// session is still live, before the manager hijacks anything.
	duplicate, status, err := dialSessionUpgrade(host, map[string][]string{
		"X-Docker-Expose-Session-Uuid": {clientSession.ID()},
		"X-Docker-Expose-Session-Name": {"duplicate"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if duplicate != nil {
		duplicate.Close()
	}
	if status != http.StatusConflict {
		t.Fatalf("duplicate session status = %d, want 409", status)
	}

	// Closing the client session must release the UUID for a later session.
	_ = clientSession.Close()
	deadline := time.Now().Add(20 * time.Second)
	for {
		connection, status, err := dialSessionUpgrade(host, map[string][]string{
			"X-Docker-Expose-Session-Uuid": {clientSession.ID()},
			"X-Docker-Expose-Session-Name": {"reused"},
		})
		if err != nil {
			t.Fatal(err)
		}
		if connection != nil {
			connection.Close()
		}
		if status == http.StatusSwitchingProtocols {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("session UUID was not released after the session ended; last status %d", status)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// TestSessionRelayRejectsMissingUUID verifies normal HTTP validation still
// applies before the manager owns a connection.
func TestSessionRelayRejectsMissingUUID(t *testing.T) {
	proxy := &BuildKitProxy{sessions: mustSessionManager(t)}
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/session", nil)
	request.Header.Set("Connection", "Upgrade")
	request.Header.Set("Upgrade", "h2c")
	if err := proxy.ServeSession(recorder, request); err == nil || statusOf(err) != http.StatusBadRequest {
		t.Fatalf("missing UUID status = %d (%v), want 400", statusOf(err), err)
	}
}

func mustSessionManager(t *testing.T) *session.Manager {
	t.Helper()
	manager, err := session.NewManager()
	if err != nil {
		t.Fatal(err)
	}
	return manager
}
