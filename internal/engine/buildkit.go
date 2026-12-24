package engine

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"

	contentapi "github.com/containerd/containerd/api/services/content/v1"
	"github.com/google/go-containerregistry/pkg/name"
	controlapi "github.com/moby/buildkit/api/services/control"
	exptypes "github.com/moby/buildkit/exporter/containerimage/exptypes"
	gwapi "github.com/moby/buildkit/frontend/gateway/pb"
	"github.com/moby/buildkit/session"
	sessionauth "github.com/moby/buildkit/session/auth"
	"github.com/moby/buildkit/session/grpchijack"
	"golang.org/x/crypto/nacl/sign"
	"golang.org/x/net/http2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const buildkitMaxMessageBytes = 64 << 20

// BuildKitOptions describes an explicitly configured BuildKit control
// endpoint. dink does not create, schedule, or own the builder. Operators are
// responsible for the endpoint's trust boundary, registry egress, and builder
// registry credentials.
type BuildKitOptions struct {
	Endpoint          string
	CAFile            string
	CertFile          string
	KeyFile           string
	ServerName        string
	BuildRepository   string
	RuntimeRepository string
	OnBuild           func(ctx context.Context, tags []string, manifestDigest, configDigest string, config []byte) error
	// FetchConfig resolves an image configuration by immutable manifest digest
	// from the runtime registry. Stock BuildKit may return only the pushed
	// descriptor, so dink fetches the config rather than trusting the builder
	// to echo it.
	FetchConfig func(ctx context.Context, manifestDigest, configDigest string) (resolvedConfigDigest string, config []byte, err error)
	// ResolveLocalImage maps a tag or image ID known to dink to the immutable
	// registry reference the builder should fetch. It lets a Compose build use
	// an image produced by an earlier service build in the same project instead
	// of resolving the tag against a public registry.
	ResolveLocalImage func(ctx context.Context, ref string) (resolved string, ok bool)
	// BackendVerified reports whether the configured BuildKit backend is an
	// object this dink instance owns and that is currently Ready. Only a
	// verified backend may expose worker capability labels (for example the
	// Moby snapshotter label) that would let Buildx select a backend feature.
	// External operator-configured endpoints cannot be verified by dink and must
	// leave this nil or return false.
	BackendVerified func(ctx context.Context) bool
	// BackendCheck is called before every BuildKit RPC and session stream. A
	// managed builder uses it to revalidate the expected Pod UID and ownership
	// on reused gRPC connections, preventing a replacement Pod with the same
	// name from being adopted midstream. External endpoints leave it nil.
	BackendCheck func(ctx context.Context) error
	// VerifyBuiltTag confirms that the unique scoped build tag exists in the
	// builder-visible registry and returns the immutable manifest/index digest
	// stored there. The Docker image ID remains the separate config digest.
	VerifyBuiltTag func(ctx context.Context, tag string) (manifestDigest string, err error)
	// PushAuth is operator-provided static registry authentication for the
	// configured build repository. It is used only as a /session Auth fallback
	// when Buildx supplies no credentials for that exact registry host. Client
	// credentials always take precedence and are never replaced on success.
	PushAuth *RegistryAuth
}

// BuildKitProxy exposes an operator-configured BuildKit control endpoint to
// Docker Buildx through the Docker API's h2c upgrade transport. The /grpc
// connection is terminated by a local gRPC server so the default Buildx
// "moby" exporter can be rewritten to the stock BuildKit "image" exporter.
// The exporter pushes a digest into a dink-scoped repository; dink then records
// the requested local tags against the immutable runtime digest.
type BuildKitProxy struct {
	ctx       context.Context
	address   string
	useTLS    bool
	tlsConfig *tls.Config
	control   controlapi.ControlClient
	gateway   gwapi.LLBBridgeClient
	content   contentapi.ContentClient
	conn      *grpc.ClientConn

	buildRepository   string
	runtimeRepository string
	onBuild           func(ctx context.Context, tags []string, manifestDigest, configDigest string, config []byte) error
	fetchConfig       func(ctx context.Context, manifestDigest, configDigest string) (string, []byte, error)
	resolveLocalImage func(ctx context.Context, ref string) (string, bool)
	backendVerified   func(ctx context.Context) bool
	backendCheck      func(ctx context.Context) error
	verifyBuiltTag    func(ctx context.Context, tag string) (string, error)
	pushAuth          *buildKitPushAuth

	// sessions is the single owner for legacy Docker API /session upgrades.
	// BuildKit's Manager validates and owns the hijacked connection; dink
	// relays the backend's Control.Session calls to that registered session.
	sessions   *session.Manager
	sessionMu  sync.Mutex
	sessionIDs map[string]struct{}
}

func NewBuildKitProxy(ctx context.Context, opts BuildKitOptions) (*BuildKitProxy, error) {
	endpoint := strings.TrimSpace(opts.Endpoint)
	if endpoint == "" {
		return nil, errors.New("BuildKit endpoint is required")
	}
	if strings.TrimSpace(opts.BuildRepository) == "" || strings.TrimSpace(opts.RuntimeRepository) == "" {
		return nil, errors.New("BuildKit build and runtime repositories are required")
	}
	buildRepository, err := parseRepositoryBase(opts.BuildRepository)
	if err != nil {
		return nil, err
	}
	if _, err := parseRepositoryBase(opts.RuntimeRepository); err != nil {
		return nil, err
	}
	if opts.OnBuild == nil {
		return nil, errors.New("BuildKit image registration callback is required")
	}
	scheme := "h2c"
	address := endpoint
	if value, rest, ok := strings.Cut(endpoint, "://"); ok {
		scheme, address = strings.ToLower(value), rest
	}
	address = strings.TrimSuffix(address, "/")
	if address == "" || strings.ContainsAny(address, "/?#") {
		return nil, errors.New("BuildKit endpoint must be host:port without a path")
	}
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return nil, errors.New("BuildKit endpoint must be host:port")
	}
	useTLS := false
	switch scheme {
	case "tls", "https":
		useTLS = true
	case "h2c", "http":
		if !isLoopbackRegistry(host) {
			return nil, errors.New("plaintext BuildKit endpoints are only allowed on loopback; use tls:// for remote builders")
		}
	default:
		return nil, fmt.Errorf("unsupported BuildKit endpoint scheme %q", scheme)
	}
	if (opts.CertFile == "") != (opts.KeyFile == "") {
		return nil, errors.New("BuildKit client certificate and key must be configured together")
	}
	config := &tls.Config{MinVersion: tls.VersionTLS12, NextProtos: []string{"h2"}, ServerName: opts.ServerName}
	if opts.CAFile != "" {
		payload, err := os.ReadFile(opts.CAFile)
		if err != nil {
			return nil, fmt.Errorf("read BuildKit CA file: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(payload) {
			return nil, errors.New("BuildKit CA file contains no valid certificates")
		}
		config.RootCAs = pool
	}
	if opts.CertFile != "" {
		certificate, err := tls.LoadX509KeyPair(opts.CertFile, opts.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("load BuildKit client certificate: %w", err)
		}
		config.Certificates = []tls.Certificate{certificate}
	}

	var transport credentials.TransportCredentials
	if useTLS {
		transport = credentials.NewTLS(config)
	} else {
		transport = insecure.NewCredentials()
	}
	connection, err := grpc.NewClient(address, grpc.WithTransportCredentials(transport),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(buildkitMaxMessageBytes), grpc.MaxCallSendMsgSize(buildkitMaxMessageBytes)))
	if err != nil {
		return nil, fmt.Errorf("create BuildKit control client: %w", err)
	}
	sessions, err := session.NewManager()
	if err != nil {
		_ = connection.Close()
		return nil, fmt.Errorf("create BuildKit session manager: %w", err)
	}
	pushAuth, err := newBuildKitPushAuth(buildRepository.RegistryStr(), opts.PushAuth)
	if err != nil {
		_ = connection.Close()
		return nil, err
	}
	return &BuildKitProxy{
		ctx: ctx, address: address, useTLS: useTLS, tlsConfig: config,
		control: controlapi.NewControlClient(connection), gateway: gwapi.NewLLBBridgeClient(connection),
		content: contentapi.NewContentClient(connection), conn: connection,
		buildRepository: strings.TrimSuffix(opts.BuildRepository, "/"), runtimeRepository: strings.TrimSuffix(opts.RuntimeRepository, "/"),
		onBuild: opts.OnBuild, fetchConfig: opts.FetchConfig, resolveLocalImage: opts.ResolveLocalImage,
		backendVerified: opts.BackendVerified, backendCheck: opts.BackendCheck, verifyBuiltTag: opts.VerifyBuiltTag,
		pushAuth: pushAuth,
		sessions: sessions, sessionIDs: map[string]struct{}{},
	}, nil
}

func (p *BuildKitProxy) Close() error {
	if p == nil || p.conn == nil {
		return nil
	}
	return p.conn.Close()
}

func (p *BuildKitProxy) streamContext(parent context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.WithoutCancel(parent))
	go func() {
		select {
		case <-p.ctx.Done():
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, cancel
}

func (p *BuildKitProxy) dialRaw(ctx context.Context) (net.Conn, error) {
	dialer := &net.Dialer{}
	if !p.useTLS {
		return dialer.DialContext(ctx, "tcp", p.address)
	}
	tlsDialer := &tls.Dialer{NetDialer: dialer, Config: p.tlsConfig.Clone()}
	return tlsDialer.DialContext(ctx, "tcp", p.address)
}

func buildKitUpgrade(r *http.Request) error {
	for _, value := range r.Header.Values("Upgrade") {
		for _, item := range strings.Split(value, ",") {
			if strings.EqualFold(strings.TrimSpace(item), "h2c") {
				return nil
			}
		}
	}
	return fail(400, "BuildKit transport requires an h2c upgrade")
}

// ServeGRPC terminates the Docker API h2c upgrade and serves the BuildKit
// control API on that connection. It does not take the container mutation
// lock: a build may run while unrelated container operations proceed.
func (p *BuildKitProxy) ServeGRPC(w http.ResponseWriter, r *http.Request) error {
	if err := buildKitUpgrade(r); err != nil {
		return err
	}
	connection, buffered, err := hijackConnection(w)
	if err != nil {
		return err
	}
	if err := writeBuildKitUpgrade(buffered); err != nil {
		_ = connection.Close()
		return nil
	}
	client := &bufferedConn{Conn: connection, reader: hijackedInput(connection, buffered)}
	listener := newSingleConnListener(client)
	server := grpc.NewServer(
		grpc.MaxRecvMsgSize(buildkitMaxMessageBytes),
		grpc.MaxSendMsgSize(buildkitMaxMessageBytes),
		// Unknown BuildKit services and methods are forwarded to the same
		// configured backend instead of being answered by dink. The flexible
		// codec lets the generated protobuf handlers keep working while unknown
		// frames are forwarded as raw bytes without re-encoding.
		grpc.ForceServerCodec(flexibleProtoCodec{}),
		grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
			return p.forwardUnknown(stream)
		}),
	)
	controlapi.RegisterControlServer(server, &buildkitControlServer{proxy: p})
	gwapi.RegisterLLBBridgeServer(server, &buildkitGatewayServer{proxy: p})
	contentapi.RegisterContentServer(server, &buildkitContentServer{proxy: p})
	finished := make(chan struct{})
	go func() {
		select {
		case <-p.ctx.Done():
			server.Stop()
		case <-finished:
		}
	}()
	_ = server.Serve(listener)
	close(finished)
	return nil
}

// ServeSession accepts the legacy Docker API /session upgrade and bridges it
// to the owned BuildKit backend. BuildKit's session.Manager is the single
// owner of the accepted connection: it performs the only 101 upgrade and
// drives grpcClientConn itself. dink then opens one backend Control.Session
// stream and serves a forwarding gRPC session server over it, so the backend's
// manager can dial the registered CLI session server (the same protocol that
// Control.Session uses). This avoids a second upgrade/bridge over the accepted
// connection and never copies session headers into Kubernetes objects.
func (p *BuildKitProxy) ServeSession(w http.ResponseWriter, r *http.Request) error {
	if err := buildKitUpgrade(r); err != nil {
		return err
	}
	id := strings.TrimSpace(r.Header.Get("X-Docker-Expose-Session-Uuid"))
	if id == "" {
		return fail(400, "BuildKit session requires X-Docker-Expose-Session-Uuid")
	}
	if p.sessions == nil {
		return fail(503, "BuildKit session manager is not initialized")
	}
	// Reserve the UUID before the manager hijacks the connection. The manager
	// rejects duplicates as well, but waiting for its error would let a
	// concurrent request observe the first registration while still racing the
	// rejection path.
	p.sessionMu.Lock()
	if _, exists := p.sessionIDs[id]; exists {
		p.sessionMu.Unlock()
		return fail(409, "BuildKit session already exists")
	}
	p.sessionIDs[id] = struct{}{}
	p.sessionMu.Unlock()
	defer func() {
		p.sessionMu.Lock()
		delete(p.sessionIDs, id)
		p.sessionMu.Unlock()
	}()

	ctx, cancel := p.streamContext(r.Context())
	defer cancel()
	// Only BuildKit's session headers cross to the backend. HTTP/2 forbids
	// connection-specific headers such as Connection and Upgrade.
	meta := sessionHeaders(r.Header)

	accepted := make(chan error, 1)
	go func() { accepted <- p.sessions.HandleHTTPRequest(ctx, w, r) }()

	// Wait for the manager to own the connection and register the session. A
	// duplicate or malformed request fails before hijack, so it can still be
	// returned as an ordinary HTTP error.
	registered := make(chan struct{})
	go func() {
		if _, err := p.sessions.Get(ctx, id, false); err == nil {
			close(registered)
		}
	}()
	select {
	case err := <-accepted:
		if err != nil {
			return sessionAcceptError(err)
		}
		return nil
	case <-registered:
	case <-ctx.Done():
		return nil
	}

	backend, err := grpchijack.Dialer(p.control)(ctx, "h2c", meta)
	if err != nil {
		cancel()
		<-accepted
		return nil
	}
	relayCtx, relayCancel := context.WithCancel(ctx)
	defer relayCancel()
	relayDone := make(chan struct{})
	go func() {
		defer close(relayDone)
		p.serveSessionRelay(relayCtx, backend, id)
	}()

	select {
	case <-accepted:
		// The session ended; stopping the relay closes the backend stream.
		relayCancel()
		<-relayDone
	case <-relayDone:
		cancel()
		<-accepted
	}
	return nil
}

// sessionHeaders returns the original Buildx session headers as gRPC metadata.
func sessionHeaders(header http.Header) map[string][]string {
	meta := make(map[string][]string, 4)
	for key, values := range header {
		lower := strings.ToLower(key)
		if !strings.HasPrefix(lower, "x-docker-expose-session-") {
			continue
		}
		meta[lower] = append([]string{}, values...)
	}
	return meta
}

// sessionAcceptError maps BuildKit manager validation failures to HTTP status
// codes. Errors after a successful hijack cannot be written to the response;
// those paths intentionally return nil.
func sessionAcceptError(err error) error {
	message := err.Error()
	switch {
	case strings.Contains(message, "already exists"):
		return fail(409, "BuildKit session already exists")
	case strings.Contains(message, "no upgrade proto"), strings.Contains(message, "not supported"):
		return fail(400, "BuildKit session requires an h2c upgrade: %v", err)
	case strings.Contains(message, "does not support hijack"), strings.Contains(message, "failed to hijack"):
		return fail(500, "accept BuildKit session: %v", err)
	default:
		return nil
	}
}

// serveSessionRelay serves a gRPC session endpoint over the backend's
// Control.Session byte stream. BuildKit's backend manager dials this endpoint
// and every call is forwarded to the CLI session registered with dink under the
// UUID this relay was opened for. One Control.Session stream carries exactly
// one session, so the identifier is fixed for the lifetime of the relay.
func (p *BuildKitProxy) serveSessionRelay(ctx context.Context, conn net.Conn, id string) {
	server := grpc.NewServer(
		grpc.MaxRecvMsgSize(buildkitMaxMessageBytes),
		grpc.MaxSendMsgSize(buildkitMaxMessageBytes),
		grpc.ForceServerCodec(flexibleProtoCodec{}),
		grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
			return p.forwardSession(stream, id)
		}),
	)
	if p.pushAuth != nil {
		sessionauth.RegisterAuthServer(server, &buildkitSessionAuthServer{proxy: p, id: id})
	}
	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = conn.Close()
		case <-done:
		}
	}()
	(&http2.Server{}).ServeConn(conn, &http2.ServeConnOpts{Context: ctx, Handler: server})
	close(done)
	server.Stop()
}

// forwardSession relays one backend session call to the session server that
// registered over /session. The identifier is fixed per relay; the backend's
// manager dials this endpoint once per accepted Control.Session stream, so the
// lookup never trusts metadata supplied by an individual forwarded call.
func (p *BuildKitProxy) forwardSession(server grpc.ServerStream, id string) error {
	method, ok := grpc.MethodFromServerStream(server)
	if !ok {
		return status.Error(codes.Internal, "missing gRPC method for session relay")
	}
	if strings.TrimSpace(id) == "" {
		return status.Error(codes.InvalidArgument, "session relay is missing a session identifier")
	}
	if p.sessions == nil {
		return status.Error(codes.Unavailable, "BuildKit session manager is not configured")
	}
	caller, err := p.sessions.Get(server.Context(), id, false)
	if err != nil || caller == nil {
		return status.Error(codes.Unavailable, "no registered BuildKit session is available")
	}
	incoming, _ := metadata.FromIncomingContext(server.Context())
	ctx := metadata.NewOutgoingContext(server.Context(), incoming)
	upstream, err := caller.Conn().NewStream(ctx, &grpc.StreamDesc{ClientStreams: true, ServerStreams: true}, method, grpc.ForceCodec(flexibleProtoCodec{}))
	if err != nil {
		return err
	}
	return bridgeRawStream(server, upstream)
}

// buildKitPushAuth is an in-memory fallback for the one registry the managed
// builder is allowed to push to. Buildx credentials are consulted first; this
// value is used only when the client returns no credentials for the same
// authority. The original registry Secret is not retained.
type buildKitPushAuth struct {
	host          string
	username      string
	password      string
	identityToken string
	registryToken string
	tokenPublic   [32]byte
	tokenPrivate  [64]byte
}

func newBuildKitPushAuth(host string, auth *RegistryAuth) (*buildKitPushAuth, error) {
	if auth == nil {
		return nil, nil
	}
	host = normalizeRegistryAuthHost(host)
	if host == "" {
		return nil, errors.New("BuildKit push authentication requires a registry host")
	}
	if auth.ServerAddress != "" && normalizeRegistryAuthHost(auth.ServerAddress) != host {
		return nil, fmt.Errorf("BuildKit push authentication is for %s, not the configured builder registry %s", normalizeRegistryAuthHost(auth.ServerAddress), host)
	}
	if auth.Username == "" && auth.Password == "" && auth.IdentityToken == "" && auth.RegistryToken == "" {
		return nil, errors.New("BuildKit push authentication has no usable credentials")
	}
	if auth.Username == "" && auth.IdentityToken == "" && auth.RegistryToken == "" {
		return nil, errors.New("BuildKit push authentication requires a username, identity token, or registry token")
	}
	fallback := &buildKitPushAuth{
		host: host, username: auth.Username, password: auth.Password,
		identityToken: auth.IdentityToken, registryToken: auth.RegistryToken,
	}
	if fallback.registryToken != "" {
		publicKey, privateKey, err := sign.GenerateKey(rand.Reader)
		if err != nil {
			return nil, fmt.Errorf("create BuildKit registry token authority: %w", err)
		}
		fallback.tokenPublic = *publicKey
		fallback.tokenPrivate = *privateKey
	}
	return fallback, nil
}

func (a *buildKitPushAuth) matches(host string) bool {
	return a != nil && normalizeRegistryAuthHost(host) == a.host
}

func (a *buildKitPushAuth) credentials() *sessionauth.CredentialsResponse {
	if a == nil {
		return &sessionauth.CredentialsResponse{}
	}
	if a.identityToken != "" {
		return &sessionauth.CredentialsResponse{Secret: a.identityToken}
	}
	return &sessionauth.CredentialsResponse{Username: a.username, Secret: a.password}
}

// buildkitSessionAuthServer supplies session.Auth for the managed builder's
// push registry. Every request is first sent to the Buildx session that
// registered the /session upgrade, preserving client credentials and errors.
// The operator fallback is consulted only when that client reports no usable
// credentials for this exact host.
type buildkitSessionAuthServer struct {
	sessionauth.UnimplementedAuthServer
	proxy *BuildKitProxy
	id    string

	authorityMu       sync.Mutex
	fallbackAuthority map[string]bool
}

func (s *buildkitSessionAuthServer) client(ctx context.Context) (sessionauth.AuthClient, error) {
	if s.proxy == nil || s.proxy.sessions == nil {
		return nil, status.Error(codes.Unavailable, "BuildKit session manager is not configured")
	}
	caller, err := s.proxy.sessions.Get(ctx, s.id, false)
	if err != nil || caller == nil {
		return nil, status.Error(codes.Unavailable, "no registered BuildKit session is available")
	}
	return sessionauth.NewAuthClient(caller.Conn()), nil
}

func (s *buildkitSessionAuthServer) Credentials(ctx context.Context, req *sessionauth.CredentialsRequest) (*sessionauth.CredentialsResponse, error) {
	client, err := s.client(ctx)
	if err != nil {
		return nil, err
	}
	return s.proxy.sessionCredentials(ctx, client, req)
}

func (s *buildkitSessionAuthServer) GetTokenAuthority(ctx context.Context, req *sessionauth.GetTokenAuthorityRequest) (*sessionauth.GetTokenAuthorityResponse, error) {
	client, err := s.client(ctx)
	if err != nil {
		return nil, err
	}
	response, fallback, err := s.proxy.sessionTokenAuthority(ctx, client, req)
	if err == nil {
		s.authorityMu.Lock()
		if fallback {
			if s.fallbackAuthority == nil {
				s.fallbackAuthority = map[string]bool{}
			}
			s.fallbackAuthority[normalizeRegistryAuthHost(req.Host)] = true
		} else {
			delete(s.fallbackAuthority, normalizeRegistryAuthHost(req.Host))
		}
		s.authorityMu.Unlock()
	}
	return response, err
}

func (s *buildkitSessionAuthServer) FetchToken(ctx context.Context, req *sessionauth.FetchTokenRequest) (*sessionauth.FetchTokenResponse, error) {
	client, err := s.client(ctx)
	if err != nil {
		return nil, err
	}
	return s.proxy.sessionFetchToken(ctx, client, req, s.usesFallbackAuthority(req.Host))
}

func (s *buildkitSessionAuthServer) VerifyTokenAuthority(ctx context.Context, req *sessionauth.VerifyTokenAuthorityRequest) (*sessionauth.VerifyTokenAuthorityResponse, error) {
	client, err := s.client(ctx)
	if err != nil {
		return nil, err
	}
	return s.proxy.sessionVerifyTokenAuthority(ctx, client, req, s.usesFallbackAuthority(req.Host))
}

func (s *buildkitSessionAuthServer) usesFallbackAuthority(host string) bool {
	s.authorityMu.Lock()
	defer s.authorityMu.Unlock()
	return s.fallbackAuthority[normalizeRegistryAuthHost(host)]
}

func (p *BuildKitProxy) sessionCredentials(ctx context.Context, client sessionauth.AuthClient, req *sessionauth.CredentialsRequest) (*sessionauth.CredentialsResponse, error) {
	response, err := client.Credentials(ctx, req)
	if p.pushAuth == nil || !p.pushAuth.matches(req.Host) {
		return response, err
	}
	if err != nil && status.Code(err) != codes.Unimplemented {
		return nil, err
	}
	if err == nil && response != nil && (response.Username != "" || response.Secret != "") {
		return response, nil
	}
	if fallback := p.pushAuth.credentials(); fallback.Username != "" || fallback.Secret != "" {
		return fallback, nil
	}
	return &sessionauth.CredentialsResponse{}, nil
}

// clientCredentials asks the Buildx session exactly once for its credentials
// before any operator fallback is considered. An Unimplemented response is an
// intentional "no auth provider" signal, not an authentication failure.
func (p *BuildKitProxy) clientCredentials(ctx context.Context, client sessionauth.AuthClient, host string) (*sessionauth.CredentialsResponse, bool, error) {
	response, err := client.Credentials(ctx, &sessionauth.CredentialsRequest{Host: host})
	if err != nil {
		if status.Code(err) == codes.Unimplemented {
			return nil, false, nil
		}
		return nil, false, err
	}
	if response == nil || (response.Username == "" && response.Secret == "") {
		return response, false, nil
	}
	return response, true, nil
}

func (p *BuildKitProxy) sessionTokenAuthority(ctx context.Context, client sessionauth.AuthClient, req *sessionauth.GetTokenAuthorityRequest) (*sessionauth.GetTokenAuthorityResponse, bool, error) {
	if p.pushAuth == nil || !p.pushAuth.matches(req.Host) {
		response, err := client.GetTokenAuthority(ctx, req)
		return response, false, err
	}
	_, hasCredentials, err := p.clientCredentials(ctx, client, req.Host)
	if err != nil {
		return nil, false, err
	}
	if hasCredentials {
		response, err := client.GetTokenAuthority(ctx, req)
		return response, false, err
	}
	if p.pushAuth.registryToken != "" {
		return &sessionauth.GetTokenAuthorityResponse{PublicKey: append([]byte(nil), p.pushAuth.tokenPublic[:]...)}, true, nil
	}
	// BuildKit treats Unimplemented as an absent token authority and falls back
	// to Credentials, which is where the operator's basic/identity credentials
	// are supplied. This keeps the token exchange inside the builder, where the
	// builder-visible registry realm is reachable.
	return nil, false, status.Error(codes.Unimplemented, "operator registry credentials require the Credentials auth path")
}

func (p *BuildKitProxy) sessionFetchToken(ctx context.Context, client sessionauth.AuthClient, req *sessionauth.FetchTokenRequest, fallbackAuthority bool) (*sessionauth.FetchTokenResponse, error) {
	if !fallbackAuthority || p.pushAuth == nil || !p.pushAuth.matches(req.Host) {
		return client.FetchToken(ctx, req)
	}
	if p.pushAuth.registryToken != "" {
		return &sessionauth.FetchTokenResponse{Token: p.pushAuth.registryToken, ExpiresIn: 60}, nil
	}
	return nil, status.Error(codes.Unimplemented, "client did not provide a token authority for the operator registry credentials")
}

func (p *BuildKitProxy) sessionVerifyTokenAuthority(ctx context.Context, client sessionauth.AuthClient, req *sessionauth.VerifyTokenAuthorityRequest, fallbackAuthority bool) (*sessionauth.VerifyTokenAuthorityResponse, error) {
	if !fallbackAuthority || p.pushAuth == nil || !p.pushAuth.matches(req.Host) {
		return client.VerifyTokenAuthority(ctx, req)
	}
	if p.pushAuth.registryToken != "" {
		return &sessionauth.VerifyTokenAuthorityResponse{Signed: sign.Sign(nil, req.Payload, &p.pushAuth.tokenPrivate)}, nil
	}
	return nil, status.Error(codes.Unimplemented, "client did not provide a token authority for the operator registry credentials")
}

func writeBuildKitUpgrade(buffered *bufio.ReadWriter) error {
	if _, err := fmt.Fprintf(buffered, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: h2c\r\n\r\n"); err != nil {
		return err
	}
	return buffered.Flush()
}

// bufferedConn re-reads bytes already consumed into net/http's bufio.Reader
// before reading the raw hijacked connection. Buildx can send the HTTP/2
// preface immediately after its upgrade request, so dropping these bytes would
// corrupt the gRPC transport.
type bufferedConn struct {
	net.Conn
	reader io.Reader
}

func (c *bufferedConn) Read(payload []byte) (int, error) {
	return c.reader.Read(payload)
}

func (c *bufferedConn) CloseWrite() error {
	if closer, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return closer.CloseWrite()
	}
	return nil
}

// buildkitControlServer forwards the BuildKit control API. Solve is the only
// method whose request is rewritten; all other RPCs pass through unchanged.
type buildkitControlServer struct {
	controlapi.UnimplementedControlServer
	proxy *BuildKitProxy
}

func outgoingBuildKitContext(ctx context.Context) context.Context {
	if md, ok := metadata.FromIncomingContext(ctx); ok && len(md) > 0 {
		return metadata.NewOutgoingContext(ctx, md.Copy())
	}
	return ctx
}

func (s *buildkitControlServer) DiskUsage(ctx context.Context, req *controlapi.DiskUsageRequest) (*controlapi.DiskUsageResponse, error) {
	return s.proxy.control.DiskUsage(outgoingBuildKitContext(ctx), req)
}

func (s *buildkitControlServer) Prune(req *controlapi.PruneRequest, stream grpc.ServerStreamingServer[controlapi.UsageRecord]) error {
	upstream, err := s.proxy.control.Prune(outgoingBuildKitContext(stream.Context()), req)
	if err != nil {
		return err
	}
	for {
		message, err := upstream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := stream.Send(message); err != nil {
			return err
		}
	}
}

func (s *buildkitControlServer) Solve(ctx context.Context, req *controlapi.SolveRequest) (*controlapi.SolveResponse, error) {
	tags, buildTag, err := s.proxy.rewriteSolve(req)
	if err != nil {
		return nil, err
	}
	response, err := s.proxy.control.Solve(outgoingBuildKitContext(ctx), req)
	if err != nil {
		return nil, err
	}
	if len(tags) > 0 {
		digest := strings.TrimSpace(response.ExporterResponse[exptypes.ExporterImageDigestKey])
		if digest == "" {
			return nil, status.Error(codes.Internal, "builder did not return a container image digest")
		}
		// BuildKit may report a digest it never pushed, and a concurrent build
		// of the same Docker tag must not be able to substitute its manifest.
		// Confirm that the unique scoped tag dink allocated for this Solve
		// resolves to an immutable manifest/index digest in the builder-visible
		// registry before publishing any Docker alias.
		if s.proxy.verifyBuiltTag != nil && buildTag != "" {
			verified, err := s.proxy.verifyBuiltTag(ctx, buildTag)
			if err != nil {
				return nil, status.Errorf(codes.Internal, "verify scoped build tag: %v", err)
			}
			if strings.TrimSpace(verified) == "" {
				return nil, status.Error(codes.Internal, "registry did not confirm the scoped build tag")
			}
			canonicalVerified, err := canonicalDockerDigest(verified)
			if err != nil {
				return nil, status.Error(codes.Internal, "registry returned an invalid manifest digest for the scoped build tag")
			}
			canonicalReported, err := canonicalDockerDigest(digest)
			if err != nil {
				return nil, status.Error(codes.Internal, "builder returned an invalid manifest digest")
			}
			if canonicalVerified != canonicalReported {
				return nil, status.Errorf(codes.Internal, "registry stored the scoped build tag as %s but the builder reported %s", canonicalVerified, canonicalReported)
			}
			digest = canonicalVerified
		}
		configDigest := strings.TrimSpace(response.ExporterResponse[exptypes.ExporterImageConfigDigestKey])
		config := buildConfigFromResponse(response.ExporterResponse)
		if len(config) == 0 {
			if s.proxy.fetchConfig == nil {
				return nil, status.Error(codes.Internal, "builder did not return an image configuration and no runtime registry fetcher is configured")
			}
			fetchedDigest, fetchedConfig, err := s.proxy.fetchConfig(ctx, digest, configDigest)
			if err != nil {
				return nil, status.Errorf(codes.Internal, "fetch built image configuration: %v", err)
			}
			if len(fetchedConfig) == 0 {
				return nil, status.Error(codes.Internal, "runtime registry returned an empty image configuration")
			}
			config = fetchedConfig
			if value := strings.TrimSpace(fetchedDigest); value != "" {
				configDigest = value
			}
		}
		if err := s.proxy.onBuild(ctx, tags, digest, configDigest, config); err != nil {
			return nil, status.Errorf(codes.Internal, "register built image: %v", err)
		}
	}
	return response, nil
}

func buildConfigFromResponse(response map[string]string) []byte {
	if value := strings.TrimSpace(response[exptypes.ExporterImageConfigKey]); value != "" {
		return []byte(value)
	}
	for key, value := range response {
		if !strings.HasPrefix(key, exptypes.ExporterImageConfigKey+".") {
			continue
		}
		suffix := strings.TrimPrefix(key, exptypes.ExporterImageConfigKey+".")
		if suffix == "digest" || suffix == "base.config" {
			continue
		}
		if value = strings.TrimSpace(value); strings.HasPrefix(value, "{") {
			return []byte(value)
		}
	}
	return nil
}

func (s *buildkitControlServer) Status(req *controlapi.StatusRequest, stream grpc.ServerStreamingServer[controlapi.StatusResponse]) error {
	upstream, err := s.proxy.control.Status(outgoingBuildKitContext(stream.Context()), req)
	if err != nil {
		return err
	}
	for {
		message, err := upstream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := stream.Send(message); err != nil {
			return err
		}
	}
}

func (s *buildkitControlServer) Session(stream grpc.BidiStreamingServer[controlapi.BytesMessage, controlapi.BytesMessage]) error {
	ctx, cancel := s.proxy.streamContext(stream.Context())
	defer cancel()
	upstream, err := s.proxy.control.Session(outgoingBuildKitContext(ctx))
	if err != nil {
		return err
	}
	errCh := make(chan error, 2)
	go func() {
		for {
			message, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				_ = upstream.CloseSend()
				errCh <- nil
				return
			}
			if err != nil {
				errCh <- err
				return
			}
			if err := upstream.Send(message); err != nil {
				errCh <- err
				return
			}
		}
	}()
	go func() {
		for {
			message, err := upstream.Recv()
			if errors.Is(err, io.EOF) {
				errCh <- nil
				return
			}
			if err != nil {
				errCh <- err
				return
			}
			if err := stream.Send(message); err != nil {
				errCh <- err
				return
			}
		}
	}()
	first := <-errCh
	if first != nil {
		cancel()
		return first
	}
	second := <-errCh
	return second
}

func (s *buildkitControlServer) ListWorkers(ctx context.Context, req *controlapi.ListWorkersRequest) (*controlapi.ListWorkersResponse, error) {
	response, err := s.proxy.control.ListWorkers(outgoingBuildKitContext(ctx), req)
	if err != nil {
		return nil, err
	}
	// Buildx v0.30 checks for this worker label before choosing a Docker driver
	// snapshotter capability. Only expose it after dink has confirmed that the
	// backend is an owned, Ready object. An external or stale backend may still
	// advertise the label; stripping it fails closed and prevents capability
	// discovery from an unverified build service.
	if s.proxy.backendVerified == nil || !s.proxy.backendVerified(ctx) {
		for _, worker := range response.Record {
			delete(worker.Labels, "org.mobyproject.buildkit.worker.snapshotter")
		}
	}
	return response, nil
}

func (s *buildkitControlServer) Info(ctx context.Context, req *controlapi.InfoRequest) (*controlapi.InfoResponse, error) {
	return s.proxy.control.Info(outgoingBuildKitContext(ctx), req)
}

func (s *buildkitControlServer) ListenBuildHistory(req *controlapi.BuildHistoryRequest, stream grpc.ServerStreamingServer[controlapi.BuildHistoryEvent]) error {
	upstream, err := s.proxy.control.ListenBuildHistory(outgoingBuildKitContext(stream.Context()), req)
	if err != nil {
		return err
	}
	for {
		message, err := upstream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := stream.Send(message); err != nil {
			return err
		}
	}
}

func (s *buildkitControlServer) UpdateBuildHistory(ctx context.Context, req *controlapi.UpdateBuildHistoryRequest) (*controlapi.UpdateBuildHistoryResponse, error) {
	return s.proxy.control.UpdateBuildHistory(outgoingBuildKitContext(ctx), req)
}

// rewriteSolve converts the Docker/Buildx image exporters ("moby", and the
// equivalent explicit "image" spelling used by some Buildx paths) into a stock
// BuildKit image export that pushes by digest into the dink-scoped builder
// repository. It returns the local tags that must be registered after a
// successful solve. Explicit user-controlled pushes and build entitlements are
// rejected rather than being forwarded to the operator's builder.
func (p *BuildKitProxy) rewriteSolve(req *controlapi.SolveRequest) ([]string, string, error) {
	if err := p.validateBuildCache(req.Cache); err != nil {
		return nil, "", err
	}
	if len(req.Entitlements) > 0 {
		return nil, "", status.Error(codes.PermissionDenied, "build entitlements are not permitted through dink")
	}
	if len(req.Exporters) == 0 && req.ExporterDeprecated != "" {
		req.Exporters = []*controlapi.Exporter{{Type: req.ExporterDeprecated, Attrs: req.ExporterAttrsDeprecated}}
		req.ExporterDeprecated = ""
		req.ExporterAttrsDeprecated = nil
	}
	// Buildx Bake performs internal solves with no output exporter (for
	// example, resolves of base images or intermediate stages). Those must
	// pass through unchanged; only a top-level "moby" export is rewritten.
	if len(req.Exporters) == 0 {
		return nil, "", nil
	}
	if len(req.Exporters) != 1 {
		return nil, "", status.Error(codes.InvalidArgument, "dink supports exactly one build output exporter")
	}
	exporter := req.Exporters[0]
	if exporter.Type != "moby" && exporter.Type != "image" {
		return nil, "", status.Errorf(codes.PermissionDenied, "build exporter %q is not supported; dink proxies the default Docker image exporter", exporter.Type)
	}
	if value := strings.TrimSpace(exporter.Attrs["push"]); value != "" && !strings.EqualFold(value, "false") {
		return nil, "", status.Error(codes.PermissionDenied, "pushing build output to a user registry is not supported; dink only hands off to its scoped builder registry")
	}
	tags, err := parseBuildOutputTags(exporter.Attrs["name"])
	if err != nil {
		return nil, "", status.Errorf(codes.InvalidArgument, "invalid build output: %v", err)
	}
	attrs := make(map[string]string, len(exporter.Attrs)+4)
	for key, value := range exporter.Attrs {
		switch key {
		case "name", "push", "push-by-digest", "store", "load", "unpack":
			continue
		}
		attrs[key] = value
	}
	// BuildKit's push-by-digest exporter omits a usable tag. Hand off through a
	// unique immutable tag instead so every Solve has a distinguishable
	// registry object even for simultaneous builds of the same Docker tag, and
	// so dink can verify the tag-to-digest binding after the solve.
	buildTag, err := p.uniqueBuildTag()
	if err != nil {
		return nil, "", status.Errorf(codes.Internal, "allocate scoped build tag: %v", err)
	}
	attrs["name"] = buildTag
	attrs["push"] = "true"
	attrs["oci-mediatypes"] = "true"
	exporter.Type = "image"
	exporter.Attrs = attrs
	return tags, buildTag, nil
}

func (p *BuildKitProxy) uniqueBuildTag() (string, error) {
	suffix := make([]byte, 16)
	if _, err := rand.Read(suffix); err != nil {
		return "", err
	}
	return p.buildRepository + ":dinkbuild-" + hex.EncodeToString(suffix), nil
}

// validateBuildCache keeps cache exports inside the dink-scoped build
// repository. A Compose cache_to target cannot turn the dedicated builder into
// an arbitrary registry publisher, and local cache paths would give the API
// client read/write access to the operator's builder filesystem.
func (p *BuildKitProxy) validateBuildCache(cache *controlapi.CacheOptions) error {
	if cache == nil {
		return nil
	}
	if cache.ExportRefDeprecated != "" {
		if err := p.validateCacheRegistryRef("export", cache.ExportRefDeprecated); err != nil {
			return err
		}
	}
	for _, ref := range cache.ImportRefsDeprecated {
		if err := validateCacheImportRef(ref); err != nil {
			return err
		}
	}
	for _, entry := range cache.Exports {
		if entry == nil {
			continue
		}
		switch strings.ToLower(strings.TrimSpace(entry.Type)) {
		case "inline":
		case "registry":
			if err := p.validateCacheRegistryRef("export", entry.Attrs["ref"]); err != nil {
				return err
			}
		default:
			return status.Errorf(codes.PermissionDenied, "build cache export %q is not supported; use an inline cache or a registry cache under dink's scoped build repository", entry.Type)
		}
	}
	for _, entry := range cache.Imports {
		if entry == nil {
			continue
		}
		switch strings.ToLower(strings.TrimSpace(entry.Type)) {
		case "registry":
			if err := validateCacheImportRef(entry.Attrs["ref"]); err != nil {
				return err
			}
		default:
			return status.Errorf(codes.PermissionDenied, "build cache import %q is not supported; only registry cache imports are allowed", entry.Type)
		}
	}
	return nil
}

func (p *BuildKitProxy) validateCacheRegistryRef(kind, ref string) error {
	if strings.TrimSpace(ref) == "" {
		return status.Errorf(codes.InvalidArgument, "build cache %s is missing a registry ref", kind)
	}
	if !referenceWithinRepository(ref, p.buildRepository) {
		return status.Errorf(codes.PermissionDenied, "build cache %s %q is outside dink's scoped build repository %q", kind, ref, p.buildRepository)
	}
	return nil
}

func validateCacheImportRef(ref string) error {
	if strings.TrimSpace(ref) == "" {
		return status.Error(codes.InvalidArgument, "build cache import is missing a registry ref")
	}
	if _, err := name.ParseReference(normalizeImageReference(ref), name.StrictValidation); err != nil {
		return status.Errorf(codes.InvalidArgument, "invalid build cache import reference")
	}
	return nil
}

func referenceWithinRepository(ref, base string) bool {
	reference, err := name.ParseReference(normalizeImageReference(ref), name.StrictValidation)
	if err != nil {
		return false
	}
	baseReference, err := name.ParseReference(normalizeImageReference(base), name.StrictValidation)
	if err != nil {
		return false
	}
	referenceRepo := reference.Context().Name()
	baseRepo := baseReference.Context().Name()
	return referenceRepo == baseRepo || strings.HasPrefix(referenceRepo, baseRepo+"/")
}

func parseBuildOutputTags(value string) ([]string, error) {
	if strings.TrimSpace(value) == "" {
		return nil, errors.New("no output tag was requested")
	}
	result := []string{}
	for _, part := range strings.Split(value, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		if strings.Contains(part, "@") {
			return nil, fmt.Errorf("digest-pinned output %q is not supported", part)
		}
		reference, err := name.ParseReference(normalizeImageReference(part), name.StrictValidation)
		if err != nil {
			return nil, fmt.Errorf("invalid output tag %q", part)
		}
		tag, ok := reference.(name.Tag)
		if !ok {
			return nil, fmt.Errorf("output %q is not a tag", part)
		}
		result = append(result, normalizeImageReference(tag.Name()))
	}
	if len(result) == 0 {
		return nil, errors.New("no output tag was requested")
	}
	return uniqueStrings(result), nil
}

// buildkitContentServer exposes only the read-only parts of containerd's
// content service that Buildx needs to load provenance and attestation blobs
// from a build record. Mutation RPCs (Write, Update, Delete, Abort) stay
// unimplemented so the proxy can never be used to alter the operator's
// builder content store.
type buildkitContentServer struct {
	contentapi.UnimplementedContentServer
	proxy *BuildKitProxy
}

func (s *buildkitContentServer) Info(ctx context.Context, req *contentapi.InfoRequest) (*contentapi.InfoResponse, error) {
	return s.proxy.content.Info(outgoingBuildKitContext(ctx), req)
}

func (s *buildkitContentServer) Read(req *contentapi.ReadContentRequest, stream contentapi.Content_ReadServer) error {
	upstream, err := s.proxy.content.Read(outgoingBuildKitContext(stream.Context()), req)
	if err != nil {
		return err
	}
	for {
		message, err := upstream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := stream.Send(message); err != nil {
			return err
		}
	}
}

// buildkitGatewayServer proxies Buildx Bake's LLBBridge traffic to the same
// dedicated backend. Bake uses this service for frontend gateway solves and
// metadata; the exporter rewrite still happens on Control.Solve, so gateway
// calls carry no output exporter of their own.
type buildkitGatewayServer struct {
	gwapi.UnimplementedLLBBridgeServer
	proxy *BuildKitProxy
}

func (s *buildkitGatewayServer) ResolveImageConfig(ctx context.Context, req *gwapi.ResolveImageConfigRequest) (*gwapi.ResolveImageConfigResponse, error) {
	if s.proxy.resolveLocalImage != nil {
		if resolved, ok := s.proxy.resolveLocalImage(ctx, req.Ref); ok && resolved != "" && resolved != req.Ref {
			clone := proto.Clone(req).(*gwapi.ResolveImageConfigRequest)
			clone.Ref = resolved
			req = clone
		}
	}
	return s.proxy.gateway.ResolveImageConfig(outgoingBuildKitContext(ctx), req)
}

func (s *buildkitGatewayServer) ResolveSourceMeta(ctx context.Context, req *gwapi.ResolveSourceMetaRequest) (*gwapi.ResolveSourceMetaResponse, error) {
	return s.proxy.gateway.ResolveSourceMeta(outgoingBuildKitContext(ctx), req)
}

func (s *buildkitGatewayServer) Solve(ctx context.Context, req *gwapi.SolveRequest) (*gwapi.SolveResponse, error) {
	return s.proxy.gateway.Solve(outgoingBuildKitContext(ctx), req)
}

func (s *buildkitGatewayServer) ReadFile(ctx context.Context, req *gwapi.ReadFileRequest) (*gwapi.ReadFileResponse, error) {
	return s.proxy.gateway.ReadFile(outgoingBuildKitContext(ctx), req)
}

func (s *buildkitGatewayServer) ReadDir(ctx context.Context, req *gwapi.ReadDirRequest) (*gwapi.ReadDirResponse, error) {
	return s.proxy.gateway.ReadDir(outgoingBuildKitContext(ctx), req)
}

func (s *buildkitGatewayServer) StatFile(ctx context.Context, req *gwapi.StatFileRequest) (*gwapi.StatFileResponse, error) {
	return s.proxy.gateway.StatFile(outgoingBuildKitContext(ctx), req)
}

func (s *buildkitGatewayServer) Evaluate(ctx context.Context, req *gwapi.EvaluateRequest) (*gwapi.EvaluateResponse, error) {
	return s.proxy.gateway.Evaluate(outgoingBuildKitContext(ctx), req)
}

func (s *buildkitGatewayServer) Ping(ctx context.Context, req *gwapi.PingRequest) (*gwapi.PongResponse, error) {
	return s.proxy.gateway.Ping(outgoingBuildKitContext(ctx), req)
}

func (s *buildkitGatewayServer) Return(ctx context.Context, req *gwapi.ReturnRequest) (*gwapi.ReturnResponse, error) {
	return s.proxy.gateway.Return(outgoingBuildKitContext(ctx), req)
}

func (s *buildkitGatewayServer) Inputs(ctx context.Context, req *gwapi.InputsRequest) (*gwapi.InputsResponse, error) {
	return s.proxy.gateway.Inputs(outgoingBuildKitContext(ctx), req)
}

func (s *buildkitGatewayServer) NewContainer(ctx context.Context, req *gwapi.NewContainerRequest) (*gwapi.NewContainerResponse, error) {
	return s.proxy.gateway.NewContainer(outgoingBuildKitContext(ctx), req)
}

func (s *buildkitGatewayServer) ReleaseContainer(ctx context.Context, req *gwapi.ReleaseContainerRequest) (*gwapi.ReleaseContainerResponse, error) {
	return s.proxy.gateway.ReleaseContainer(outgoingBuildKitContext(ctx), req)
}

func (s *buildkitGatewayServer) Warn(ctx context.Context, req *gwapi.WarnRequest) (*gwapi.WarnResponse, error) {
	return s.proxy.gateway.Warn(outgoingBuildKitContext(ctx), req)
}

func (s *buildkitGatewayServer) ExecProcess(stream grpc.BidiStreamingServer[gwapi.ExecMessage, gwapi.ExecMessage]) error {
	ctx, cancel := s.proxy.streamContext(stream.Context())
	defer cancel()
	upstream, err := s.proxy.gateway.ExecProcess(outgoingBuildKitContext(ctx))
	if err != nil {
		return err
	}
	errCh := make(chan error, 2)
	go func() {
		for {
			message, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				_ = upstream.CloseSend()
				errCh <- nil
				return
			}
			if err != nil {
				errCh <- err
				return
			}
			if err := upstream.Send(message); err != nil {
				errCh <- err
				return
			}
		}
	}()
	go func() {
		for {
			message, err := upstream.Recv()
			if errors.Is(err, io.EOF) {
				errCh <- nil
				return
			}
			if err != nil {
				errCh <- err
				return
			}
			if err := stream.Send(message); err != nil {
				errCh <- err
				return
			}
		}
	}()
	return <-errCh
}

// singleConnListener adapts a hijacked connection to grpc.Server. Accept
// returns the connection once; after the gRPC transport closes it, Accept
// unblocks so Serve can return.
type singleConnListener struct {
	mu       sync.Mutex
	conn     net.Conn
	wrapped  net.Conn
	accepted bool
	done     chan struct{}
	once     sync.Once
}

func newSingleConnListener(conn net.Conn) *singleConnListener {
	listener := &singleConnListener{conn: conn, done: make(chan struct{})}
	listener.wrapped = &notifyCloseConn{Conn: conn, notify: listener.signal}
	return listener
}

func (l *singleConnListener) signal() {
	l.once.Do(func() { close(l.done) })
}

func (l *singleConnListener) Accept() (net.Conn, error) {
	l.mu.Lock()
	if !l.accepted {
		l.accepted = true
		connection := l.wrapped
		l.mu.Unlock()
		return connection, nil
	}
	l.mu.Unlock()
	<-l.done
	return nil, net.ErrClosed
}

func (l *singleConnListener) Close() error {
	l.signal()
	return l.conn.Close()
}

func (l *singleConnListener) Addr() net.Addr { return l.conn.LocalAddr() }

type notifyCloseConn struct {
	net.Conn
	notify func()
}

func (c *notifyCloseConn) Close() error {
	c.notify()
	return c.Conn.Close()
}

func (c *notifyCloseConn) CloseWrite() error {
	if closer, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return closer.CloseWrite()
	}
	return nil
}

// rawFrame carries one already-encoded protobuf frame for an unknown BuildKit
// method. It deliberately bypasses protobuf reflection: dink has no generated
// message type for methods added by a newer builder, and re-encoding through a
// synthetic message would drop or corrupt fields.
type rawFrame struct {
	data []byte
}

func (f *rawFrame) Reset()         {}
func (f *rawFrame) String() string { return "raw BuildKit frame" }
func (f *rawFrame) ProtoMessage()  {}

// flexibleProtoCodec keeps generated protobuf handlers working while allowing
// unknown methods to be forwarded byte-for-byte. It is installed on the local
// gRPC server and passed explicitly to the upstream NewStream call.
type flexibleProtoCodec struct{}

func (flexibleProtoCodec) Name() string { return "proto" }

func (flexibleProtoCodec) Marshal(value any) ([]byte, error) {
	if frame, ok := value.(*rawFrame); ok {
		return frame.data, nil
	}
	message, ok := value.(proto.Message)
	if !ok {
		return nil, fmt.Errorf("BuildKit proxy codec cannot marshal %T", value)
	}
	return proto.Marshal(message)
}

func (flexibleProtoCodec) Unmarshal(data []byte, value any) error {
	if frame, ok := value.(*rawFrame); ok {
		frame.data = append(frame.data[:0], data...)
		return nil
	}
	message, ok := value.(proto.Message)
	if !ok {
		return fmt.Errorf("BuildKit proxy codec cannot unmarshal into %T", value)
	}
	return proto.Unmarshal(data, message)
}

// forwardUnknown proxies one unknown BuildKit service or method to the same
// UID-verified backend connection used by the known methods. Known services
// are still registered above, so their explicit policies (Solve rewrite,
// read-only content access, session ownership) run before this fallback.
func (p *BuildKitProxy) forwardUnknown(server grpc.ServerStream) error {
	method, ok := grpc.MethodFromServerStream(server)
	if !ok {
		return status.Error(codes.Internal, "missing gRPC method for unknown BuildKit call")
	}
	ctx := outgoingBuildKitContext(server.Context())
	upstream, err := p.conn.NewStream(ctx, &grpc.StreamDesc{ClientStreams: true, ServerStreams: true}, method, grpc.ForceCodec(flexibleProtoCodec{}))
	if err != nil {
		return err
	}
	return bridgeRawStream(server, upstream)
}

// bridgeRawStream copies already-encoded frames and status metadata in both
// directions between a local gRPC handler and an upstream client stream. It is
// shared by unknown BuildKit service forwarding and the /session relay.
func bridgeRawStream(server grpc.ServerStream, upstream grpc.ClientStream) error {
	sendResults := make(chan error, 1)
	recvResults := make(chan error, 1)
	go func() {
		for {
			var frame rawFrame
			if err := server.RecvMsg(&frame); err != nil {
				if errors.Is(err, io.EOF) {
					_ = upstream.CloseSend()
					sendResults <- nil
					return
				}
				sendResults <- err
				return
			}
			if err := upstream.SendMsg(&frame); err != nil {
				sendResults <- err
				return
			}
		}
	}()
	go func() {
		copyTrailers := func() {
			if trailer := upstream.Trailer(); len(trailer) > 0 {
				server.SetTrailer(trailer)
			}
		}
		header, err := upstream.Header()
		if err != nil && !errors.Is(err, io.EOF) {
			copyTrailers()
			recvResults <- err
			return
		}
		if len(header) > 0 {
			if err := server.SetHeader(header); err != nil {
				recvResults <- err
				return
			}
		}
		for {
			var frame rawFrame
			if err := upstream.RecvMsg(&frame); err != nil {
				if errors.Is(err, io.EOF) {
					copyTrailers()
					recvResults <- nil
					return
				}
				// gRPC carries trailers alongside non-OK statuses too. Copy them
				// before surfacing the error so clients see the backend's real
				// failure metadata rather than only dink's wrapper status.
				copyTrailers()
				recvResults <- err
				return
			}
			if err := server.SendMsg(&frame); err != nil {
				recvResults <- err
				return
			}
		}
	}()
	// The server-to-client direction owns termination. Returning when the
	// backend ends (even before the client half-closes) cancels the handler
	// stream and unblocks the client-direction RecvMsg goroutine.
	select {
	case err := <-recvResults:
		return err
	case err := <-sendResults:
		if err != nil {
			return err
		}
		return <-recvResults
	}
}
