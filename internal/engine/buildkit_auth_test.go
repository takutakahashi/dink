package engine

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"strings"
	"sync"
	"testing"

	sessionauth "github.com/moby/buildkit/session/auth"
	"golang.org/x/crypto/nacl/sign"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	core "k8s.io/api/core/v1"
)

type fakeSessionAuthClient struct {
	mu sync.Mutex

	credentials    *sessionauth.CredentialsResponse
	credentialsErr error
	authority      *sessionauth.GetTokenAuthorityResponse
	authorityErr   error
	fetchToken     *sessionauth.FetchTokenResponse
	fetchTokenErr  error
	verifyToken    *sessionauth.VerifyTokenAuthorityResponse
	verifyTokenErr error

	calls []string
	hosts []string
}

func (f *fakeSessionAuthClient) record(method, host string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, method)
	f.hosts = append(f.hosts, host)
}

func (f *fakeSessionAuthClient) Credentials(_ context.Context, in *sessionauth.CredentialsRequest, _ ...grpc.CallOption) (*sessionauth.CredentialsResponse, error) {
	f.record("credentials", in.Host)
	return f.credentials, f.credentialsErr
}

func (f *fakeSessionAuthClient) FetchToken(_ context.Context, in *sessionauth.FetchTokenRequest, _ ...grpc.CallOption) (*sessionauth.FetchTokenResponse, error) {
	f.record("fetch-token", in.Host)
	return f.fetchToken, f.fetchTokenErr
}

func (f *fakeSessionAuthClient) GetTokenAuthority(_ context.Context, in *sessionauth.GetTokenAuthorityRequest, _ ...grpc.CallOption) (*sessionauth.GetTokenAuthorityResponse, error) {
	f.record("token-authority", in.Host)
	return f.authority, f.authorityErr
}

func (f *fakeSessionAuthClient) VerifyTokenAuthority(_ context.Context, in *sessionauth.VerifyTokenAuthorityRequest, _ ...grpc.CallOption) (*sessionauth.VerifyTokenAuthorityResponse, error) {
	f.record("verify-token-authority", in.Host)
	return f.verifyToken, f.verifyTokenErr
}

func (f *fakeSessionAuthClient) called(method string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	count := 0
	for _, call := range f.calls {
		if call == method {
			count++
		}
	}
	return count
}

func newTestBuildKitProxy(t *testing.T, auth *RegistryAuth) *BuildKitProxy {
	t.Helper()
	pushAuth, err := newBuildKitPushAuth("registry.example:5000", auth)
	if err != nil {
		t.Fatal(err)
	}
	return &BuildKitProxy{pushAuth: pushAuth}
}

func TestBuildKitSessionAuthClientCredentialsTakePrecedence(t *testing.T) {
	proxy := newTestBuildKitProxy(t, &RegistryAuth{Username: "operator", Password: "operator-secret"})
	client := &fakeSessionAuthClient{
		credentials: &sessionauth.CredentialsResponse{Username: "client", Secret: "client-secret"},
		authority:   &sessionauth.GetTokenAuthorityResponse{PublicKey: []byte("client-public-key")},
		fetchToken:  &sessionauth.FetchTokenResponse{Token: "client-token", ExpiresIn: 90},
		verifyToken: &sessionauth.VerifyTokenAuthorityResponse{Signed: []byte("client-signed")},
	}
	ctx := context.Background()

	credentials, err := proxy.sessionCredentials(ctx, client, &sessionauth.CredentialsRequest{Host: "registry.example:5000"})
	if err != nil || credentials.Username != "client" || credentials.Secret != "client-secret" {
		t.Fatalf("client credentials were not preserved: %#v, %v", credentials, err)
	}
	authority, fallback, err := proxy.sessionTokenAuthority(ctx, client, &sessionauth.GetTokenAuthorityRequest{Host: "registry.example:5000"})
	if err != nil || fallback || string(authority.PublicKey) != "client-public-key" {
		t.Fatalf("client token authority was not preserved: %#v, fallback=%v, %v", authority, fallback, err)
	}
	token, err := proxy.sessionFetchToken(ctx, client, &sessionauth.FetchTokenRequest{Host: "registry.example:5000"}, false)
	if err != nil || token.Token != "client-token" {
		t.Fatalf("client token was not preserved: %#v, %v", token, err)
	}
	verify, err := proxy.sessionVerifyTokenAuthority(ctx, client, &sessionauth.VerifyTokenAuthorityRequest{Host: "registry.example:5000"}, false)
	if err != nil || string(verify.Signed) != "client-signed" {
		t.Fatalf("client token verification was not preserved: %#v, %v", verify, err)
	}
	if client.called("credentials") != 2 {
		t.Fatalf("client credential checks = %d, want 2", client.called("credentials"))
	}
	for _, method := range []string{"token-authority", "fetch-token", "verify-token-authority"} {
		if client.called(method) != 1 {
			t.Fatalf("client method %s calls = %d, want 1", method, client.called(method))
		}
	}
}

func TestBuildKitSessionAuthFallsBackOnlyForConfiguredRegistry(t *testing.T) {
	proxy := newTestBuildKitProxy(t, &RegistryAuth{Username: "operator", Password: "operator-secret"})
	client := &fakeSessionAuthClient{credentials: &sessionauth.CredentialsResponse{}}
	ctx := context.Background()

	credentials, err := proxy.sessionCredentials(ctx, client, &sessionauth.CredentialsRequest{Host: "registry.example:5000"})
	if err != nil || credentials.Username != "operator" || credentials.Secret != "operator-secret" {
		t.Fatalf("operator credentials fallback = %#v, %v", credentials, err)
	}
	if _, fallback, err := proxy.sessionTokenAuthority(ctx, client, &sessionauth.GetTokenAuthorityRequest{Host: "registry.example:5000"}); fallback || status.Code(err) != codes.Unimplemented {
		t.Fatalf("basic-auth token authority = %v, want Unimplemented", err)
	}
	if client.called("token-authority") != 0 || client.called("fetch-token") != 0 || client.called("verify-token-authority") != 0 {
		t.Fatalf("fallback unexpectedly called client token methods: %#v", client.calls)
	}

	// A different registry is passed through unchanged and never receives the
	// operator's configured-registry credentials.
	other := &fakeSessionAuthClient{credentials: &sessionauth.CredentialsResponse{Username: "other-client", Secret: "other-secret"}}
	credentials, err = proxy.sessionCredentials(ctx, other, &sessionauth.CredentialsRequest{Host: "other.example:5000"})
	if err != nil || credentials.Username != "other-client" || credentials.Secret != "other-secret" {
		t.Fatalf("other registry credentials = %#v, %v", credentials, err)
	}
	if other.called("credentials") != 1 {
		t.Fatalf("other registry calls = %#v", other.calls)
	}
}

func TestBuildKitSessionAuthFallbackHandlesUnimplementedClient(t *testing.T) {
	proxy := newTestBuildKitProxy(t, &RegistryAuth{IdentityToken: "operator-identity-token"})
	client := &fakeSessionAuthClient{credentialsErr: status.Error(codes.Unimplemented, "no auth provider")}
	ctx := context.Background()

	credentials, err := proxy.sessionCredentials(ctx, client, &sessionauth.CredentialsRequest{Host: "registry.example:5000"})
	if err != nil || credentials.Username != "" || credentials.Secret != "operator-identity-token" {
		t.Fatalf("identity-token fallback = %#v, %v", credentials, err)
	}
	if _, fallback, err := proxy.sessionTokenAuthority(ctx, client, &sessionauth.GetTokenAuthorityRequest{Host: "registry.example:5000"}); fallback || status.Code(err) != codes.Unimplemented {
		t.Fatalf("identity-token token authority = %v, want Unimplemented", err)
	}
}

func TestBuildKitSessionAuthStaticRegistryTokenUsesOwnAuthority(t *testing.T) {
	proxy := newTestBuildKitProxy(t, &RegistryAuth{RegistryToken: "static-registry-token"})
	client := &fakeSessionAuthClient{credentials: &sessionauth.CredentialsResponse{}}
	ctx := context.Background()

	authority, fallback, err := proxy.sessionTokenAuthority(ctx, client, &sessionauth.GetTokenAuthorityRequest{Host: "registry.example:5000"})
	if err != nil || !fallback || len(authority.PublicKey) != 32 {
		t.Fatalf("operator token authority = %#v, %v", authority, err)
	}
	token, err := proxy.sessionFetchToken(ctx, client, &sessionauth.FetchTokenRequest{Host: "registry.example:5000"}, true)
	if err != nil || token.Token != "static-registry-token" {
		t.Fatalf("operator static token = %#v, %v", token, err)
	}
	payload := []byte("payload-to-sign")
	verify, err := proxy.sessionVerifyTokenAuthority(ctx, client, &sessionauth.VerifyTokenAuthorityRequest{Host: "registry.example:5000", Payload: payload}, true)
	if err != nil {
		t.Fatal(err)
	}
	var public [32]byte
	copy(public[:], authority.PublicKey)
	decoded, ok := sign.Open(nil, verify.Signed, &public)
	if !ok || string(decoded) != string(payload) {
		t.Fatalf("operator signature did not verify: %q", decoded)
	}
	if client.called("token-authority") != 0 || client.called("fetch-token") != 0 || client.called("verify-token-authority") != 0 {
		t.Fatalf("static token fallback called client token methods: %#v", client.calls)
	}
}

func TestNewBuildKitPushAuthValidatesScopeAndCredentials(t *testing.T) {
	if _, err := newBuildKitPushAuth("registry.example:5000", &RegistryAuth{Username: "user", ServerAddress: "other.example:5000"}); err == nil || !strings.Contains(err.Error(), "not the configured builder registry") {
		t.Fatalf("mismatched registry error = %v", err)
	}
	if _, err := newBuildKitPushAuth("registry.example:5000", &RegistryAuth{Password: "only-password"}); err == nil || !strings.Contains(err.Error(), "username, identity token, or registry token") {
		t.Fatalf("password-only credentials error = %v", err)
	}
	pushAuth, err := newBuildKitPushAuth("https://registry.example:5000/team", &RegistryAuth{Username: "user", Password: "secret", ServerAddress: "registry.example:5000/"})
	if err != nil {
		t.Fatal(err)
	}
	if !pushAuth.matches("registry.example:5000") || pushAuth.matches("registry.example") {
		t.Fatalf("push auth host matching is not authority-scoped: %#v", pushAuth)
	}
}

func TestRegistryAuthFromDockerConfig(t *testing.T) {
	basicAuth := base64.StdEncoding.EncodeToString([]byte("encoded-user:encoded-password"))
	cases := []struct {
		name     string
		document map[string]any
		host     string
		check    func(*RegistryAuth) bool
		wantErr  string
	}{
		{
			name: "username and password",
			document: map[string]any{"auths": map[string]any{
				"https://registry.example:5000/v1/": map[string]any{"username": "user", "password": "secret"},
			}},
			host: "registry.example:5000",
			check: func(auth *RegistryAuth) bool {
				return auth.Username == "user" && auth.Password == "secret" && auth.ServerAddress == "registry.example:5000"
			},
		},
		{
			name: "base64 auth",
			document: map[string]any{"auths": map[string]any{
				"registry.example:5000": map[string]any{"auth": basicAuth},
			}},
			host: "registry.example:5000",
			check: func(auth *RegistryAuth) bool {
				return auth.Username == "encoded-user" && auth.Password == "encoded-password"
			},
		},
		{
			name: "identity token",
			document: map[string]any{"auths": map[string]any{
				"registry.example:5000": map[string]any{"identitytoken": "identity"},
			}},
			host: "registry.example:5000",
			check: func(auth *RegistryAuth) bool {
				return auth.IdentityToken == "identity"
			},
		},
		{
			name: "registry token",
			document: map[string]any{"auths": map[string]any{
				"registry.example:5000": map[string]any{"registrytoken": "registry-token"},
			}},
			host: "registry.example:5000",
			check: func(auth *RegistryAuth) bool {
				return auth.RegistryToken == "registry-token"
			},
		},
		{
			name:     "credentials helper rejected",
			document: map[string]any{"auths": map[string]any{}, "credsStore": "desktop"},
			host:     "registry.example:5000",
			wantErr:  "credential helpers are not supported",
		},
		{
			name: "host not found",
			document: map[string]any{"auths": map[string]any{
				"other.example:5000": map[string]any{"username": "user", "password": "secret"},
			}},
			host:    "registry.example:5000",
			wantErr: "has no credentials",
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			data, err := json.Marshal(test.document)
			if err != nil {
				t.Fatal(err)
			}
			auth, err := registryAuthFromDockerConfig(data, test.host)
			if test.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), test.wantErr) {
					t.Fatalf("error = %v, want %q", err, test.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !test.check(auth) {
				t.Fatalf("auth = %#v", auth)
			}
		})
	}

	for name, data := range map[string][]byte{
		"empty":     nil,
		"malformed": []byte("{"),
		"no auths":  []byte(`{"auths":{}}`),
		"oversized": make([]byte, maxRegistryAuthFileBytes+1),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := registryAuthFromDockerConfig(data, "registry.example:5000"); err == nil {
				t.Fatal("invalid docker config was accepted")
			}
		})
	}
}

func TestManagedBuildKitPodDoesNotMountPushSecret(t *testing.T) {
	ctx := context.Background()
	e, _, _ := newTestEngine(t, nil)
	podMeta := e.metadata("buildkit", "builder")
	cfg := managedBuildKitConfig{
		Image: "moby/buildkit:v0.26.1-rootless", PushSecret: "operator-push-credentials",
		RegistryAuthority: "registry.example:5000", RegistryHost: "registry.example", RegistryPort: 5000,
	}
	pod, err := e.ensureManagedBuildKitPod(ctx, podMeta, cfg, &core.SeccompProfile{Type: core.SeccompProfileTypeRuntimeDefault}, nil, "test-config")
	if err != nil {
		t.Fatal(err)
	}
	for _, volume := range pod.Spec.Volumes {
		if volume.Secret != nil || volume.Name == "push-auth" {
			t.Fatalf("builder Pod received an operator Secret volume: %#v", volume)
		}
	}
	container := pod.Spec.Containers[0]
	for _, mount := range container.VolumeMounts {
		if mount.Name == "push-auth" || mount.MountPath == "/home/user/.docker" {
			t.Fatalf("builder Pod received a push credential mount: %#v", mount)
		}
	}
	for _, env := range container.Env {
		if env.Name == "DOCKER_CONFIG" {
			t.Fatalf("builder Pod received DOCKER_CONFIG: %#v", env)
		}
	}
}

func TestRegistryAuthFromDockerConfigRejectsEmptyHost(t *testing.T) {
	data := []byte(`{"auths":{"registry.example:5000":{"username":"user","password":"secret"}}}`)
	if _, err := registryAuthFromDockerConfig(data, "  "); err == nil || !strings.Contains(err.Error(), "requires a registry host") {
		t.Fatalf("empty host error = %v", err)
	}
}

var _ sessionauth.AuthClient = (*fakeSessionAuthClient)(nil)
