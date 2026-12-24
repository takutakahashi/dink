package engine

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/name"
	reg "github.com/google/go-containerregistry/pkg/registry"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/static"
	"github.com/google/go-containerregistry/pkg/v1/types"
	controlapi "github.com/moby/buildkit/api/services/control"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// A managed builder pushes to a builder-visible alias of the scoped repository
// that the daemon generally cannot reach. The tag/digest binding must instead
// be verified through the runtime-visible alias using runtime pull options.
func TestVerifyBuiltTagUsesRuntimeRepositoryAlias(t *testing.T) {
	server := httptest.NewServer(reg.New())
	defer server.Close()
	runtimeHost := strings.TrimPrefix(server.URL, "http://")
	runtimeRepository := runtimeHost + "/dink/runtime/repo"

	layer := static.NewLayer([]byte("verify-proof\n"), types.OCILayer)
	image, err := mutate.AppendLayers(empty.Image, layer)
	if err != nil {
		t.Fatal(err)
	}
	pushed, err := name.NewTag(runtimeRepository+":dinkbuild-proof", name.Insecure)
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.Write(pushed, image); err != nil {
		t.Fatal(err)
	}
	manifest, err := image.Digest()
	if err != nil {
		t.Fatal(err)
	}

	// The builder address is intentionally unroutable: verification must not
	// depend on reaching it from the daemon host.
	unreachableBuilder := "10.255.255.1:9/dink/builder/repo"
	engine, _, _ := newTestEngine(t, func(cfg *Config) {
		cfg.RegistryRuntime = runtimeRepository
		cfg.RegistryAllowHTTP = true
	})
	engine.buildkit = &BuildKitProxy{buildRepository: unreachableBuilder, runtimeRepository: runtimeRepository}
	engine.buildRuntimeRepository = runtimeRepository

	digest, err := engine.verifyBuiltTag(context.Background(), unreachableBuilder+":dinkbuild-proof")
	if err != nil {
		t.Fatalf("verifyBuiltTag: %v", err)
	}
	if digest != manifest.String() {
		t.Fatalf("digest = %s, want %s", digest, manifest.String())
	}
}

// Solve must not publish Docker aliases when the runtime repository resolves
// the scoped tag to a different manifest than the builder reported.
func TestBuildKitSolveRejectsBuiltTagDigestMismatch(t *testing.T) {
	backend, _, backendAddress := startFakeBuildKit(t)
	registered := make(chan struct{}, 1)
	proxy, err := NewBuildKitProxy(context.Background(), BuildKitOptions{
		Endpoint:          "h2c://" + backendAddress,
		BuildRepository:   "127.0.0.1:5000/dink/build",
		RuntimeRepository: "127.0.0.1:5001/dink/runtime",
		OnBuild: func(context.Context, []string, string, string, []byte) error {
			registered <- struct{}{}
			return nil
		},
		VerifyBuiltTag: func(context.Context, string) (string, error) {
			return "sha256:" + strings.Repeat("c", 64), nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()
	_ = backend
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
	_, err = controlapi.NewControlClient(connection).Solve(ctx, &controlapi.SolveRequest{
		Frontend:  "dockerfile.v0",
		Exporters: []*controlapi.Exporter{{Type: "moby", Attrs: map[string]string{"name": "app"}}},
	})
	if status.Code(err) != codes.Internal || !strings.Contains(err.Error(), "registry stored the scoped build tag") {
		t.Fatalf("Solve error = %v, want an Internal tag/digest mismatch", err)
	}
	select {
	case <-registered:
		t.Fatal("OnBuild registered an image even though the tag digest did not match")
	default:
	}
}
