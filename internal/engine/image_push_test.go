package engine

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/name"
	reg "github.com/google/go-containerregistry/pkg/registry"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/static"
	"github.com/google/go-containerregistry/pkg/v1/types"
)

func TestImagePushResolvesTagQueryAndNestedRepository(t *testing.T) {
	server := httptest.NewServer(reg.New())
	defer server.Close()
	host := strings.TrimPrefix(server.URL, "http://")

	layer := static.NewLayer([]byte("push-proof\n"), types.OCILayer)
	image, err := mutate.AppendLayers(empty.Image, layer)
	if err != nil {
		t.Fatal(err)
	}
	config, err := image.ConfigFile()
	if err != nil {
		t.Fatal(err)
	}
	config.Created = v1.Time{Time: time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)}
	config.Architecture = "amd64"
	config.OS = "linux"
	config.Config.Cmd = []string{"/push-proof"}
	image, err = mutate.ConfigFile(image, config)
	if err != nil {
		t.Fatal(err)
	}
	sourceTag, err := name.NewTag(host + "/source/nested:proof")
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.Write(sourceTag, image); err != nil {
		t.Fatal(err)
	}
	manifest, err := image.Digest()
	if err != nil {
		t.Fatal(err)
	}
	configName, err := image.ConfigName()
	if err != nil {
		t.Fatal(err)
	}
	rawConfig, err := image.RawConfigFile()
	if err != nil {
		t.Fatal(err)
	}

	engine, _, _ := newTestEngine(t, nil)
	engine.routes()
	record := ImageRecord{
		ID: "sha256:" + configName.Hex, Ref: host + "/dest/nested:revision",
		RepoTags:    []string{host + "/dest/nested:revision"},
		DigestRef:   host + "/source/nested@" + manifest.String(),
		RepoDigests: []string{host + "/source/nested@" + manifest.String()},
		Config:      rawConfig, Architecture: "amd64", OS: "linux",
	}
	if err := engine.upsertImage(context.Background(), record); err != nil {
		t.Fatal(err)
	}

	// Docker CLI sends the repository path without the tag and puts a
	// non-latest tag in the query string. The reference contains a registry
	// port and nested repository path, so this also covers the multi-segment
	// route dispatch.
	request := httptest.NewRequest(http.MethodPost, "/v1.53/images/"+host+"/dest/nested/push?tag=revision", nil)
	response := httptest.NewRecorder()
	engine.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("push returned %d: %s", response.Code, response.Body.String())
	}
	if !strings.Contains(response.Body.String(), manifest.String()) {
		t.Fatalf("push response does not report the manifest digest: %s", response.Body.String())
	}

	destination, err := name.NewTag(host + "/dest/nested:revision")
	if err != nil {
		t.Fatal(err)
	}
	pushed, err := remote.Image(destination)
	if err != nil {
		t.Fatalf("pushed image is not readable from the registry: %v", err)
	}
	pushedDigest, err := pushed.Digest()
	if err != nil {
		t.Fatal(err)
	}
	if pushedDigest != manifest {
		t.Fatalf("pushed digest = %s, want %s", pushedDigest, manifest)
	}
	layers, err := pushed.Layers()
	if err != nil {
		t.Fatal(err)
	}
	if len(layers) != 1 {
		t.Fatalf("pushed image has %d layers, want 1", len(layers))
	}
	reader, err := layers[0].Compressed()
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
}
