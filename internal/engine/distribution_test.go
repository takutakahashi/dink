package engine

import (
	"context"
	"encoding/json"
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

func distributionTestImage(t *testing.T, architecture string) v1.Image {
	t.Helper()
	layer := static.NewLayer([]byte("distribution-"+architecture), types.OCILayer)
	image, err := mutate.AppendLayers(empty.Image, layer)
	if err != nil {
		t.Fatal(err)
	}
	config, err := image.ConfigFile()
	if err != nil {
		t.Fatal(err)
	}
	config.OS = "linux"
	config.Architecture = architecture
	config.Created = v1.Time{Time: time.Now().UTC()}
	image, err = mutate.ConfigFile(image, config)
	if err != nil {
		t.Fatal(err)
	}
	return image
}

func TestDistributionInspectReportsIndexDigestAndPlatforms(t *testing.T) {
	server := httptest.NewServer(reg.New())
	defer server.Close()
	host := strings.TrimPrefix(server.URL, "http://")

	index := mutate.AppendManifests(empty.Index,
		mutate.IndexAddendum{Add: distributionTestImage(t, "amd64"), Descriptor: v1.Descriptor{Platform: &v1.Platform{OS: "linux", Architecture: "amd64"}}},
		mutate.IndexAddendum{Add: distributionTestImage(t, "arm64"), Descriptor: v1.Descriptor{Platform: &v1.Platform{OS: "linux", Architecture: "arm64", Variant: "v8"}}},
	)
	tag, err := name.NewTag(host + "/dink/distribution:latest")
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.WriteIndex(tag, index); err != nil {
		t.Fatal(err)
	}
	manifestDigest, err := index.Digest()
	if err != nil {
		t.Fatal(err)
	}

	engine, _, _ := newTestEngine(t, nil)
	if err := engine.upsertImage(context.Background(), ImageRecord{
		ID:  "sha256:4444444444444444444444444444444444444444444444444444444444444444",
		Ref: tag.Name(), RepoTags: []string{tag.Name()},
		DigestRef:   host + "/dink/distribution@" + manifestDigest.String(),
		RepoDigests: []string{host + "/dink/distribution@" + manifestDigest.String()},
		OS:          "linux", Architecture: "amd64", Created: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	engine.imageRoutes()
	request := httptest.NewRequest(http.MethodGet, "/distribution/"+tag.Name()+"/json", nil)
	response := httptest.NewRecorder()
	engine.mux.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("distribution inspect returned %d: %s", response.Code, response.Body.String())
	}
	var result struct {
		Descriptor struct {
			MediaType string `json:"mediaType"`
			Digest    string `json:"digest"`
			Size      int64  `json:"size"`
		} `json:"Descriptor"`
		Platforms []struct {
			OS           string `json:"os"`
			Architecture string `json:"architecture"`
			Variant      string `json:"variant"`
		} `json:"Platforms"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if result.Descriptor.Digest != manifestDigest.String() {
		t.Errorf("descriptor digest = %q, want %s", result.Descriptor.Digest, manifestDigest)
	}
	if result.Descriptor.MediaType == "" || result.Descriptor.Size == 0 {
		t.Errorf("descriptor = %#v", result.Descriptor)
	}
	if len(result.Platforms) != 2 {
		t.Fatalf("platforms = %#v", result.Platforms)
	}
	got := map[string]string{}
	for _, platform := range result.Platforms {
		got[platform.Architecture] = platform.Variant
	}
	if _, ok := got["amd64"]; !ok {
		t.Errorf("amd64 platform missing: %#v", result.Platforms)
	}
	if got["arm64"] != "v8" {
		t.Errorf("arm64 variant = %q, want v8", got["arm64"])
	}
}

func TestDistributionInspectUnknownImageIsNotFound(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	engine.imageRoutes()
	request := httptest.NewRequest(http.MethodGet, "/distribution/missing/image:latest/json", nil)
	response := httptest.NewRecorder()
	engine.mux.ServeHTTP(response, request)
	if response.Code != http.StatusNotFound {
		t.Fatalf("unknown distribution inspect returned %d: %s", response.Code, response.Body.String())
	}
}
