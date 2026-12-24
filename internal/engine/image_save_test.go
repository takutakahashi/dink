package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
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
	"github.com/google/go-containerregistry/pkg/v1/tarball"
	"github.com/google/go-containerregistry/pkg/v1/types"
)

func TestImageSaveFetchesImmutableDigestAndStreamsDockerArchive(t *testing.T) {
	server := httptest.NewServer(reg.New())
	defer server.Close()
	host := strings.TrimPrefix(server.URL, "http://")
	layer := static.NewLayer([]byte("image-save-proof\n"), types.OCILayer)
	image, err := mutate.AppendLayers(empty.Image, layer)
	if err != nil {
		t.Fatal(err)
	}
	config, err := image.ConfigFile()
	if err != nil {
		t.Fatal(err)
	}
	config.Created = v1.Time{Time: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	config.Architecture = "amd64"
	config.OS = "linux"
	config.Config.Cmd = []string{"/image-save-proof"}
	image, err = mutate.ConfigFile(image, config)
	if err != nil {
		t.Fatal(err)
	}
	rawConfig, err := image.RawConfigFile()
	if err != nil {
		t.Fatal(err)
	}
	sourceTag, err := name.NewTag(host + "/stored:proof")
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

	engine, _, _ := newTestEngine(t, nil)
	record := ImageRecord{
		ID: "sha256:" + configName.Hex, Ref: "example.test/saved:1.0",
		DigestRef:   host + "/stored@" + manifest.String(),
		RepoTags:    []string{"example.test/saved:1.0"},
		RepoDigests: []string{host + "/stored@" + manifest.String()},
		Created:     config.Created.Time, Architecture: config.Architecture, OS: config.OS,
		Config: rawConfig, Size: 19,
	}
	if err := engine.upsertImage(context.Background(), record); err != nil {
		t.Fatal(err)
	}

	request := httptest.NewRequest(http.MethodGet, "/images/get?names=example.test/saved:1.0", nil)
	response := httptest.NewRecorder()
	if err := engine.saveImages(response, request); err != nil {
		t.Fatalf("saveImages: %v", err)
	}
	if response.Code != http.StatusOK || response.Header().Get("Content-Type") != "application/x-tar" {
		t.Fatalf("save returned %d %q", response.Code, response.Header().Get("Content-Type"))
	}
	file, err := os.CreateTemp(t.TempDir(), "dink-save-*.tar")
	if err != nil {
		t.Fatal(err)
	}
	path := file.Name()
	if _, err := io.Copy(file, bytes.NewReader(response.Body.Bytes())); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	savedTag, err := name.NewTag("example.test/saved:1.0")
	if err != nil {
		t.Fatal(err)
	}
	restored, err := tarball.ImageFromPath(path, &savedTag)
	if err != nil {
		t.Fatalf("read saved Docker archive: %v", err)
	}
	restoredConfig, err := restored.RawConfigFile()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(restoredConfig, rawConfig) {
		t.Fatal("saved archive config differs from the registry image config")
	}

	engine.imageRoutes()
	byNameRequest := httptest.NewRequest(http.MethodGet, "/images/example.test/saved:1.0/get", nil)
	byNameResponse := httptest.NewRecorder()
	engine.mux.ServeHTTP(byNameResponse, byNameRequest)
	if byNameResponse.Code != http.StatusOK || byNameResponse.Header().Get("Content-Type") != "application/x-tar" {
		t.Fatalf("GET /images/{name}/get returned %d %q", byNameResponse.Code, byNameResponse.Header().Get("Content-Type"))
	}
	if byNameResponse.Body.Len() == 0 {
		t.Fatal("GET /images/{name}/get returned an empty archive")
	}
	restoredLayers, err := restored.Layers()
	if err != nil || len(restoredLayers) != 1 {
		t.Fatalf("saved archive layers = %d, %v", len(restoredLayers), err)
	}
	contents, err := restoredLayers[0].Uncompressed()
	if err != nil {
		t.Fatal(err)
	}
	defer contents.Close()
	data, err := io.ReadAll(contents)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "image-save-proof\n" {
		t.Fatalf("saved layer content = %q", data)
	}

	archiveBytes := response.Body.Bytes()
	var layout struct {
		Version string `json:"imageLayoutVersion"`
	}
	if err := json.Unmarshal(readTarMember(t, archiveBytes, "oci-layout"), &layout); err != nil {
		t.Fatalf("decode OCI layout: %v", err)
	}
	if layout.Version != ociLayoutVersion {
		t.Fatalf("OCI layout version = %q", layout.Version)
	}
	var index struct {
		SchemaVersion int             `json:"schemaVersion"`
		Manifests     []v1.Descriptor `json:"manifests"`
	}
	if err := json.Unmarshal(readTarMember(t, archiveBytes, "index.json"), &index); err != nil {
		t.Fatalf("decode OCI index: %v", err)
	}
	if index.SchemaVersion != 2 || len(index.Manifests) != 1 {
		t.Fatalf("OCI index = schema %d, manifests %d", index.SchemaVersion, len(index.Manifests))
	}
	rawManifest, err := image.RawManifest()
	if err != nil {
		t.Fatal(err)
	}
	descriptor := index.Manifests[0]
	if descriptor.Digest != manifest || descriptor.Size != int64(len(rawManifest)) {
		t.Fatalf("OCI manifest descriptor = %s/%d, want %s/%d", descriptor.Digest, descriptor.Size, manifest, len(rawManifest))
	}
	if descriptor.Annotations[ociRefNameAnnotation] != savedTag.Name() {
		t.Fatalf("OCI ref annotation = %q, want %q", descriptor.Annotations[ociRefNameAnnotation], savedTag.Name())
	}
	if blob := readTarMember(t, archiveBytes, ociBlobPath(manifest)); !bytes.Equal(blob, rawManifest) {
		t.Fatal("OCI manifest blob differs from the registry manifest")
	}
	if blob := readTarMember(t, archiveBytes, ociBlobPath(configName)); !bytes.Equal(blob, rawConfig) {
		t.Fatal("OCI config blob differs from the registry config")
	}
	layerDigest, err := layer.Digest()
	if err != nil {
		t.Fatal(err)
	}
	layerSize, err := layer.Size()
	if err != nil {
		t.Fatal(err)
	}
	layerBlob := readTarMember(t, archiveBytes, ociBlobPath(layerDigest))
	if int64(len(layerBlob)) != layerSize {
		t.Fatalf("OCI layer blob size = %d, want %d", len(layerBlob), layerSize)
	}
}

func TestImageSaveRejectsMutableTagOnlyRecord(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	image := ImageRecord{ID: "sha256:" + strings.Repeat("a", 64), Ref: "example.test/no-digest:latest", RepoTags: []string{"example.test/no-digest:latest"}}
	if err := engine.upsertImage(context.Background(), image); err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodGet, "/images/get?names=example.test/no-digest:latest", nil)
	response := httptest.NewRecorder()
	err := engine.saveImages(response, request)
	if err == nil || statusOf(err) != http.StatusConflict {
		t.Fatalf("image save accepted a mutable tag without an immutable digest: %v", err)
	}
	if !strings.Contains(err.Error(), "immutable registry manifest digest") {
		t.Fatalf("unexpected digest error: %v", err)
	}
}
