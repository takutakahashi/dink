package engine

import (
	"archive/tar"
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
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

func TestImageLoadPushesScopedRepositoryAndPersistsRuntimeDigest(t *testing.T) {
	server := httptest.NewServer(reg.New())
	defer server.Close()
	pushBase := strings.TrimPrefix(server.URL, "http://") + "/dink-load"

	layer := static.NewLayer([]byte("hello from dink image load\n"), types.OCILayer)
	image, err := mutate.AppendLayers(empty.Image, layer)
	if err != nil {
		t.Fatal(err)
	}
	config, err := image.ConfigFile()
	if err != nil {
		t.Fatal(err)
	}
	config.Created = v1.Time{Time: time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC)}
	config.Architecture = "amd64"
	config.OS = "linux"
	config.Config.Cmd = []string{"/bin/sh"}
	image, err = mutate.ConfigFile(image, config)
	if err != nil {
		t.Fatal(err)
	}
	configName, err := image.ConfigName()
	if err != nil {
		t.Fatal(err)
	}
	tag, err := name.NewTag("example.test/dink/loaded:1.0")
	if err != nil {
		t.Fatal(err)
	}
	var archive bytes.Buffer
	if err := tarball.Write(tag, image, &archive); err != nil {
		t.Fatal(err)
	}

	engine, _, _ := newTestEngine(t, nil)
	engine.cfg.ImageLoadMaxBytes = 32 << 20
	engine.images = RegistryImageBackend{
		PushRepository: pushBase, RuntimeRepository: "runtime.test/dink", InstanceIdentity: registryInstanceIdentity(engine.namespace, string(engine.root.UID), engine.scope),
	}
	request := httptest.NewRequest(http.MethodPost, "/images/load", bytes.NewReader(archive.Bytes()))
	response := httptest.NewRecorder()
	if err := engine.loadImages(response, request); err != nil {
		t.Fatalf("loadImages: %v", err)
	}
	if response.Code != http.StatusOK {
		t.Fatalf("load returned %d: %s", response.Code, response.Body.String())
	}
	if !strings.Contains(response.Body.String(), `"stream":"Loaded image: example.test/dink/loaded:1.0\n"`) {
		t.Fatalf("load response does not report the loaded tag: %s", response.Body.String())
	}

	record, err := engine.findImage(context.Background(), "example.test/dink/loaded:1.0")
	if err != nil {
		t.Fatal(err)
	}
	if record.ID != "sha256:"+configName.Hex {
		t.Fatalf("image ID = %s, want config digest sha256:%s", record.ID, configName.Hex)
	}
	if !strings.HasPrefix(record.DigestRef, "runtime.test/dink/") || !strings.Contains(record.DigestRef, "@sha256:") {
		t.Fatalf("runtime digest reference = %q, want scoped immutable digest", record.DigestRef)
	}
	if len(record.RepoTags) != 1 || record.RepoTags[0] != "example.test/dink/loaded:1.0" {
		t.Fatalf("RepoTags = %#v", record.RepoTags)
	}
	if len(record.RepoDigests) != 1 || !strings.HasPrefix(record.RepoDigests[0], "example.test/dink/loaded@sha256:") {
		t.Fatalf("RepoDigests = %#v", record.RepoDigests)
	}
	manifestDigest := strings.TrimPrefix(record.DigestRef[strings.LastIndex(record.DigestRef, "@")+1:], "sha256:")
	if manifestDigest == configName.Hex {
		t.Fatal("manifest digest must not equal the image config digest")
	}
	pushRepository, err := scopedRepository(pushBase, registryInstanceIdentity(engine.namespace, string(engine.root.UID), engine.scope), "example.test/dink/loaded")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := remote.Head(pushRepository.Digest("sha256:" + manifestDigest)); err != nil {
		t.Fatalf("pushed manifest is not present at the scoped repository digest: %v", err)
	}
}

func TestImageLoadRejectsLinksWithoutExtracting(t *testing.T) {
	var archive bytes.Buffer
	writer := tar.NewWriter(&archive)
	if err := writer.WriteHeader(&tar.Header{Name: "manifest.json", Mode: 0600, Size: 2, Typeflag: tar.TypeReg}); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write([]byte("[]")); err != nil {
		t.Fatal(err)
	}
	if err := writer.WriteHeader(&tar.Header{Name: "escape", Linkname: "../../etc/passwd", Typeflag: tar.TypeSymlink}); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	file, err := os.CreateTemp(t.TempDir(), "image-*.tar")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.Write(archive.Bytes()); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := scanImageArchive(file.Name()); err == nil || statusOf(err) != http.StatusBadRequest {
		t.Fatalf("inspectDockerImageArchive accepted a symlink: %v", err)
	}
}

func TestImageLoadRejectsUnsafePaths(t *testing.T) {
	for _, value := range []string{"../manifest.json", "/manifest.json", "dir/../../manifest.json", `dir\manifest.json`} {
		if safeArchivePath(value) {
			t.Errorf("safeArchivePath(%q) = true", value)
		}
	}
	for _, value := range []string{"manifest.json", "blobs/sha256/abc", "sha256:abc"} {
		if !safeArchivePath(value) {
			t.Errorf("safeArchivePath(%q) = false", value)
		}
	}
}

func TestImageLoadEnforcesBodyLimit(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	engine.cfg.ImageLoadMaxBytes = 8
	engine.images = fakeImageBackend{loaded: []ImageRecord{{ID: "sha256:abc"}}}
	request := httptest.NewRequest(http.MethodPost, "/images/load", strings.NewReader(strings.Repeat("x", 64)))
	response := httptest.NewRecorder()
	err := engine.loadImages(response, request)
	if err == nil || statusOf(err) != http.StatusRequestEntityTooLarge {
		t.Fatalf("loadImages accepted an oversized archive: %v", err)
	}
}

func TestRepeatedImageLoadMovesTagAndKeepsOldImageByID(t *testing.T) {
	server := httptest.NewServer(reg.New())
	defer server.Close()
	pushBase := strings.TrimPrefix(server.URL, "http://") + "/dink-load"
	engine, _, _ := newTestEngine(t, nil)
	engine.cfg.ImageLoadMaxBytes = 32 << 20
	engine.images = RegistryImageBackend{
		PushRepository: pushBase, RuntimeRepository: "runtime.test/dink", InstanceIdentity: registryInstanceIdentity(engine.namespace, string(engine.root.UID), engine.scope),
	}
	tag := "example.test/dink/rebuilt:latest"
	firstArchive, firstConfig := imageArchiveForLoadTest(t, "first build", tag)
	secondArchive, secondConfig := imageArchiveForLoadTest(t, "second build", tag)
	if firstConfig == secondConfig {
		t.Fatal("test archives unexpectedly have the same config digest")
	}
	for _, archive := range [][]byte{firstArchive, secondArchive} {
		request := httptest.NewRequest(http.MethodPost, "/images/load", bytes.NewReader(archive))
		response := httptest.NewRecorder()
		if err := engine.loadImages(response, request); err != nil {
			t.Fatalf("loadImages: %v", err)
		}
	}

	current, err := engine.findImage(context.Background(), tag)
	if err != nil {
		t.Fatal(err)
	}
	if current.ID != "sha256:"+secondConfig {
		t.Fatalf("tag resolved to %s, want newest image sha256:%s", current.ID, secondConfig)
	}
	old, err := engine.findImage(context.Background(), "sha256:"+firstConfig)
	if err != nil {
		t.Fatalf("old image is no longer inspectable by ID: %v", err)
	}
	if len(old.RepoTags) != 0 {
		t.Fatalf("old image still owns moved tag: %#v", old.RepoTags)
	}
}

func imageArchiveForLoadTest(t *testing.T, content, reference string) ([]byte, string) {
	t.Helper()
	layer := static.NewLayer([]byte(content), types.OCILayer)
	image, err := mutate.AppendLayers(empty.Image, layer)
	if err != nil {
		t.Fatal(err)
	}
	config, err := image.ConfigFile()
	if err != nil {
		t.Fatal(err)
	}
	config.Created = v1.Time{Time: time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC)}
	config.Architecture = "amd64"
	config.OS = "linux"
	image, err = mutate.ConfigFile(image, config)
	if err != nil {
		t.Fatal(err)
	}
	configName, err := image.ConfigName()
	if err != nil {
		t.Fatal(err)
	}
	tag, err := name.NewTag(reference)
	if err != nil {
		t.Fatal(err)
	}
	var archive bytes.Buffer
	if err := tarball.Write(tag, image, &archive); err != nil {
		t.Fatal(err)
	}
	return archive.Bytes(), configName.Hex
}

func TestRegistryInstanceIdentitySeparatesNamespaceAndRoot(t *testing.T) {
	base := "registry.example.com/dink"
	first := registryInstanceIdentity("namespace-a", "root-uid-1", "same-scope")
	sameNamespaceNewRoot := registryInstanceIdentity("namespace-a", "root-uid-2", "same-scope")
	otherNamespace := registryInstanceIdentity("namespace-b", "root-uid-1", "same-scope")
	if first == sameNamespaceNewRoot || first == otherNamespace || sameNamespaceNewRoot == otherNamespace {
		t.Fatalf("registry identities are not isolated: %q %q %q", first, sameNamespaceNewRoot, otherNamespace)
	}
	repositories := []string{}
	for _, identity := range []string{first, sameNamespaceNewRoot, otherNamespace} {
		repository, err := scopedRepository(base, identity, "example.test/dink/loaded")
		if err != nil {
			t.Fatal(err)
		}
		repositories = append(repositories, repository.Name())
	}
	if repositories[0] == repositories[1] || repositories[0] == repositories[2] || repositories[1] == repositories[2] {
		t.Fatalf("repository prefixes collide: %#v", repositories)
	}
}

func TestRegistryPushAuthenticationIsExplicitAndLoopbackAnonymityOnly(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	payload := `{"auths":{"https://registry.example.com/v1/":{"username":"push-user","password":"push-pass"}}}`
	if err := os.WriteFile(path, []byte(payload), 0600); err != nil {
		t.Fatal(err)
	}
	auth, err := registryPushAuthenticator(path, "registry.example.com/team")
	if err != nil {
		t.Fatal(err)
	}
	config, err := auth.Authorization()
	if err != nil {
		t.Fatal(err)
	}
	if config == nil || config.Username != "push-user" || config.Password != "push-pass" {
		t.Fatalf("push auth file was not resolved for the configured registry")
	}
	if _, err := registryPushAuthenticator("", "registry.example.com/team"); err == nil {
		t.Fatal("anonymous push to a non-loopback registry was accepted")
	}
	anonymous, err := registryPushAuthenticator("", "127.0.0.1:5000/team")
	if err != nil {
		t.Fatal(err)
	}
	config, err = anonymous.Authorization()
	if err != nil {
		t.Fatal(err)
	}
	if config != nil && (config.Username != "" || config.Password != "" || config.IdentityToken != "" || config.RegistryToken != "") {
		t.Fatalf("loopback anonymous push unexpectedly produced credentials")
	}
	if _, err := registryPushAuthenticator(path, ""); err == nil {
		t.Fatal("auth file was accepted without a push repository")
	}
}
