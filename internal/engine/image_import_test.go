package engine

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	reg "github.com/google/go-containerregistry/pkg/registry"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/ulikunitz/xz"
)

func importedArchive(t *testing.T, files map[string]string) []byte {
	t.Helper()
	var archive bytes.Buffer
	writer := tar.NewWriter(&archive)
	for name, content := range files {
		if err := writer.WriteHeader(&tar.Header{Name: name, Mode: 0644, Size: int64(len(content)), Typeflag: tar.TypeReg}); err != nil {
			t.Fatal(err)
		}
		if _, err := writer.Write([]byte(content)); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return archive.Bytes()
}

func gzipBytes(t *testing.T, value []byte) []byte {
	t.Helper()
	var out bytes.Buffer
	writer := gzip.NewWriter(&out)
	if _, err := writer.Write(value); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return out.Bytes()
}

func importTestEngine(t *testing.T) (*Engine, string) {
	t.Helper()
	server := httptest.NewServer(reg.New())
	t.Cleanup(server.Close)
	pushBase := strings.TrimPrefix(server.URL, "http://") + "/dink-import"
	engine, _, _ := newTestEngine(t, nil)
	engine.cfg.ImageLoadMaxBytes = 32 << 20
	engine.images = RegistryImageBackend{
		PushRepository: pushBase, RuntimeRepository: "runtime.test/dink",
		InstanceIdentity: registryInstanceIdentity(engine.namespace, string(engine.root.UID), engine.scope),
	}
	return engine, pushBase
}

func TestImageImportPushesScopedRepositoryAndRecordsTag(t *testing.T) {
	engine, pushBase := importTestEngine(t)
	archive := importedArchive(t, map[string]string{"etc/hello": "imported\n"})
	request := httptest.NewRequest(http.MethodPost, "/images/create?fromSrc=-&repo=example.test/dink/imported&tag=latest", bytes.NewReader(gzipBytes(t, archive)))
	response := httptest.NewRecorder()
	if err := engine.pullImage(response, request); err != nil {
		t.Fatalf("import handler: %v", err)
	}
	if response.Code != http.StatusOK {
		t.Fatalf("import returned %d: %s", response.Code, response.Body.String())
	}
	record, err := engine.findImage(context.Background(), "example.test/dink/imported:latest")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(record.ID, "sha256:") || record.ID == record.DigestRef {
		t.Fatalf("image ID = %q, want a config digest distinct from the manifest digest", record.ID)
	}
	if len(record.RepoTags) != 1 || record.RepoTags[0] != "example.test/dink/imported:latest" {
		t.Fatalf("RepoTags = %#v", record.RepoTags)
	}
	if !strings.HasPrefix(record.DigestRef, "runtime.test/dink/") || !strings.Contains(record.DigestRef, "@sha256:") {
		t.Fatalf("runtime digest reference = %q, want scoped immutable digest", record.DigestRef)
	}
	manifestDigest := record.DigestRef[strings.LastIndex(record.DigestRef, "@")+1:]
	pushRepository, err := scopedRepository(pushBase, registryInstanceIdentity(engine.namespace, string(engine.root.UID), engine.scope), "example.test/dink/imported")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := remote.Head(pushRepository.Digest(manifestDigest)); err != nil {
		t.Fatalf("pushed import is not present at the scoped repository: %v", err)
	}
	var config v1.ConfigFile
	if err := json.Unmarshal(record.Config, &config); err != nil {
		t.Fatal(err)
	}
	if config.OS != runtimePlatform().OS || config.Architecture != runtimePlatform().Architecture {
		t.Fatalf("import platform = %s/%s, want runtime platform", config.OS, config.Architecture)
	}
}

func TestImageImportAppliesChanges(t *testing.T) {
	engine, _ := importTestEngine(t)
	archive := importedArchive(t, map[string]string{"bin/tool": "binary\n"})
	request := httptest.NewRequest(http.MethodPost,
		"/images/create?fromSrc=-&repo=example.test/dink/changed:1&changes=CMD+%5B%22%2Fbin%2Ftool%22%5D&changes=ENV+FOO%3Dbar&changes=LABEL+a%3Db&changes=EXPOSE+8080&changes=WORKDIR+%2Fwork",
		bytes.NewReader(archive))
	response := httptest.NewRecorder()
	if err := engine.pullImage(response, request); err != nil {
		t.Fatalf("import handler: %v", err)
	}
	record, err := engine.findImage(context.Background(), "example.test/dink/changed:1")
	if err != nil {
		t.Fatal(err)
	}
	var config v1.ConfigFile
	if err := json.Unmarshal(record.Config, &config); err != nil {
		t.Fatal(err)
	}
	if len(config.Config.Cmd) != 1 || config.Config.Cmd[0] != "/bin/tool" {
		t.Fatalf("Cmd = %#v", config.Config.Cmd)
	}
	if !containsString(config.Config.Env, "FOO=bar") {
		t.Fatalf("Env = %#v", config.Config.Env)
	}
	if config.Config.Labels["a"] != "b" {
		t.Fatalf("Labels = %#v", config.Config.Labels)
	}
	if _, ok := config.Config.ExposedPorts["8080/tcp"]; !ok {
		t.Fatalf("ExposedPorts = %#v", config.Config.ExposedPorts)
	}
	if config.Config.WorkingDir != "/work" {
		t.Fatalf("WorkingDir = %q", config.Config.WorkingDir)
	}
}

func xzBytes(t *testing.T, value []byte) []byte {
	t.Helper()
	var out bytes.Buffer
	writer, err := xz.NewWriter(&out)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write(value); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return out.Bytes()
}

// Docker import accepts bzip2 and xz wrappers in addition to identity, gzip,
// and zstd. dink decodes bzip2/xz into a bounded identity-tar staging file
// because tarball.LayerFromFile only understands the other formats.
func TestImageImportAcceptsBzip2Archive(t *testing.T) {
	engine, _ := importTestEngine(t)
	fixture, err := os.ReadFile("testdata/import-rootfs.tar.bz2")
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/images/create?fromSrc=-&repo=example.test/dink/bzipped&tag=latest", bytes.NewReader(fixture))
	response := httptest.NewRecorder()
	if err := engine.pullImage(response, request); err != nil {
		t.Fatalf("bzip2 import handler: %v", err)
	}
	if response.Code != http.StatusOK {
		t.Fatalf("bzip2 import returned %d: %s", response.Code, response.Body.String())
	}
	record, err := engine.findImage(context.Background(), "example.test/dink/bzipped:latest")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(record.ID, "sha256:") {
		t.Fatalf("image ID = %q, want a config digest", record.ID)
	}
}

func TestImageImportAcceptsXZArchive(t *testing.T) {
	engine, _ := importTestEngine(t)
	archive := importedArchive(t, map[string]string{"etc/xz": "compressed\n"})
	request := httptest.NewRequest(http.MethodPost, "/images/create?fromSrc=-&repo=example.test/dink/xzipped&tag=latest", bytes.NewReader(xzBytes(t, archive)))
	response := httptest.NewRecorder()
	if err := engine.pullImage(response, request); err != nil {
		t.Fatalf("xz import handler: %v", err)
	}
	if response.Code != http.StatusOK {
		t.Fatalf("xz import returned %d: %s", response.Code, response.Body.String())
	}
	if _, err := engine.findImage(context.Background(), "example.test/dink/xzipped:latest"); err != nil {
		t.Fatal(err)
	}
}

func TestImageImportRejectsOversizedDecodedArchive(t *testing.T) {
	engine, _ := importTestEngine(t)
	backend := engine.images.(RegistryImageBackend)
	// The compressed fixture is only 113 bytes, so the wire limit passes while
	// the 2048-byte decoded tar exceeds this smaller decode budget.
	backend.MaxBytes = 256
	engine.images = backend
	fixture, err := os.ReadFile("testdata/import-rootfs.tar.bz2")
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/images/create?fromSrc=-&repo=example.test/dink/toolarge:1", bytes.NewReader(fixture))
	response := httptest.NewRecorder()
	err = engine.pullImage(response, request)
	if statusOf(err) != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized decoded import error = %v, want 413", err)
	}
}

func TestImageImportRejectsUnsafePathsAndCompression(t *testing.T) {
	engine, _ := importTestEngine(t)
	unsafe := importedArchive(t, map[string]string{"../escape": "x"})
	request := httptest.NewRequest(http.MethodPost, "/images/create?fromSrc=-&repo=example.test/dink/unsafe:1", bytes.NewReader(unsafe))
	response := httptest.NewRecorder()
	err := engine.pullImage(response, request)
	if statusOf(err) != http.StatusBadRequest {
		t.Fatalf("unsafe path import error = %v, want 400", err)
	}
	// A malformed bzip2 stream is accepted by the decoder lookup and rejected
	// when decompression runs, not because bzip2 itself is unsupported.
	bzip := []byte{'B', 'Z', 'h', '9', 0, 0, 0, 0}
	request = httptest.NewRequest(http.MethodPost, "/images/create?fromSrc=-&repo=example.test/dink/unsafe:2", bytes.NewReader(bzip))
	response = httptest.NewRecorder()
	err = engine.pullImage(response, request)
	if statusOf(err) != http.StatusBadRequest {
		t.Fatalf("bzip2 import error = %v, want 400", err)
	}
}

func TestImageImportRejectsURLSource(t *testing.T) {
	engine, _ := importTestEngine(t)
	request := httptest.NewRequest(http.MethodPost, "/images/create?fromSrc=https://example.test/rootfs.tar&repo=example.test/dink/url:1", nil)
	response := httptest.NewRecorder()
	err := engine.pullImage(response, request)
	if statusOf(err) != http.StatusNotImplemented {
		t.Fatalf("URL import error = %v, want 501", err)
	}
}

func TestImageImportWithoutRegistryBackendIsNotConfigured(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	engine.images = fakeImageBackend{}
	request := httptest.NewRequest(http.MethodPost, "/images/create?fromSrc=-&repo=example.test/dink/missing:1", bytes.NewReader(importedArchive(t, map[string]string{"a": "b"})))
	response := httptest.NewRecorder()
	err := engine.pullImage(response, request)
	if statusOf(err) != http.StatusNotImplemented {
		t.Fatalf("import without registry error = %v, want 501", err)
	}
}

func containsString(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

var _ io.Reader
