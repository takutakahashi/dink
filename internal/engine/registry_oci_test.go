package engine

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	reg "github.com/google/go-containerregistry/pkg/registry"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/layout"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/static"
	"github.com/google/go-containerregistry/pkg/v1/types"
)

func buildOCILayoutArchive(t *testing.T, tag string, content []byte) ([]byte, v1.Image, v1.Hash) {
	t.Helper()
	layer := static.NewLayer(content, types.OCILayer)
	image, err := mutate.AppendLayers(empty.Image, layer)
	if err != nil {
		t.Fatal(err)
	}
	config, err := image.ConfigFile()
	if err != nil {
		t.Fatal(err)
	}
	config.Created = v1.Time{Time: time.Date(2025, 2, 3, 4, 5, 6, 0, time.UTC)}
	config.Architecture = "amd64"
	config.OS = "linux"
	image, err = mutate.ConfigFile(image, config)
	if err != nil {
		t.Fatal(err)
	}
	directory := t.TempDir()
	path, err := layout.Write(directory, empty.Index)
	if err != nil {
		t.Fatal(err)
	}
	annotations := map[string]string{ociRefNameAnnotation: tag}
	if err := path.AppendImage(image, layout.WithAnnotations(annotations)); err != nil {
		t.Fatal(err)
	}
	manifestDigest, err := image.Digest()
	if err != nil {
		t.Fatal(err)
	}
	archive, err := tarDirectory(directory)
	if err != nil {
		t.Fatal(err)
	}
	return archive, image, manifestDigest
}

func TestImageLoadAcceptsOCIImageLayoutWithoutManifestJSON(t *testing.T) {
	server := httptest.NewServer(reg.New())
	defer server.Close()
	pushBase := strings.TrimPrefix(server.URL, "http://") + "/dink-oci"
	const tag = "index.docker.io/library/oci-proof:1.37"
	archive, image, manifestDigest := buildOCILayoutArchive(t, tag, []byte("oci layout handoff\n"))
	if bytes.Contains(archive, []byte("manifest.json")) {
		t.Fatal("test fixture unexpectedly contains manifest.json")
	}
	if bytes.Contains(archive, []byte("index.json")) == false {
		t.Fatal("test fixture does not contain index.json")
	}

	engine, _, _ := newTestEngine(t, nil)
	engine.cfg.ImageLoadMaxBytes = 32 << 20
	identity := registryInstanceIdentity(engine.namespace, string(engine.root.UID), engine.scope)
	engine.images = RegistryImageBackend{PushRepository: pushBase, RuntimeRepository: "runtime.test/dink", InstanceIdentity: identity}
	request := httptest.NewRequest(http.MethodPost, "/images/load", bytes.NewReader(archive))
	response := httptest.NewRecorder()
	if err := engine.loadImages(response, request); err != nil {
		t.Fatalf("loadImages: %v", err)
	}
	if response.Code != http.StatusOK {
		t.Fatalf("load returned %d: %s", response.Code, response.Body.String())
	}
	record, err := engine.findImage(context.Background(), tag)
	if err != nil {
		t.Fatal(err)
	}
	configName, err := image.ConfigName()
	if err != nil {
		t.Fatal(err)
	}
	if record.ID != "sha256:"+configName.Hex {
		t.Fatalf("image ID = %s, want config digest %s", record.ID, configName.String())
	}
	if record.ID == "sha256:"+manifestDigest.Hex {
		t.Fatal("Docker image ID must be the config digest, not the manifest/index digest")
	}
	if len(record.RepoTags) != 1 || record.RepoTags[0] != tag {
		t.Fatalf("RepoTags = %#v", record.RepoTags)
	}
	if len(record.RepoDigests) != 1 || !strings.HasSuffix(record.RepoDigests[0], "@"+manifestDigest.String()) {
		t.Fatalf("RepoDigests = %#v, want manifest/index digest %s", record.RepoDigests, manifestDigest.String())
	}
	if !strings.Contains(record.DigestRef, "@"+manifestDigest.String()) {
		t.Fatalf("runtime digest ref = %q", record.DigestRef)
	}
	pushRepository, err := scopedRepository(pushBase, identity, "index.docker.io/library/oci-proof")
	if err != nil {
		t.Fatal(err)
	}
	pushed, err := remote.Head(pushRepository.Digest(manifestDigest.String()))
	if err != nil {
		t.Fatalf("pushed OCI manifest is not present: %v", err)
	}
	if pushed.Digest != manifestDigest {
		t.Fatalf("registry digest = %s, want %s", pushed.Digest, manifestDigest)
	}
}

func TestImageLoadRejectsOCIDescriptorDigestMismatch(t *testing.T) {
	archive, _, _ := buildOCILayoutArchive(t, "example.test/dink/oci:latest", []byte("mismatch\n"))
	indexBytes := readTarMember(t, archive, "index.json")
	var index map[string]any
	if err := json.Unmarshal(indexBytes, &index); err != nil {
		t.Fatal(err)
	}
	manifests := index["manifests"].([]any)
	descriptor := manifests[0].(map[string]any)
	descriptor["digest"] = "sha256:" + strings.Repeat("0", 64)
	corrupted, err := json.Marshal(index)
	if err != nil {
		t.Fatal(err)
	}
	corruptedArchive, err := replaceTarMember(archive, "index.json", corrupted)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "corrupt.tar")
	if err := os.WriteFile(path, corruptedArchive, 0o600); err != nil {
		t.Fatal(err)
	}
	regular, err := scanImageArchive(path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = inspectOCIImageArchive(path, regular)
	if err == nil || statusOf(err) != http.StatusBadRequest {
		t.Fatalf("inspectOCIImageArchive accepted a mismatched descriptor: %v", err)
	}
}

func TestImageLoadRejectsOCIConfigDescriptorMismatch(t *testing.T) {
	configBytes := []byte(`{"architecture":"amd64","os":"linux"}`)
	configDigest := sha256.Sum256(configBytes)
	manifest := map[string]any{
		"schemaVersion": 2,
		"mediaType":     string(types.OCIManifestSchema1),
		"config": map[string]any{
			"mediaType": string(types.OCIConfigJSON),
			"size":      len(configBytes),
			"digest":    "sha256:" + strings.Repeat("1", 64),
		},
		"layers": []any{},
	}
	manifestBytes, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	manifestDigest := sha256.Sum256(manifestBytes)
	index := map[string]any{
		"schemaVersion": 2,
		"manifests": []any{map[string]any{
			"mediaType": string(types.OCIManifestSchema1),
			"size":      len(manifestBytes),
			"digest":    "sha256:" + hex.EncodeToString(manifestDigest[:]),
		}},
	}
	indexBytes, err := json.Marshal(index)
	if err != nil {
		t.Fatal(err)
	}
	var archive bytes.Buffer
	writer := tar.NewWriter(&archive)
	writeTarMember(t, writer, "oci-layout", []byte(`{"imageLayoutVersion":"1.0.0"}`))
	writeTarMember(t, writer, "index.json", indexBytes)
	writeTarMember(t, writer, ociBlobPath(v1.Hash{Algorithm: "sha256", Hex: hex.EncodeToString(manifestDigest[:])}), manifestBytes)
	writeTarMember(t, writer, ociBlobPath(v1.Hash{Algorithm: "sha256", Hex: hex.EncodeToString(configDigest[:])}), configBytes)
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "bad-config.tar")
	if err := os.WriteFile(path, archive.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	regular, err := scanImageArchive(path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = inspectOCIImageArchive(path, regular)
	if err == nil || statusOf(err) != http.StatusBadRequest {
		t.Fatalf("inspectOCIImageArchive accepted a mismatched config descriptor: %v", err)
	}
}

func TestImageLoadRejectsOCILayoutTraversal(t *testing.T) {
	var archive bytes.Buffer
	writer := tar.NewWriter(&archive)
	writeTarMember(t, writer, "oci-layout", []byte(`{"imageLayoutVersion":"1.0.0"}`))
	writeTarMember(t, writer, "../index.json", []byte(`{"schemaVersion":2,"manifests":[]}`))
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "traversal.tar")
	if err := os.WriteFile(path, archive.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := scanImageArchive(path); err == nil || statusOf(err) != http.StatusBadRequest {
		t.Fatalf("scanImageArchive accepted traversal: %v", err)
	}
}

func writeTarMember(t *testing.T, writer *tar.Writer, name string, content []byte) {
	t.Helper()
	if err := writer.WriteHeader(&tar.Header{Name: name, Mode: 0o600, Size: int64(len(content)), Typeflag: tar.TypeReg}); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write(content); err != nil {
		t.Fatal(err)
	}
}

func tarDirectory(directory string) ([]byte, error) {
	var archive bytes.Buffer
	writer := tar.NewWriter(&archive)
	err := filepath.WalkDir(directory, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		relative, err := filepath.Rel(directory, path)
		if err != nil {
			return err
		}
		content, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		header := &tar.Header{Name: filepath.ToSlash(relative), Mode: 0o600, Size: int64(len(content)), Typeflag: tar.TypeReg}
		if err := writer.WriteHeader(header); err != nil {
			return err
		}
		_, err = writer.Write(content)
		return err
	})
	if err != nil {
		_ = writer.Close()
		return nil, err
	}
	if err := writer.Close(); err != nil {
		return nil, err
	}
	return archive.Bytes(), nil
}

func readTarMember(t *testing.T, archive []byte, wanted string) []byte {
	t.Helper()
	reader := tar.NewReader(bytes.NewReader(archive))
	for {
		header, err := reader.Next()
		if err != nil {
			t.Fatalf("read tar member %s: %v", wanted, err)
		}
		if header.Name != wanted {
			continue
		}
		data := make([]byte, header.Size)
		if _, err := io.ReadFull(reader, data); err != nil {
			t.Fatal(err)
		}
		return data
	}
}

func replaceTarMember(archive []byte, wanted string, replacement []byte) ([]byte, error) {
	var result bytes.Buffer
	writer := tar.NewWriter(&result)
	reader := tar.NewReader(bytes.NewReader(archive))
	for {
		header, err := reader.Next()
		if err != nil {
			if err == io.EOF {
				break
			}
			return nil, err
		}
		data := make([]byte, header.Size)
		if len(data) > 0 {
			if _, err := io.ReadFull(reader, data); err != nil {
				return nil, err
			}
		}
		if header.Name == wanted {
			data = replacement
		}
		header.Size = int64(len(data))
		if err := writer.WriteHeader(header); err != nil {
			return nil, err
		}
		if _, err := writer.Write(data); err != nil {
			return nil, err
		}
	}
	if err := writer.Close(); err != nil {
		return nil, err
	}
	return result.Bytes(), nil
}
