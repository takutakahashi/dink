package engine

import (
	"archive/tar"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/tarball"
	"github.com/google/go-containerregistry/pkg/v1/types"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type imageSaveSelection struct {
	reference name.Reference
	image     v1.Image
}

// saveImages implements GET /images/get. dink does not retain image layers in
// Kubernetes, so it re-reads only the immutable manifest digest recorded for
// the owned image record. User-selected tags and IDs never become mutable
// registry fetches. The resulting archive contains both the Docker-save
// manifest.json format and an OCI image layout.
func (e *Engine) saveImages(w http.ResponseWriter, r *http.Request) error {
	names := imageSaveNames(r)
	if len(names) == 0 {
		return fail(400, "at least one image name is required")
	}
	selected := map[string]ImageRecord{}
	for _, value := range names {
		image, err := e.findImage(r.Context(), value)
		if err != nil {
			return err
		}
		selected[image.ID] = image
	}
	records := make([]ImageRecord, 0, len(selected))
	for _, image := range selected {
		records = append(records, image)
	}
	sort.Slice(records, func(i, j int) bool {
		if records[i].Ref == records[j].Ref {
			return records[i].ID < records[j].ID
		}
		return records[i].Ref < records[j].Ref
	})

	archive := map[name.Reference]v1.Image{}
	usedReferences := map[string]string{}
	for _, image := range records {
		archiveReference, err := savedImageReference(image)
		if err != nil {
			return err
		}
		if existing, ok := usedReferences[archiveReference.Name()]; ok && existing != image.ID {
			return fail(409, "multiple selected images resolve to archive reference %s", archiveReference.Name())
		}
		usedReferences[archiveReference.Name()] = image.ID
		fetchReference, err := imageManifestReference(image)
		if err != nil {
			return err
		}
		auth, err := e.imageSaveRegistryAuth(r.Context(), image, fetchReference)
		if err != nil {
			return err
		}
		options := []remote.Option{remote.WithContext(r.Context()), remote.WithAuth(auth)}
		fetched, err := remote.Image(fetchReference, options...)
		if err != nil {
			return fail(502, "read image %s from its immutable registry digest: %v", image.ID, err)
		}
		archive[archiveReference] = fetched
	}

	w.Header().Set("Content-Type", "application/x-tar")
	w.WriteHeader(http.StatusOK)
	if err := writeImageSaveArchive(w, archive); err != nil {
		return fmt.Errorf("write image archive: %w", err)
	}
	return nil
}

// writeImageSaveArchive emits one tar stream containing the Docker-save
// manifest.json plus a complete OCI image layout. Docker clients continue to
// consume the Docker entries; OCI-aware clients can use oci-layout, index.json,
// and the content-addressed blobs. Layers are spooled once so the two formats
// do not require a second registry download.
func writeImageSaveArchive(w io.Writer, archive map[name.Reference]v1.Image) (err error) {
	manifest, err := tarball.ComputeManifest(archive)
	if err != nil {
		return fmt.Errorf("build Docker save manifest: %w", err)
	}
	manifestBytes, err := json.Marshal(manifest)
	if err != nil {
		return fmt.Errorf("encode Docker save manifest: %w", err)
	}

	selections := make([]imageSaveSelection, 0, len(archive))
	for reference, image := range archive {
		selections = append(selections, imageSaveSelection{reference: reference, image: image})
	}
	sort.Slice(selections, func(i, j int) bool {
		return selections[i].reference.Name() < selections[j].reference.Name()
	})

	spoolDirectory, err := os.MkdirTemp("", "dink-image-save-*")
	if err != nil {
		return fmt.Errorf("create image save spool: %w", err)
	}
	defer os.RemoveAll(spoolDirectory)

	tw := tar.NewWriter(w)
	defer func() {
		if closeErr := tw.Close(); err == nil && closeErr != nil {
			err = closeErr
		}
	}()

	seenDockerConfigs := map[string]bool{}
	seenDockerLayers := map[string]bool{}
	seenOCIBlobs := map[string]bool{}
	index := struct {
		SchemaVersion int             `json:"schemaVersion"`
		MediaType     string          `json:"mediaType,omitempty"`
		Manifests     []v1.Descriptor `json:"manifests"`
	}{
		SchemaVersion: 2,
		MediaType:     string(types.OCIImageIndex),
		Manifests:     make([]v1.Descriptor, 0, len(selections)),
	}

	for _, selection := range selections {
		configName, err := selection.image.ConfigName()
		if err != nil {
			return fmt.Errorf("read image config digest: %w", err)
		}
		rawConfig, err := selection.image.RawConfigFile()
		if err != nil {
			return fmt.Errorf("read image config: %w", err)
		}
		if !seenDockerConfigs[configName.String()] {
			if err := writeTarBytes(tw, configName.String(), rawConfig); err != nil {
				return err
			}
			seenDockerConfigs[configName.String()] = true
		}
		if err := writeOCITarBlobOnce(tw, seenOCIBlobs, configName, rawConfig); err != nil {
			return err
		}

		layers, err := selection.image.Layers()
		if err != nil {
			return fmt.Errorf("read image layers: %w", err)
		}
		for _, layer := range layers {
			if err := writeImageSaveLayer(tw, spoolDirectory, layer, seenDockerLayers, seenOCIBlobs); err != nil {
				return err
			}
		}

		rawManifest, err := selection.image.RawManifest()
		if err != nil {
			return fmt.Errorf("read image manifest: %w", err)
		}
		manifestDigest, err := selection.image.Digest()
		if err != nil {
			return fmt.Errorf("read image manifest digest: %w", err)
		}
		mediaType, err := selection.image.MediaType()
		if err != nil {
			return fmt.Errorf("read image manifest media type: %w", err)
		}
		if err := writeOCITarBlobOnce(tw, seenOCIBlobs, manifestDigest, rawManifest); err != nil {
			return err
		}
		descriptor := v1.Descriptor{
			MediaType: mediaType,
			Digest:    manifestDigest,
			Size:      int64(len(rawManifest)),
		}
		if tag, ok := selection.reference.(name.Tag); ok {
			descriptor.Annotations = map[string]string{ociRefNameAnnotation: tag.Name()}
		}
		index.Manifests = append(index.Manifests, descriptor)
	}

	if err := writeTarBytes(tw, "manifest.json", manifestBytes); err != nil {
		return err
	}

	layoutBytes, err := json.Marshal(struct {
		Version string `json:"imageLayoutVersion"`
	}{Version: ociLayoutVersion})
	if err != nil {
		return fmt.Errorf("encode OCI image layout: %w", err)
	}
	if err := writeTarBytes(tw, "oci-layout", layoutBytes); err != nil {
		return err
	}
	indexBytes, err := json.Marshal(index)
	if err != nil {
		return fmt.Errorf("encode OCI image index: %w", err)
	}
	if err := writeTarBytes(tw, "index.json", indexBytes); err != nil {
		return err
	}
	return nil
}

func writeImageSaveLayer(tw *tar.Writer, spoolDirectory string, layer v1.Layer, seenDockerLayers, seenOCIBlobs map[string]bool) error {
	digest, err := layer.Digest()
	if err != nil {
		return fmt.Errorf("read image layer digest: %w", err)
	}
	size, err := layer.Size()
	if err != nil {
		return fmt.Errorf("read image layer size: %w", err)
	}
	key := digest.String()
	needDocker := !seenDockerLayers[key]
	needOCI := !seenOCIBlobs[key]
	if !needDocker && !needOCI {
		return nil
	}

	spoolPath := filepath.Join(spoolDirectory, digest.Hex)
	spool, err := os.Create(spoolPath)
	if err != nil {
		return fmt.Errorf("create image layer spool: %w", err)
	}
	compressed, err := layer.Compressed()
	if err != nil {
		_ = spool.Close()
		return fmt.Errorf("read image layer: %w", err)
	}
	dockerName := digest.Hex + ".tar.gz"
	if needDocker {
		if err := tw.WriteHeader(&tar.Header{
			Name: dockerName, Mode: 0o644, Size: size, Typeflag: tar.TypeReg,
		}); err != nil {
			_ = compressed.Close()
			_ = spool.Close()
			return fmt.Errorf("write Docker image layer header: %w", err)
		}
	}
	var written int64
	if needDocker {
		written, err = io.Copy(io.MultiWriter(tw, spool), compressed)
	} else {
		written, err = io.Copy(spool, compressed)
	}
	closeReaderErr := compressed.Close()
	closeSpoolErr := spool.Close()
	if err != nil {
		return fmt.Errorf("write image layer: %w", err)
	}
	if closeReaderErr != nil {
		return fmt.Errorf("close image layer reader: %w", closeReaderErr)
	}
	if closeSpoolErr != nil {
		return fmt.Errorf("close image layer spool: %w", closeSpoolErr)
	}
	if written != size {
		return fmt.Errorf("image layer %s size changed while reading: expected %d, read %d", key, size, written)
	}

	if needOCI {
		file, err := os.Open(spoolPath)
		if err != nil {
			return fmt.Errorf("open image layer spool: %w", err)
		}
		err = writeTarReader(tw, ociBlobPath(digest), file, size)
		closeErr := file.Close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return fmt.Errorf("close image layer spool: %w", closeErr)
		}
	}
	seenDockerLayers[key] = true
	seenOCIBlobs[key] = true
	return nil
}

func writeOCITarBlobOnce(tw *tar.Writer, seen map[string]bool, digest v1.Hash, content []byte) error {
	key := digest.String()
	if seen[key] {
		return nil
	}
	if err := writeTarBytes(tw, ociBlobPath(digest), content); err != nil {
		return err
	}
	seen[key] = true
	return nil
}

func writeTarBytes(tw *tar.Writer, name string, content []byte) error {
	return writeTarReader(tw, name, strings.NewReader(string(content)), int64(len(content)))
}

func writeTarReader(tw *tar.Writer, name string, reader io.Reader, size int64) error {
	if err := tw.WriteHeader(&tar.Header{
		Name: name, Mode: 0o644, Size: size, Typeflag: tar.TypeReg,
	}); err != nil {
		return fmt.Errorf("write archive member %s: %w", name, err)
	}
	if _, err := io.Copy(tw, reader); err != nil {
		return fmt.Errorf("write archive member %s: %w", name, err)
	}
	return nil
}

func imageSaveNames(r *http.Request) []string {
	values := r.URL.Query()["names"]
	result := []string{}
	seen := map[string]bool{}
	for _, value := range values {
		for _, nameValue := range strings.Split(value, ",") {
			nameValue = strings.TrimSpace(nameValue)
			if nameValue == "" || seen[nameValue] {
				continue
			}
			seen[nameValue] = true
			result = append(result, nameValue)
		}
	}
	return result
}

// savedImageReference chooses the user-facing name recorded in the Docker-save
// manifest. A local tag is preferred; untagged images fall back to their
// immutable digest reference so their identity is still unambiguous.
func savedImageReference(image ImageRecord) (name.Reference, error) {
	candidates := append([]string{}, image.RepoTags...)
	candidates = append(candidates, image.RepoDigests...)
	candidates = append(candidates, image.DigestRef)
	for _, candidate := range candidates {
		candidate = strings.TrimSpace(candidate)
		if candidate == "" {
			continue
		}
		parsed, err := name.ParseReference(candidate, name.StrictValidation)
		if err == nil {
			return parsed, nil
		}
	}
	return nil, fail(409, "image %s has no valid tag or digest reference for an archive", image.ID)
}

// imageManifestReference requires an immutable digest. Fetching a user-facing
// tag here would reintroduce a registry tag-replacement race between inspect
// and save.
func imageManifestReference(image ImageRecord) (name.Reference, error) {
	candidates := append([]string{image.DigestRef}, image.RepoDigests...)
	for _, candidate := range candidates {
		candidate = strings.TrimSpace(candidate)
		if candidate == "" || !strings.Contains(candidate, "@sha256:") {
			continue
		}
		parsed, err := name.NewDigest(candidate, name.StrictValidation)
		if err == nil {
			return parsed, nil
		}
	}
	return nil, fail(409, "image %s has no immutable registry manifest digest; registry-backed operations require a pulled, loaded, or built image", image.ID)
}

func (e *Engine) imageSaveRegistryAuth(ctx context.Context, image ImageRecord, reference name.Reference) (authn.Authenticator, error) {
	host := normalizeRegistryAuthHost(reference.Context().RegistryStr())
	if image.PullSecret != "" {
		auth, err := e.readImageRegistrySecret(ctx, image.PullSecret, host, image.PullSecret == e.cfg.RegistryRuntimeSecret)
		if err != nil {
			return nil, err
		}
		if auth != nil {
			return auth, nil
		}
	}
	runtimeHosts := []string{
		normalizeRegistryAuthHost(e.buildRuntimeRepository),
		normalizeRegistryAuthHost(e.cfg.BuildKitRuntime),
		normalizeRegistryAuthHost(e.cfg.RegistryRuntime),
	}
	for _, runtimeHost := range runtimeHosts {
		if runtimeHost == "" || runtimeHost != host || e.cfg.RegistryRuntimeSecret == "" {
			continue
		}
		auth, err := e.readImageRegistrySecret(ctx, e.cfg.RegistryRuntimeSecret, host, true)
		if err != nil {
			return nil, err
		}
		if auth != nil {
			return auth, nil
		}
	}
	if e.buildRuntimeAuth != nil && normalizeRegistryAuthHost(e.buildRuntimeRepository) == host {
		return registryAuthn(e.buildRuntimeAuth), nil
	}
	return authn.Anonymous, nil
}

func (e *Engine) readImageRegistrySecret(ctx context.Context, nameValue, host string, operatorSecret bool) (authn.Authenticator, error) {
	secret, err := e.client.CoreV1().Secrets(e.namespace).Get(ctx, nameValue, meta.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, fail(502, "registry pull Secret %s is no longer available", nameValue)
	}
	if err != nil {
		return nil, err
	}
	if !operatorSecret && !e.owns(secret, "image") {
		return nil, fail(409, "registry pull Secret %s is not owned by this dink instance", nameValue)
	}
	payload := secret.Data[core.DockerConfigJsonKey]
	if len(payload) == 0 {
		return nil, errors.New("registry pull Secret has no .dockerconfigjson")
	}
	var file registryAuthFile
	if err := json.Unmarshal(payload, &file); err != nil {
		return nil, errors.New("registry pull Secret is not valid Docker config JSON")
	}
	keys := make([]string, 0, len(file.Auths))
	for key := range file.Auths {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		if normalizeRegistryAuthHost(key) != normalizeRegistryAuthHost(host) {
			continue
		}
		auth, err := authenticatorFromEntry(file.Auths[key])
		if err != nil {
			return nil, err
		}
		return auth, nil
	}
	return nil, nil
}

func registryAuthn(auth *RegistryAuth) authn.Authenticator {
	username, password := auth.Username, auth.Password
	if username == "" && auth.Auth != "" {
		if decoded, err := base64.StdEncoding.DecodeString(auth.Auth); err == nil {
			username, password, _ = strings.Cut(string(decoded), ":")
		}
	}
	return authn.FromConfig(authn.AuthConfig{
		Username: username, Password: password,
		IdentityToken: auth.IdentityToken, RegistryToken: auth.RegistryToken,
	})
}
