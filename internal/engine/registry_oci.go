package engine

import (
	"archive/tar"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/layout"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/types"
)

const (
	ociLayoutVersion      = "1.0.0"
	maxOCIArchiveDepth    = 4
	maxOCIArchiveChildren = 512
	ociRefNameAnnotation  = "org.opencontainers.image.ref.name"
)

// ociArchiveInspection is the validated top-level content of an OCI image
// layout archive (oci-layout + index.json + blobs/). It carries no extracted
// path; Load extracts only after every referenced blob has been checked.
type ociArchiveInspection struct {
	Descriptors []ociArchiveDescriptor
}

type ociArchiveDescriptor struct {
	MediaType types.MediaType
	Digest    v1.Hash
	Size      int64
	Tag       string
}

// scanImageArchive validates every tar member before the archive is reopened or
// extracted. Links, devices, and unsafe paths are rejected so a malicious
// archive cannot redirect a blob read through the filesystem.
func scanImageArchive(archive string) (map[string]int64, error) {
	file, err := os.Open(archive)
	if err != nil {
		return nil, fmt.Errorf("open image archive: %w", err)
	}
	defer file.Close()
	regular := map[string]int64{}
	reader := tar.NewReader(file)
	entries := 0
	for {
		header, err := reader.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fail(400, "image archive is not a valid tar stream: %v", err)
		}
		entries++
		if entries > maxImageLoadEntries {
			return nil, fail(413, "image archive contains too many entries")
		}
		if !safeArchivePath(header.Name) {
			return nil, fail(400, "image archive contains an unsafe path")
		}
		switch header.Typeflag {
		case tar.TypeReg, tar.TypeRegA:
			if _, exists := regular[header.Name]; exists {
				return nil, fail(400, "image archive contains duplicate member %q", header.Name)
			}
			regular[header.Name] = header.Size
		case tar.TypeDir:
			// Directory entries are harmless but are not referenced by an image
			// manifest. They are accepted for compatibility with legacy saves.
		default:
			return nil, fail(400, "image archive contains unsupported member type for %q", header.Name)
		}
	}
	return regular, nil
}

func inspectDockerImageArchive(archive string, regular map[string]int64) ([]dockerArchiveDescriptor, error) {
	manifestBytes, err := readArchiveMember(archive, "manifest.json", maxImageArchiveJSON)
	if err != nil {
		return nil, err
	}
	var descriptors []dockerArchiveDescriptor
	if err := json.Unmarshal(manifestBytes, &descriptors); err != nil {
		return nil, fail(400, "image archive manifest.json is not valid JSON")
	}
	if len(descriptors) == 0 {
		return nil, fail(400, "image archive manifest.json contains no images")
	}
	if len(descriptors) > maxImageArchiveDescriptors {
		return nil, fail(413, "image archive contains too many images")
	}
	seenTags := map[string]bool{}
	for i := range descriptors {
		descriptor := &descriptors[i]
		if !safeArchivePath(descriptor.Config) {
			return nil, fail(400, "image archive references an unsafe config path")
		}
		if _, ok := regular[descriptor.Config]; !ok {
			return nil, fail(400, "image archive is missing its config file")
		}
		for _, layer := range descriptor.Layers {
			if !safeArchivePath(layer) {
				return nil, fail(400, "image archive references an unsafe layer path")
			}
			if _, ok := regular[layer]; !ok {
				return nil, fail(400, "image archive is missing a referenced layer")
			}
		}
		if len(descriptor.RepoTags) > 64 {
			return nil, fail(400, "image archive contains too many tags for one image")
		}
		for _, value := range descriptor.RepoTags {
			tag, err := name.NewTag(normalizeImageReference(value), name.StrictValidation)
			if err != nil {
				return nil, fail(400, "image archive contains an invalid tag")
			}
			if seenTags[tag.Name()] {
				return nil, fail(400, "image archive contains a duplicate tag")
			}
			seenTags[tag.Name()] = true
		}
	}
	return descriptors, nil
}

// inspectOCIImageArchive validates an OCI image layout before extraction. It
// checks index descriptors, then recursively verifies that every referenced
// manifest/index, config, and layer blob exists, matches its declared size, and
// hashes to its declared sha256 digest. A mismatched descriptor never reaches
// the registry push path.
func inspectOCIImageArchive(archive string, regular map[string]int64) (*ociArchiveInspection, error) {
	layoutBytes, err := readArchiveMember(archive, "oci-layout", 64<<10)
	if err != nil {
		return nil, err
	}
	var layoutDocument struct {
		Version string `json:"imageLayoutVersion"`
	}
	if err := json.Unmarshal(layoutBytes, &layoutDocument); err != nil {
		return nil, fail(400, "image archive oci-layout is not valid JSON")
	}
	if layoutDocument.Version != ociLayoutVersion {
		return nil, fail(400, "image archive uses unsupported OCI image layout version %q", layoutDocument.Version)
	}
	indexBytes, err := readArchiveMember(archive, "index.json", maxImageArchiveJSON)
	if err != nil {
		return nil, err
	}
	var index struct {
		SchemaVersion int             `json:"schemaVersion"`
		Manifests     []v1.Descriptor `json:"manifests"`
	}
	if err := json.Unmarshal(indexBytes, &index); err != nil {
		return nil, fail(400, "image archive index.json is not valid JSON")
	}
	if index.SchemaVersion != 2 {
		return nil, fail(400, "image archive index.json must use schemaVersion 2")
	}
	if len(index.Manifests) == 0 {
		return nil, fail(400, "image archive index.json contains no images")
	}
	if len(index.Manifests) > maxImageArchiveDescriptors {
		return nil, fail(413, "image archive contains too many images")
	}
	inspection := &ociArchiveInspection{}
	seenTags := map[string]bool{}
	budget := maxOCIArchiveChildren
	for i := range index.Manifests {
		descriptor := &index.Manifests[i]
		if !descriptor.MediaType.IsImage() && !descriptor.MediaType.IsIndex() {
			return nil, fail(400, "image archive index.json contains an unsupported media type %q", descriptor.MediaType)
		}
		if err := validateOCIObject(archive, regular, *descriptor, 0, &budget); err != nil {
			return nil, err
		}
		tag := ""
		if raw := strings.TrimSpace(descriptor.Annotations[ociRefNameAnnotation]); raw != "" {
			parsed, err := name.NewTag(normalizeImageReference(raw), name.StrictValidation)
			if err != nil {
				return nil, fail(400, "image archive contains an invalid ref.name annotation")
			}
			tag = parsed.Name()
			if seenTags[tag] {
				return nil, fail(400, "image archive contains a duplicate tag")
			}
			seenTags[tag] = true
		}
		inspection.Descriptors = append(inspection.Descriptors, ociArchiveDescriptor{
			MediaType: descriptor.MediaType, Digest: descriptor.Digest, Size: descriptor.Size, Tag: tag,
		})
	}
	return inspection, nil
}

func validateOCIObject(archive string, regular map[string]int64, descriptor v1.Descriptor, depth int, budget *int) error {
	if depth > maxOCIArchiveDepth {
		return fail(400, "image archive nests indexes too deeply")
	}
	if *budget <= 0 {
		return fail(413, "image archive contains too many descriptors")
	}
	*budget--
	if descriptor.Digest.Algorithm != "sha256" || descriptor.Digest.Hex == "" || descriptor.Size <= 0 {
		return fail(400, "image archive contains an invalid descriptor")
	}
	blobName := "blobs/" + descriptor.Digest.Algorithm + "/" + descriptor.Digest.Hex
	size, ok := regular[blobName]
	if !ok {
		return fail(400, "image archive is missing a referenced blob")
	}
	if size != descriptor.Size {
		return fail(400, "image archive blob size does not match its descriptor")
	}
	blobBytes, err := readArchiveMember(archive, blobName, maxImageArchiveJSON)
	if err != nil {
		return err
	}
	actual := sha256.Sum256(blobBytes)
	if "sha256:"+hex.EncodeToString(actual[:]) != descriptor.Digest.String() {
		return fail(400, "image archive blob digest does not match its descriptor")
	}
	switch {
	case descriptor.MediaType.IsImage():
		var manifest v1.Manifest
		if err := json.Unmarshal(blobBytes, &manifest); err != nil {
			return fail(400, "image archive manifest is not valid JSON")
		}
		if manifest.SchemaVersion != 2 {
			return fail(400, "image archive manifest must use schemaVersion 2")
		}
		if err := validateOCIBlobDescriptor(archive, regular, manifest.Config); err != nil {
			return err
		}
		configBytes, err := readArchiveMember(archive, ociBlobPath(manifest.Config.Digest), maxImageArchiveJSON)
		if err != nil {
			return err
		}
		var config struct {
			Architecture string `json:"architecture"`
			OS           string `json:"os"`
		}
		if err := json.Unmarshal(configBytes, &config); err != nil {
			return fail(400, "image archive config is not valid JSON")
		}
		for _, layer := range manifest.Layers {
			if err := validateOCIBlobDescriptor(archive, regular, layer); err != nil {
				return err
			}
		}
		return nil
	case descriptor.MediaType.IsIndex():
		var childIndex v1.IndexManifest
		if err := json.Unmarshal(blobBytes, &childIndex); err != nil {
			return fail(400, "image archive nested index is not valid JSON")
		}
		if childIndex.SchemaVersion != 2 {
			return fail(400, "image archive nested index must use schemaVersion 2")
		}
		if len(childIndex.Manifests) == 0 {
			return fail(400, "image archive nested index contains no manifests")
		}
		for _, child := range childIndex.Manifests {
			if !child.MediaType.IsImage() && !child.MediaType.IsIndex() {
				return fail(400, "image archive nested index contains an unsupported media type %q", child.MediaType)
			}
			if err := validateOCIObject(archive, regular, child, depth+1, budget); err != nil {
				return err
			}
		}
		return nil
	default:
		return fail(400, "image archive contains an unsupported descriptor media type %q", descriptor.MediaType)
	}
}

func validateOCIBlobDescriptor(archive string, regular map[string]int64, descriptor v1.Descriptor) error {
	if descriptor.Digest.Algorithm != "sha256" || descriptor.Digest.Hex == "" || descriptor.Size < 0 {
		return fail(400, "image archive contains an invalid blob descriptor")
	}
	blobName := ociBlobPath(descriptor.Digest)
	size, ok := regular[blobName]
	if !ok {
		return fail(400, "image archive is missing a referenced blob")
	}
	if size != descriptor.Size {
		return fail(400, "image archive blob size does not match its descriptor")
	}
	actual, err := hashArchiveMember(archive, blobName, descriptor.Size)
	if err != nil {
		return err
	}
	if actual.String() != descriptor.Digest.String() {
		return fail(400, "image archive blob digest does not match its descriptor")
	}
	return nil
}

func ociBlobPath(digest v1.Hash) string {
	return "blobs/" + digest.Algorithm + "/" + digest.Hex
}

// hashArchiveMember streams a tar member through sha256 without loading the
// whole blob into memory. Layer blobs can be large; only manifests and configs
// are read into bounded buffers.
func hashArchiveMember(archive, wanted string, expectedSize int64) (v1.Hash, error) {
	file, err := os.Open(archive)
	if err != nil {
		return v1.Hash{}, fmt.Errorf("open image archive: %w", err)
	}
	defer file.Close()
	reader := tar.NewReader(file)
	for {
		header, err := reader.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return v1.Hash{}, fail(400, "image archive is not a valid tar stream")
		}
		if header.Name != wanted {
			continue
		}
		if header.Size != expectedSize {
			return v1.Hash{}, fail(400, "image archive blob size does not match its descriptor")
		}
		hasher := sha256.New()
		written, err := io.Copy(hasher, io.LimitReader(reader, expectedSize+1))
		if err != nil {
			return v1.Hash{}, fail(400, "read image archive blob: %v", err)
		}
		if written != expectedSize {
			return v1.Hash{}, fail(400, "image archive blob size does not match its descriptor")
		}
		return v1.Hash{Algorithm: "sha256", Hex: hex.EncodeToString(hasher.Sum(nil))}, nil
	}
	return v1.Hash{}, fail(400, "image archive is missing a referenced blob")
}

// extractOCILayout writes the validated layout into a private temporary
// directory so go-containerregistry's layout package can open it by path. Only
// oci-layout, index.json, and blobs/ members are written; the tar scan already
// rejected links, traversal, and unsafe names.
func extractOCILayout(archive string, regular map[string]int64) (string, error) {
	directory, err := os.MkdirTemp("", "dink-oci-layout-*")
	if err != nil {
		return "", fmt.Errorf("create OCI layout workspace: %w", err)
	}
	cleanup := func(cause error) (string, error) {
		_ = os.RemoveAll(directory)
		return "", cause
	}
	source, err := os.Open(archive)
	if err != nil {
		return cleanup(fmt.Errorf("open image archive: %w", err))
	}
	defer source.Close()
	reader := tar.NewReader(source)
	for {
		header, err := reader.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return cleanup(fail(400, "image archive is not a valid tar stream"))
		}
		if header.Typeflag != tar.TypeReg && header.Typeflag != tar.TypeRegA {
			continue
		}
		if header.Name != "oci-layout" && header.Name != "index.json" && !strings.HasPrefix(header.Name, "blobs/") {
			continue
		}
		target := filepath.Join(directory, filepath.FromSlash(header.Name))
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return cleanup(fmt.Errorf("prepare OCI layout workspace: %w", err))
		}
		file, err := os.OpenFile(target, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err != nil {
			return cleanup(fmt.Errorf("write OCI layout workspace: %w", err))
		}
		written, copyErr := io.Copy(file, io.LimitReader(reader, header.Size+1))
		closeErr := file.Close()
		if copyErr != nil {
			return cleanup(fail(400, "read image archive member: %v", copyErr))
		}
		if written != header.Size {
			return cleanup(fail(400, "image archive member size changed while reading"))
		}
		if closeErr != nil {
			return cleanup(fmt.Errorf("write OCI layout workspace: %w", closeErr))
		}
	}
	return directory, nil
}

func (b RegistryImageBackend) importOCIArchiveImage(ctx context.Context, directory string, descriptor ociArchiveDescriptor, pushAuth authn.Authenticator) (ImageRecord, error) {
	root, err := layout.ImageIndexFromPath(directory)
	if err != nil {
		return ImageRecord{}, fail(400, "open OCI image layout: %v", err)
	}
	var (
		image     v1.Image
		index     v1.ImageIndex
		digest    v1.Hash
		mediaType types.MediaType
	)
	if descriptor.MediaType.IsIndex() {
		index, err = root.ImageIndex(descriptor.Digest)
		if err != nil {
			return ImageRecord{}, fail(400, "read OCI image index: %v", err)
		}
		digest, err = index.Digest()
		if err != nil {
			return ImageRecord{}, fail(400, "read OCI image index digest: %v", err)
		}
		mediaType = types.OCIImageIndex
	} else {
		image, err = root.Image(descriptor.Digest)
		if err != nil {
			return ImageRecord{}, fail(400, "read OCI image manifest: %v", err)
		}
		digest, err = image.Digest()
		if err != nil {
			return ImageRecord{}, fail(400, "read OCI image manifest digest: %v", err)
		}
		mediaType = types.OCIManifestSchema1
	}
	if digest != descriptor.Digest {
		return ImageRecord{}, fail(400, "OCI image layout digest does not match its descriptor")
	}
	configImage := image
	if configImage == nil {
		configImage, err = selectBuildImageFromIndex(index, "")
		if err != nil {
			return ImageRecord{}, fail(400, "OCI image index has no runnable image: %v", err)
		}
	}
	configName, err := configImage.ConfigName()
	if err != nil {
		return ImageRecord{}, fail(400, "read OCI image config digest: %v", err)
	}
	rawConfig, err := configImage.RawConfigFile()
	if err != nil {
		return ImageRecord{}, fail(400, "read OCI image config: %v", err)
	}
	var config struct {
		Created      time.Time `json:"created"`
		Architecture string    `json:"architecture"`
		Variant      string    `json:"variant"`
		OS           string    `json:"os"`
		Config       struct {
			Labels map[string]string `json:"Labels"`
		} `json:"config"`
	}
	if err := json.Unmarshal(rawConfig, &config); err != nil {
		return ImageRecord{}, fail(400, "OCI image config is not valid JSON")
	}
	childManifest, err := configImage.Manifest()
	if err != nil {
		return ImageRecord{}, fail(400, "read OCI image manifest: %v", err)
	}
	var layerSize int64
	layerSizes := make([]int64, 0, len(childManifest.Layers))
	for _, layer := range childManifest.Layers {
		layerSize += layer.Size
		layerSizes = append(layerSizes, layer.Size)
	}

	identity := "id:" + configName.String()
	if descriptor.Tag != "" {
		tag, err := name.NewTag(descriptor.Tag, name.StrictValidation)
		if err == nil {
			identity = tag.Context().Name()
		}
	}
	pushRepo, err := scopedRepository(b.PushRepository, b.InstanceIdentity, identity)
	if err != nil {
		return ImageRecord{}, err
	}
	runtimeBase := b.RuntimeRepository
	if strings.TrimSpace(runtimeBase) == "" {
		runtimeBase = b.PushRepository
	}
	runtimeRepo, err := scopedRepository(runtimeBase, b.InstanceIdentity, identity)
	if err != nil {
		return ImageRecord{}, err
	}
	destination := pushRepo.Tag("sha256-" + digest.Hex)
	options := []remote.Option{remote.WithContext(ctx), remote.WithAuth(pushAuth)}
	if mediaType == types.OCIImageIndex {
		err = remote.WriteIndex(destination, index, options...)
	} else {
		err = remote.Write(destination, image, options...)
	}
	if err != nil {
		return ImageRecord{}, fail(502, "push loaded OCI image to the configured registry: %v", err)
	}
	head, err := remote.Head(destination, options...)
	if err != nil {
		return ImageRecord{}, fail(502, "verify loaded OCI image push: %v", err)
	}
	if head.Digest != digest {
		return ImageRecord{}, fail(502, "registry stored loaded OCI image as %s, expected %s", head.Digest, digest)
	}

	record := ImageRecord{
		ID: "sha256:" + configName.Hex, Created: config.Created,
		Size: layerSize, LayerSizes: layerSizes, Architecture: config.Architecture, Variant: config.Variant, OS: config.OS,
		Config: rawConfig, Labels: config.Config.Labels,
		DigestRef: runtimeRepo.Digest(digest.String()).Name(),
	}
	if descriptor.Tag != "" {
		tag, err := name.NewTag(descriptor.Tag, name.StrictValidation)
		if err != nil {
			return ImageRecord{}, fail(400, "image archive contains an invalid tag")
		}
		record.RepoTags = []string{tag.Name()}
		record.RepoDigests = []string{tag.Context().Digest(digest.String()).Name()}
		record.Ref = tag.Name()
	} else {
		record.Ref = record.DigestRef
	}
	if record.Created.IsZero() {
		record.Created = time.Now().UTC()
	}
	return record, nil
}
