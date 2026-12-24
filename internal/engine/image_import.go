package engine

import (
	"archive/tar"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/tarball"
)

// ImportOptions describes one docker import request. Reference is empty when
// the client did not ask for a tag; Moby still creates an untagged image in
// that case. Changes are Dockerfile instructions applied to the image
// configuration, matching docker import --change.
type ImportOptions struct {
	Reference string
	Changes   []string
	Platform  Platform
	Comment   string
	// Config, when set, seeds the resulting image configuration from a
	// container's runtime config (docker commit). Plain import leaves it nil
	// so the empty base image config is used unchanged.
	Config *ContainerConfig
	Author string
}

// defaultImageImportMaxBytes mirrors the engine's default image archive size
// limit so value literals that do not set RegistryImageBackend.MaxBytes still
// enforce a bounded decode.
const defaultImageImportMaxBytes = int64(4 << 30)

// importImageHandler implements the import branch of POST /images/create.
// Docker expresses import as fromSrc=<source>; the pull branch uses fromImage
// instead, so the two cannot be confused by a well-formed client.
func (e *Engine) importImageHandler(w http.ResponseWriter, r *http.Request, fromSrc string) error {
	if fromSrc != "-" {
		// Moby fetches fromSrc over plain HTTP. dink deliberately refuses to
		// make the daemon originate arbitrary HTTP requests; pipe the tar over
		// stdin instead, which is what the Docker CLI does for local files.
		return fail(501, "docker import from a URL is not supported by dink; pipe the filesystem archive over stdin")
	}
	importer, ok := e.images.(interface {
		Import(context.Context, io.Reader, ImportOptions) (ImageRecord, error)
	})
	if !ok {
		return fail(501, "docker import is not configured; dink needs a registry push backend (--registry-push)")
	}
	repository := strings.TrimSpace(r.URL.Query().Get("repo"))
	tag := strings.TrimSpace(r.URL.Query().Get("tag"))
	reference := ""
	if repository != "" {
		reference = repository
		if tag != "" {
			lastSlash := strings.LastIndex(reference, "/")
			lastColon := strings.LastIndex(reference, ":")
			if lastColon <= lastSlash {
				reference += ":" + tag
			}
		}
		if _, err := name.NewTag(reference); err != nil {
			return fail(400, "invalid image reference %q: %v", reference, err)
		}
	} else if tag != "" {
		return fail(400, "tag requires a repository")
	}
	platform, err := parsePlatformQuery(r.URL.Query().Get("platform"))
	if err != nil {
		return err
	}
	if r.Body == nil {
		return fail(400, "docker import requires a filesystem archive on standard input")
	}
	body := http.MaxBytesReader(w, r.Body, e.cfg.ImageLoadMaxBytes)
	image, err := importer.Import(r.Context(), body, ImportOptions{
		Reference: reference,
		Changes:   r.URL.Query()["changes"],
		Platform:  platform,
		Comment:   strings.TrimSpace(r.URL.Query().Get("message")),
	})
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			return fail(413, "image archive exceeds the configured size limit")
		}
		return err
	}
	if e.cfg.RegistryRuntimeSecret != "" {
		image.PullSecret = e.cfg.RegistryRuntimeSecret
	}
	if err := e.upsertImage(r.Context(), image); err != nil {
		return err
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(PullProgress{Status: image.ID})
	e.emit("image", "import", image.ID, map[string]string{"name": image.Ref})
	return nil
}

// Import registers an uncompressed, gzip-compressed, or zstd-compressed root
// filesystem tar as an image. The archive is validated as a tar stream but is
// never extracted by dink. The resulting image is pushed to the same
// scope-local repository used by image load, and workloads run the immutable
// runtime digest rather than a daemon-local layer store.
func (b RegistryImageBackend) Import(ctx context.Context, archive io.Reader, opts ImportOptions) (ImageRecord, error) {
	if strings.TrimSpace(b.PushRepository) == "" {
		return ImageRecord{}, fail(501, "docker import is not configured; start dink with --registry-push")
	}
	spool, err := os.CreateTemp("", "dink-image-import-*")
	if err != nil {
		return ImageRecord{}, fmt.Errorf("create image import spool: %w", err)
	}
	path := spool.Name()
	defer os.Remove(path)
	size, copyErr := io.Copy(spool, archive)
	closeErr := spool.Close()
	if copyErr != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(copyErr, &tooLarge) {
			return ImageRecord{}, fail(413, "image archive exceeds the configured size limit")
		}
		return ImageRecord{}, fmt.Errorf("read image archive: %w", copyErr)
	}
	if closeErr != nil {
		return ImageRecord{}, fmt.Errorf("close image import spool: %w", closeErr)
	}
	if size == 0 {
		return ImageRecord{}, fail(400, "image archive is empty")
	}
	limit := b.MaxBytes
	if limit <= 0 {
		limit = defaultImageImportMaxBytes
	}
	// tarball.LayerFromFile understands identity, gzip, and zstd streams. Docker
	// also accepts bzip2 and xz for import, so decode those into a bounded
	// identity-tar staging file before validation and upload.
	compression, err := detectImportCompression(path)
	if err != nil {
		return ImageRecord{}, err
	}
	layerPath := path
	switch compression {
	case archiveCompressionBzip2, archiveCompressionXZ:
		decodedPath, err := decodeImportArchive(path, compression, limit)
		if err != nil {
			return ImageRecord{}, err
		}
		defer os.Remove(decodedPath)
		layerPath = decodedPath
	}
	if err := validateImportTar(layerPath); err != nil {
		return ImageRecord{}, err
	}
	layer, err := tarball.LayerFromFile(layerPath)
	if err != nil {
		return ImageRecord{}, fail(400, "image archive is not a readable tar layer: %v", err)
	}
	image, err := mutate.AppendLayers(empty.Image, layer)
	if err != nil {
		return ImageRecord{}, fail(400, "assemble imported image: %v", err)
	}
	config, err := image.ConfigFile()
	if err != nil {
		return ImageRecord{}, fmt.Errorf("read imported image config: %w", err)
	}
	created := time.Now().UTC()
	effective := opts.Platform.normalized()
	if effective.IsZero() {
		effective = runtimePlatform()
	}
	config.Created = v1.Time{Time: created}
	config.OS = effective.OS
	config.Architecture = effective.Architecture
	config.Variant = effective.Variant
	if opts.Config != nil {
		applyContainerConfig(config, opts.Config)
	}
	if author := strings.TrimSpace(opts.Author); author != "" {
		config.Author = author
	}
	comment := strings.TrimSpace(opts.Comment)
	if comment == "" {
		comment = "Imported from -"
	}
	createdBy := ""
	if opts.Config != nil {
		createdBy = "dink commit"
		if comment == "Imported from -" {
			comment = ""
		}
	}
	config.History = []v1.History{{Created: v1.Time{Time: created}, Comment: comment, CreatedBy: createdBy}}
	if err := applyImportChanges(config, opts.Changes); err != nil {
		return ImageRecord{}, err
	}
	image, err = mutate.ConfigFile(image, config)
	if err != nil {
		return ImageRecord{}, fail(400, "apply import changes: %v", err)
	}
	configName, err := image.ConfigName()
	if err != nil {
		return ImageRecord{}, fmt.Errorf("read imported image config digest: %w", err)
	}
	manifestDigest, err := image.Digest()
	if err != nil {
		return ImageRecord{}, fmt.Errorf("read imported image manifest digest: %w", err)
	}
	manifest, err := image.Manifest()
	if err != nil {
		return ImageRecord{}, fmt.Errorf("read imported image manifest: %w", err)
	}
	rawConfig, err := image.RawConfigFile()
	if err != nil {
		return ImageRecord{}, fmt.Errorf("read imported image config: %w", err)
	}
	var layerSize int64
	layerSizes := make([]int64, 0, len(manifest.Layers))
	for _, value := range manifest.Layers {
		layerSize += value.Size
		layerSizes = append(layerSizes, value.Size)
	}
	identity := "id:" + configName.String()
	var selected *name.Tag
	if opts.Reference != "" {
		tag, err := name.NewTag(opts.Reference)
		if err != nil {
			return ImageRecord{}, fail(400, "invalid image reference")
		}
		selected = &tag
		identity = tag.Context().Name()
	}
	pushAuth, err := b.pushAuthenticator()
	if err != nil {
		return ImageRecord{}, err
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
	options := []remote.Option{remote.WithContext(ctx), remote.WithAuth(pushAuth)}
	destination := pushRepo.Tag("sha256-" + manifestDigest.Hex)
	if err := remote.Write(destination, image, options...); err != nil {
		return ImageRecord{}, fail(502, "push imported image to the configured registry: %v", err)
	}
	head, err := remote.Head(destination, options...)
	if err != nil {
		return ImageRecord{}, fail(502, "verify imported image push: %v", err)
	}
	if head.Digest != manifestDigest {
		return ImageRecord{}, fail(502, "registry stored imported image as %s, expected %s", head.Digest, manifestDigest)
	}
	record := ImageRecord{
		ID: "sha256:" + configName.Hex, Created: created, Size: layerSize, LayerSizes: layerSizes,
		Architecture: config.Architecture, Variant: config.Variant, OS: config.OS,
		Config: rawConfig, Labels: config.Config.Labels,
		DigestRef: runtimeRepo.Digest(manifestDigest.String()).Name(),
	}
	if selected != nil {
		record.RepoTags = []string{selected.Name()}
		record.RepoDigests = []string{selected.Context().Digest(manifestDigest.String()).Name()}
		record.Ref = selected.Name()
	} else {
		record.RepoDigests = []string{record.DigestRef}
		record.Ref = record.DigestRef
	}
	return record, nil
}

// detectImportCompression identifies the compression wrapper on a spooled
// image archive. zstd is intentionally reported as identity because
// tarball.LayerFromFile decodes it; bzip2 and xz are decoded by Import itself.
func detectImportCompression(path string) (archiveCompression, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("open image archive: %w", err)
	}
	defer file.Close()
	prefix := make([]byte, len(xzArchiveMagic))
	n, err := io.ReadFull(file, prefix)
	if err != nil && err != io.ErrUnexpectedEOF && err != io.EOF {
		return "", fmt.Errorf("read image archive header: %w", err)
	}
	return detectArchiveCompression(prefix[:n]), nil
}

// decodeImportArchive expands a bzip2 or xz archive into a bounded staging
// file. The decoded byte limit matches the wire limit so a small compressed
// stream cannot expand without bound.
func decodeImportArchive(path string, compression archiveCompression, limit int64) (string, error) {
	source, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("open image archive: %w", err)
	}
	defer source.Close()
	decoder, err := decodeArchiveStream(compression, source)
	if err != nil {
		return "", fail(400, "decompress image archive: %v", err)
	}
	defer decoder.Close()
	decoded, err := os.CreateTemp("", "dink-image-import-decoded-*")
	if err != nil {
		return "", fmt.Errorf("create decoded image archive: %w", err)
	}
	name := decoded.Name()
	if err := decoded.Chmod(0o600); err != nil {
		_ = decoded.Close()
		_ = os.Remove(name)
		return "", fmt.Errorf("secure decoded image archive: %w", err)
	}
	// Copy one byte past the limit so an oversized stream is detected without
	// writing unbounded data to disk.
	written, copyErr := io.Copy(decoded, io.LimitReader(decoder, limit+1))
	closeErr := decoded.Close()
	if copyErr != nil {
		_ = os.Remove(name)
		return "", fail(400, "decompress image archive: %v", copyErr)
	}
	if closeErr != nil {
		_ = os.Remove(name)
		return "", fmt.Errorf("close decoded image archive: %w", closeErr)
	}
	if written > limit {
		_ = os.Remove(name)
		return "", fail(413, "decompressed image archive exceeds the configured size limit")
	}
	return name, nil
}

// validateImportTar rejects garbage before dink pushes a layer that kubelet
// cannot unpack. It accepts identity, gzip, and zstd streams because
// tarball.LayerFromFile detects those. bzip2 and xz are decoded to identity tar
// by Import before this check, so they are rejected here only if that step was
// bypassed.
func validateImportTar(path string) error {
	file, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("open image archive: %w", err)
	}
	defer file.Close()
	magic := make([]byte, 4)
	n, err := io.ReadFull(file, magic)
	if err != nil && err != io.ErrUnexpectedEOF && err != io.EOF {
		return fmt.Errorf("read image archive header: %w", err)
	}
	if n >= 3 && magic[0] == 0x42 && magic[1] == 0x5a && magic[2] == 0x68 {
		return fail(400, "bzip2-compressed import archives are not supported; use tar or tar.gz")
	}
	if n >= 6 && magic[0] == 0xfd && magic[1] == 0x37 && magic[2] == 0x7a && magic[3] == 0x58 {
		return fail(400, "xz-compressed import archives are not supported; use tar or tar.gz")
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("rewind image archive: %w", err)
	}
	layer, err := tarball.LayerFromFile(path)
	if err != nil {
		return fail(400, "image archive is not a readable tar layer")
	}
	stream, err := layer.Uncompressed()
	if err != nil {
		return fail(400, "image archive is not a readable tar layer")
	}
	defer stream.Close()
	reader := tar.NewReader(stream)
	entries := 0
	for {
		header, err := reader.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fail(400, "image archive is not a valid tar stream")
		}
		entries++
		if entries > maxImageLoadEntries {
			return fail(413, "image archive contains too many entries")
		}
		if !safeImportPath(header.Name) {
			return fail(400, "image archive contains an unsafe path")
		}
	}
	return nil
}

// safeImportPath rejects paths that cannot describe a root filesystem entry.
// dink does not extract the layer, but a tar containing traversal components is
// never a valid Docker import input and is useful to reject early.
func safeImportPath(value string) bool {
	if value == "" || strings.ContainsRune(value, 0) || strings.Contains(value, "\\") {
		return false
	}
	clean := strings.TrimPrefix(value, "./")
	if clean == "" || clean == "." {
		return true
	}
	if strings.HasPrefix(clean, "/") {
		return false
	}
	for _, part := range strings.Split(clean, "/") {
		if part == ".." {
			return false
		}
	}
	return true
}

func applyImportChanges(config *v1.ConfigFile, changes []string) error {
	for _, raw := range changes {
		instruction, rest, ok := splitImportInstruction(raw)
		if !ok {
			return fail(400, "invalid import change %q", raw)
		}
		switch strings.ToUpper(instruction) {
		case "CMD", "ENTRYPOINT":
			value, err := parseImportCommand(rest)
			if err != nil {
				return err
			}
			if strings.EqualFold(instruction, "CMD") {
				config.Config.Cmd = value
			} else {
				config.Config.Entrypoint = value
			}
		case "ENV":
			pairs, err := importKeyValuePairs(rest)
			if err != nil {
				return err
			}
			for _, pair := range pairs {
				if config.Config.Env == nil {
					config.Config.Env = []string{}
				}
				config.Config.Env = setEnv(config.Config.Env, pair.Key, pair.Value)
			}
		case "LABEL":
			pairs, err := importKeyValuePairs(rest)
			if err != nil {
				return err
			}
			for _, pair := range pairs {
				if config.Config.Labels == nil {
					config.Config.Labels = map[string]string{}
				}
				config.Config.Labels[pair.Key] = pair.Value
			}
		case "EXPOSE":
			words, err := splitShellWords(rest)
			if err != nil || len(words) == 0 {
				return fail(400, "EXPOSE requires at least one port")
			}
			if config.Config.ExposedPorts == nil {
				config.Config.ExposedPorts = map[string]struct{}{}
			}
			for _, word := range words {
				spec := word
				if !strings.Contains(spec, "/") {
					spec += "/tcp"
				}
				port, protocol, err := parsePortSpec(spec)
				if err != nil || port < 1 {
					return fail(400, "invalid EXPOSE port %q", word)
				}
				config.Config.ExposedPorts[fmt.Sprintf("%d/%s", port, strings.ToLower(string(protocol)))] = struct{}{}
			}
		case "USER":
			if strings.TrimSpace(rest) == "" {
				return fail(400, "USER requires a value")
			}
			config.Config.User = strings.TrimSpace(rest)
		case "WORKDIR":
			if strings.TrimSpace(rest) == "" {
				return fail(400, "WORKDIR requires a value")
			}
			config.Config.WorkingDir = strings.TrimSpace(rest)
		case "VOLUME":
			words, err := splitShellWords(rest)
			if err != nil || len(words) == 0 {
				return fail(400, "VOLUME requires at least one path")
			}
			if config.Config.Volumes == nil {
				config.Config.Volumes = map[string]struct{}{}
			}
			for _, word := range words {
				if !strings.HasPrefix(word, "/") {
					return fail(400, "VOLUME paths must be absolute")
				}
				config.Config.Volumes[word] = struct{}{}
			}
		case "STOPSIGNAL":
			if strings.TrimSpace(rest) == "" {
				return fail(400, "STOPSIGNAL requires a value")
			}
			config.Config.StopSignal = strings.TrimSpace(rest)
		case "MAINTAINER":
			config.Author = strings.TrimSpace(rest)
		default:
			return fail(400, "import change %s is not supported by dink", strings.ToUpper(instruction))
		}
	}
	return nil
}

func splitImportInstruction(value string) (string, string, bool) {
	value = strings.TrimSpace(value)
	if value == "" {
		return "", "", false
	}
	index := strings.IndexAny(value, " \t")
	if index < 0 {
		return value, "", true
	}
	return value[:index], strings.TrimSpace(value[index+1:]), true
}

// parseImportCommand implements the CMD/ENTRYPOINT split used by Dockerfile and
// docker import --change: JSON array form is stored verbatim, shell form is
// wrapped in /bin/sh -c.
func parseImportCommand(value string) ([]string, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return nil, fail(400, "CMD/ENTRYPOINT requires a value")
	}
	if strings.HasPrefix(value, "[") {
		var result []string
		if err := json.Unmarshal([]byte(value), &result); err != nil {
			return nil, fail(400, "CMD/ENTRYPOINT JSON array is invalid")
		}
		return result, nil
	}
	return []string{"/bin/sh", "-c", value}, nil
}

type importKeyValue struct {
	Key   string
	Value string
}

// importKeyValuePairs parses ENV/LABEL pairs in order. The legacy two-token
// form ("ENV key value") is accepted in addition to key=value pairs.
func importKeyValuePairs(value string) ([]importKeyValue, error) {
	words, err := splitShellWords(value)
	if err != nil || len(words) == 0 {
		return nil, fail(400, "ENV/LABEL requires at least one key=value pair")
	}
	if len(words) == 2 && !strings.Contains(words[0], "=") {
		return []importKeyValue{{Key: words[0], Value: words[1]}}, nil
	}
	pairs := make([]importKeyValue, 0, len(words))
	for _, word := range words {
		key, item, ok := strings.Cut(word, "=")
		if !ok || key == "" {
			return nil, fail(400, "ENV/LABEL values must be key=value pairs")
		}
		pairs = append(pairs, importKeyValue{Key: key, Value: item})
	}
	return pairs, nil
}

func setEnv(values []string, key, value string) []string {
	prefix := key + "="
	for i := range values {
		if strings.HasPrefix(values[i], prefix) {
			values[i] = prefix + value
			return values
		}
	}
	return append(values, prefix+value)
}

// splitShellWords is intentionally small: it supports the quoting and escapes
// Docker CLI users use for --change values, and rejects unterminated quotes.
func splitShellWords(value string) ([]string, error) {
	words := []string{}
	var current strings.Builder
	var quote rune
	escaped := false
	started := false
	flush := func() {
		if started {
			words = append(words, current.String())
			current.Reset()
			started = false
		}
	}
	for _, r := range value {
		if escaped {
			current.WriteRune(r)
			started = true
			escaped = false
			continue
		}
		switch {
		case quote == 0 && r == '\\':
			escaped = true
		case quote == 0 && (r == '\'' || r == '"'):
			quote = r
			started = true
		case quote != 0 && r == quote:
			quote = 0
		case quote == 0 && (r == ' ' || r == '\t'):
			flush()
		default:
			current.WriteRune(r)
			started = true
		}
	}
	if escaped || quote != 0 {
		return nil, errors.New("unterminated quote or escape")
	}
	flush()
	return words, nil
}

// importPlatform validates a requested platform without depending on a
// registry pull. It mirrors the checks used by parsePlatformQuery.
func importPlatformValue(value Platform) (Platform, error) {
	value = value.normalized()
	if value.IsZero() {
		return Platform{}, nil
	}
	if !validPlatform(value) {
		return Platform{}, fail(400, "invalid platform specification")
	}
	return value, nil
}

var _ = strconv.Itoa

// applyContainerConfig seeds an image configuration from a container's runtime
// config for docker commit. Only fields Docker carries over from the container
// are copied; rootfs/layers, OS, architecture, and history are owned by the
// import pipeline so the pushed image stays internally consistent.
func applyContainerConfig(config *v1.ConfigFile, container *ContainerConfig) {
	if container == nil {
		return
	}
	config.Config.Env = append([]string{}, container.Env...)
	config.Config.Cmd = append([]string{}, container.Cmd...)
	config.Config.Entrypoint = append([]string{}, container.Entrypoint...)
	config.Config.WorkingDir = container.WorkingDir
	config.Config.User = container.User
	config.Config.StopSignal = container.StopSignal
	config.Config.Shell = append([]string{}, container.Shell...)
	config.Config.OnBuild = append([]string{}, container.OnBuild...)
	if len(container.Labels) > 0 {
		config.Config.Labels = make(map[string]string, len(container.Labels))
		for key, value := range container.Labels {
			config.Config.Labels[key] = value
		}
	}
	if len(container.ExposedPorts) > 0 {
		config.Config.ExposedPorts = make(map[string]struct{}, len(container.ExposedPorts))
		for port := range container.ExposedPorts {
			config.Config.ExposedPorts[port] = struct{}{}
		}
	}
	if len(container.Volumes) > 0 {
		config.Config.Volumes = make(map[string]struct{}, len(container.Volumes))
		for path := range container.Volumes {
			config.Config.Volumes[path] = struct{}{}
		}
	}
	if container.Healthcheck != nil {
		config.Config.Healthcheck = &v1.HealthConfig{
			Test:        append([]string{}, container.Healthcheck.Test...),
			Interval:    container.Healthcheck.Interval,
			Timeout:     container.Healthcheck.Timeout,
			StartPeriod: container.Healthcheck.StartPeriod,
			Retries:     container.Healthcheck.Retries,
		}
	}
}
