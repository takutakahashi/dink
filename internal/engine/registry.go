package engine

import (
	"archive/tar"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path"
	"sort"
	"strings"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/tarball"
)

const (
	maxImageLoadEntries        = 100000
	maxImageArchiveJSON        = 8 << 20
	maxImageArchiveDescriptors = 64
	maxRegistryAuthFileBytes   = 1 << 20
)

// RegistryImageBackend pulls images for normal container creation and implements
// the explicit registry handoff used by docker image load. Loaded images are
// never treated as local layers: they are pushed to a scope-local repository and
// workloads receive the immutable manifest digest from the runtime repository.
type RegistryImageBackend struct {
	PushRepository    string
	RuntimeRepository string
	// MaxBytes bounds the wire and decoded size of a registry image archive.
	// Zero falls back to the engine default so value literals used by tests and
	// callers keep working.
	MaxBytes int64
	// AllowHTTP is the explicit test-only opt-in. go-containerregistry selects
	// plaintext automatically for loopback and RFC1918 registries, so dink must
	// reject those unless the operator acknowledged it.
	AllowHTTP bool
	// InstanceIdentity is derived from the owned root ConfigMap UID, the
	// namespace, and the human scope. It deliberately does not use the scope
	// string alone: two namespaces may share a scope, and a recreated instance
	// must not inherit the previous instance's repository paths.
	InstanceIdentity string
	// PushAuth is resolved once at startup from an explicitly configured file.
	// nil means anonymous push, which is accepted only for loopback registries.
	PushAuth authn.Authenticator
}

func registryInstanceIdentity(namespace, rootUID, scope string) string {
	return digest("dink-registry-instance-v1", namespace, rootUID, scope)[:32]
}

func newRegistryImageBackend(cfg Config, rootUID string) (RegistryImageBackend, error) {
	identity := registryInstanceIdentity(cfg.Namespace, rootUID, cfg.Scope)
	backend := RegistryImageBackend{
		PushRepository: cfg.RegistryPush, RuntimeRepository: cfg.RegistryRuntime,
		InstanceIdentity: identity, AllowHTTP: cfg.RegistryAllowHTTP,
		MaxBytes: cfg.ImageLoadMaxBytes,
	}
	if cfg.RegistryPush != "" {
		if _, err := scopedRepository(cfg.RegistryPush, identity, "startup"); err != nil {
			return RegistryImageBackend{}, err
		}
		if err := validateRegistryTransport(cfg.RegistryPush, cfg.RegistryAllowHTTP); err != nil {
			return RegistryImageBackend{}, err
		}
	}
	if cfg.RegistryRuntime != "" {
		if _, err := scopedRepository(cfg.RegistryRuntime, identity, "startup"); err != nil {
			return RegistryImageBackend{}, err
		}
		if err := validateRegistryTransport(cfg.RegistryRuntime, cfg.RegistryAllowHTTP); err != nil {
			return RegistryImageBackend{}, err
		}
	}
	if cfg.RegistryPush != "" {
		auth, err := registryPushAuthenticator(cfg.RegistryPushAuthFile, cfg.RegistryPush)
		if err != nil {
			return RegistryImageBackend{}, err
		}
		backend.PushAuth = auth
	}
	return backend, nil
}

func (b RegistryImageBackend) Pull(ctx context.Context, reference string, registryAuth *RegistryAuth, requested Platform) (ImageRecord, error) {
	reference = normalizeImageReference(reference)
	ref, err := name.ParseReference(reference)
	if err != nil {
		return ImageRecord{}, fail(400, "invalid image reference %q: %v", reference, err)
	}
	if isImplicitPlaintextRegistry(ref.Context().RegistryStr()) && !b.AllowHTTP {
		return ImageRecord{}, fail(400, "registry %q would use plain HTTP; pass --registry-allow-http only for an isolated test registry", ref.Context().RegistryStr())
	}
	effective := requested.normalized()
	if effective.IsZero() {
		effective = runtimePlatform()
	}
	options := []remote.Option{
		remote.WithContext(ctx),
		remote.WithPlatform(v1.Platform{OS: effective.OS, Architecture: effective.Architecture, Variant: effective.Variant}),
	}
	if registryAuth != nil {
		username, password := registryAuth.Username, registryAuth.Password
		if username == "" && registryAuth.Auth != "" {
			decoded, err := base64.StdEncoding.DecodeString(registryAuth.Auth)
			if err == nil {
				username, password, _ = strings.Cut(string(decoded), ":")
			}
		}
		options = append(options, remote.WithAuth(authn.FromConfig(authn.AuthConfig{
			Username: username, Password: password, IdentityToken: registryAuth.IdentityToken, RegistryToken: registryAuth.RegistryToken,
		})))
	} else {
		options = append(options, remote.WithAuth(authn.Anonymous))
	}
	image, err := remote.Image(ref, options...)
	if err != nil && effective.Variant != "" {
		// Some multi-platform indexes omit the variant on an arm64 child. Retry
		// with OS/architecture only so an explicit --platform linux/arm64/v8
		// request still selects that child instead of failing spuriously.
		options[len(options)-1] = remote.WithPlatform(v1.Platform{OS: effective.OS, Architecture: effective.Architecture})
		image, err = remote.Image(ref, options...)
	}
	if err != nil {
		return ImageRecord{}, fail(502, "registry pull failed for %s: %v", reference, err)
	}
	configName, err := image.ConfigName()
	if err != nil {
		return ImageRecord{}, fail(502, "read image config digest for %s: %v", reference, err)
	}
	manifest, err := image.Manifest()
	if err != nil {
		return ImageRecord{}, fail(502, "read image manifest for %s: %v", reference, err)
	}
	rawConfig, err := image.RawConfigFile()
	if err != nil {
		return ImageRecord{}, fail(502, "read image config for %s: %v", reference, err)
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
	_ = json.Unmarshal(rawConfig, &config)
	var size int64
	layerSizes := make([]int64, 0, len(manifest.Layers))
	for _, layer := range manifest.Layers {
		size += layer.Size
		layerSizes = append(layerSizes, layer.Size)
	}
	record := ImageRecord{
		ID: "sha256:" + configName.Hex, Ref: ref.Name(), Created: config.Created,
		Size: size, LayerSizes: layerSizes, Architecture: config.Architecture, Variant: config.Variant, OS: config.OS,
		Config: rawConfig, Labels: config.Config.Labels,
	}
	if record.OS == "" {
		record.OS = effective.OS
	}
	if record.Architecture == "" {
		record.Architecture = effective.Architecture
	}
	if record.Variant == "" {
		record.Variant = effective.Variant
	}
	if tag, ok := ref.(name.Tag); ok {
		record.RepoTags = []string{tag.Name()}
		record.Ref = tag.Name()
	}
	manifestDigest, err := image.Digest()
	if err != nil {
		return ImageRecord{}, fail(502, "read image manifest digest for %s: %v", reference, err)
	}
	record.RepoDigests = []string{ref.Context().Digest(manifestDigest.String()).Name()}
	record.DigestRef = record.RepoDigests[0]
	if record.Created.IsZero() {
		record.Created = time.Now().UTC()
	}
	return record, nil
}

// Load accepts a Docker image archive (manifest.json plus config and layer
// files) and pushes every contained image to the configured scope-local
// repository. It parses the archive but never extracts any member to the
// filesystem, rejects links and non-regular members, and bounds all metadata
// reads. The returned ImageRecord values carry the original user-facing tags
// and an immutable runtime repository digest for Pod materialization.
func (b RegistryImageBackend) Load(ctx context.Context, archive io.Reader) ([]ImageRecord, error) {
	if strings.TrimSpace(b.PushRepository) == "" {
		return nil, fail(501, "docker image load is not configured; start dink with --registry-push")
	}
	file, err := os.CreateTemp("", "dink-image-load-*")
	if err != nil {
		return nil, fmt.Errorf("create image import spool: %w", err)
	}
	name := file.Name()
	defer os.Remove(name)
	size, copyErr := io.Copy(file, archive)
	closeErr := file.Close()
	if copyErr != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(copyErr, &tooLarge) {
			return nil, fail(413, "image archive exceeds the configured size limit")
		}
		return nil, fmt.Errorf("read image archive: %w", copyErr)
	}
	if closeErr != nil {
		return nil, fmt.Errorf("close image import spool: %w", closeErr)
	}
	if size == 0 {
		return nil, fail(400, "image archive is empty")
	}

	pushAuth, err := b.pushAuthenticator()
	if err != nil {
		return nil, err
	}
	return b.importImageArchive(ctx, name, pushAuth)
}

// importImageArchive dispatches between the Docker-save format (manifest.json)
// and the OCI image-layout format (oci-layout + index.json + blobs/). Both paths
// validate archive members before reading referenced content and push the
// resulting manifest/index to the scoped registry repository.
func (b RegistryImageBackend) importImageArchive(ctx context.Context, archive string, pushAuth authn.Authenticator) ([]ImageRecord, error) {
	regular, err := scanImageArchive(archive)
	if err != nil {
		return nil, err
	}
	if _, ok := regular["manifest.json"]; ok {
		descriptors, err := inspectDockerImageArchive(archive, regular)
		if err != nil {
			return nil, err
		}
		records := make([]ImageRecord, 0, len(descriptors))
		for _, descriptor := range descriptors {
			record, err := b.importArchiveImage(ctx, archive, descriptor, len(descriptors), pushAuth)
			if err != nil {
				return nil, err
			}
			records = append(records, record)
		}
		return records, nil
	}
	inspection, err := inspectOCIImageArchive(archive, regular)
	if err != nil {
		return nil, err
	}
	directory, err := extractOCILayout(archive, regular)
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(directory)
	records := make([]ImageRecord, 0, len(inspection.Descriptors))
	for _, descriptor := range inspection.Descriptors {
		record, err := b.importOCIArchiveImage(ctx, directory, descriptor, pushAuth)
		if err != nil {
			return nil, err
		}
		records = append(records, record)
	}
	return records, nil
}

func (b RegistryImageBackend) importArchiveImage(ctx context.Context, archive string, descriptor dockerArchiveDescriptor, descriptorCount int, pushAuth authn.Authenticator) (ImageRecord, error) {
	var selected *name.Tag
	if len(descriptor.RepoTags) > 0 {
		tag, err := name.NewTag(descriptor.RepoTags[0])
		if err != nil {
			return ImageRecord{}, fail(400, "invalid image tag in archive")
		}
		selected = &tag
	} else if descriptorCount > 1 {
		return ImageRecord{}, fail(400, "archive contains multiple images and an untagged entry")
	}
	image, err := tarball.ImageFromPath(archive, selected)
	if err != nil {
		return ImageRecord{}, fail(400, "read Docker image archive: %v", err)
	}
	configName, err := image.ConfigName()
	if err != nil {
		return ImageRecord{}, fail(400, "read image config digest: %v", err)
	}
	manifestDigest, err := image.Digest()
	if err != nil {
		return ImageRecord{}, fail(400, "read image manifest digest: %v", err)
	}
	manifest, err := image.Manifest()
	if err != nil {
		return ImageRecord{}, fail(400, "read image manifest: %v", err)
	}
	rawConfig, err := image.RawConfigFile()
	if err != nil {
		return ImageRecord{}, fail(400, "read image config: %v", err)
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
		return ImageRecord{}, fail(400, "image config is not valid JSON")
	}

	identity := "id:" + configName.String()
	if selected != nil {
		identity = selected.Context().Name()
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
	destination := pushRepo.Tag("sha256-" + manifestDigest.Hex)
	options := []remote.Option{remote.WithContext(ctx), remote.WithAuth(pushAuth)}
	if err := remote.Write(destination, image, options...); err != nil {
		return ImageRecord{}, fail(502, "push loaded image to the configured registry: %v", err)
	}
	head, err := remote.Head(destination, options...)
	if err != nil {
		return ImageRecord{}, fail(502, "verify loaded image push: %v", err)
	}
	if head.Digest != manifestDigest {
		return ImageRecord{}, fail(502, "registry stored loaded image as %s, expected %s", head.Digest, manifestDigest)
	}

	var layerSize int64
	layerSizes := make([]int64, 0, len(manifest.Layers))
	for _, layer := range manifest.Layers {
		layerSize += layer.Size
		layerSizes = append(layerSizes, layer.Size)
	}
	repoTags := []string{}
	repoDigests := []string{}
	for _, value := range descriptor.RepoTags {
		tag, err := name.NewTag(value)
		if err != nil {
			return ImageRecord{}, fail(400, "invalid image tag in archive")
		}
		repoTags = append(repoTags, tag.Name())
		repoDigests = append(repoDigests, tag.Context().Digest(manifestDigest.String()).Name())
	}
	repoTags = uniqueStrings(repoTags)
	repoDigests = uniqueStrings(repoDigests)
	record := ImageRecord{
		ID: "sha256:" + configName.Hex, Created: config.Created,
		Size: layerSize, LayerSizes: layerSizes, Architecture: config.Architecture, Variant: config.Variant, OS: config.OS,
		Config: rawConfig, Labels: config.Config.Labels,
		RepoTags: repoTags, RepoDigests: repoDigests,
		DigestRef: runtimeRepo.Digest(manifestDigest.String()).Name(),
	}
	if len(repoTags) > 0 {
		record.Ref = repoTags[0]
	} else {
		record.Ref = record.DigestRef
	}
	if record.Created.IsZero() {
		record.Created = time.Now().UTC()
	}
	return record, nil
}

type dockerArchiveDescriptor struct {
	Config   string   `json:"Config"`
	RepoTags []string `json:"RepoTags"`
	Layers   []string `json:"Layers"`
}

func safeArchivePath(value string) bool {
	if value == "" || strings.HasPrefix(value, "/") || strings.Contains(value, "\\") || strings.ContainsRune(value, 0) {
		return false
	}
	clean := path.Clean(value)
	if clean == "." || clean == ".." || strings.HasPrefix(clean, "../") {
		return false
	}
	return clean == strings.TrimSuffix(value, "/")
}

func readArchiveMember(archive, wanted string, limit int64) ([]byte, error) {
	file, err := os.Open(archive)
	if err != nil {
		return nil, fmt.Errorf("open image archive: %w", err)
	}
	defer file.Close()
	reader := tar.NewReader(file)
	for {
		header, err := reader.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fail(400, "image archive is not a valid tar stream")
		}
		if header.Name != wanted {
			continue
		}
		if header.Size > limit {
			return nil, fail(413, "image archive member %s is too large", wanted)
		}
		data, err := io.ReadAll(io.LimitReader(reader, limit+1))
		if err != nil {
			return nil, fail(400, "read image archive member %s: %v", wanted, err)
		}
		if int64(len(data)) > limit {
			return nil, fail(413, "image archive member %s is too large", wanted)
		}
		return data, nil
	}
	return nil, fail(400, "image archive is missing %s", wanted)
}

func normalizeImageReference(reference string) string {
	reference = strings.TrimSpace(reference)
	if reference == "" {
		return reference
	}
	repo, digest, hasDigest := strings.Cut(reference, "@")
	reference = repo
	for _, prefix := range []string{"index.docker.io/", "registry-1.docker.io/"} {
		if strings.HasPrefix(reference, prefix) {
			reference = "docker.io/" + strings.TrimPrefix(reference, prefix)
			break
		}
	}
	lastSlash := strings.LastIndex(reference, "/")
	lastColon := strings.LastIndex(reference, ":")
	if lastColon <= lastSlash {
		reference += ":latest"
	}
	if !strings.Contains(reference, "/") {
		reference = "docker.io/library/" + reference
	} else {
		first, _, _ := strings.Cut(reference, "/")
		if !strings.Contains(first, ".") && !strings.Contains(first, ":") && first != "localhost" {
			reference = "docker.io/" + reference
		}
	}
	if hasDigest {
		return reference + "@" + digest
	}
	return reference
}

// canonicalImageReference produces a comparison key that treats short CLI
// names, docker.io, and index.docker.io as the same repository while leaving
// image IDs alone.
func canonicalImageReference(reference string) string {
	return normalizeImageReference(reference)
}

func registryServer(reference string) string {
	reference = normalizeImageReference(reference)
	first, _, ok := strings.Cut(reference, "/")
	if !ok || first == "docker.io" || first == "index.docker.io" {
		return "https://index.docker.io/v1/"
	}
	return first
}

func parseRepositoryBase(base string) (name.Repository, error) {
	base = strings.TrimSuffix(strings.TrimSpace(base), "/")
	if base == "" {
		return name.Repository{}, fail(500, "registry repository is not configured")
	}
	for _, forbidden := range []string{"://", "@", "?", "#", "%", "\\", " ", "..", "//"} {
		if strings.Contains(base, forbidden) {
			return name.Repository{}, fail(500, "registry repository %q must be a plain host/path without scheme, userinfo, tag, digest, query, or traversal", base)
		}
	}
	first, _, ok := strings.Cut(base, "/")
	if !ok || (first != "localhost" && !strings.ContainsAny(first, ".:")) {
		return name.Repository{}, fail(500, "registry repository must include an explicit registry host and repository path")
	}
	if strings.Contains(first, ":") {
		if _, port, err := net.SplitHostPort(first); err != nil || port == "" {
			return name.Repository{}, fail(500, "registry repository host must use a valid optional port")
		}
	}
	parsed, err := name.NewRepository(base, name.StrictValidation)
	if err != nil {
		return name.Repository{}, fail(500, "invalid registry repository %q", base)
	}
	return parsed, nil
}

// validateRegistryTransport rejects an implicit plaintext endpoint. The
// go-containerregistry name package selects HTTP automatically for loopback and
// RFC1918 registries, so an operator must explicitly acknowledge the test-only
// HTTP mode; production push and kubelet runtime addresses are expected to be
// TLS.
func validateRegistryTransport(base string, allowHTTP bool) error {
	parsed, err := parseRepositoryBase(base)
	if err != nil {
		return err
	}
	if isImplicitPlaintextRegistry(parsed.RegistryStr()) && !allowHTTP {
		return fail(500, "registry %q is a loopback or RFC1918 address that would use plain HTTP; pass --registry-allow-http only for an isolated test registry, or configure a TLS registry", parsed.RegistryStr())
	}
	return nil
}

// isImplicitPlaintextRegistry reports the hosts for which
// go-containerregistry chooses http without an explicit name.Insecure option.
func isImplicitPlaintextRegistry(host string) bool {
	if isLoopbackRegistry(host) {
		return true
	}
	host = strings.TrimSpace(strings.ToLower(host))
	if parsed, _, err := net.SplitHostPort(host); err == nil {
		host = parsed
	}
	ip := net.ParseIP(host)
	if ip == nil || ip.To4() == nil {
		return false
	}
	for _, cidr := range []string{"10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16"} {
		_, block, err := net.ParseCIDR(cidr)
		if err == nil && block.Contains(ip) {
			return true
		}
	}
	return false
}

// scopedRepository appends an owned-instance key and an image-identity key to
// an operator-configured base repository. The instance key is derived from the
// namespace, root ConfigMap UID, and scope; the image key is derived from the
// user-controlled image identity. Archive metadata and tags therefore never
// become repository path components directly.
func scopedRepository(base, instanceIdentity, imageIdentity string) (name.Repository, error) {
	parsed, err := parseRepositoryBase(base)
	if err != nil {
		return name.Repository{}, err
	}
	if strings.TrimSpace(instanceIdentity) == "" {
		return name.Repository{}, fail(500, "registry instance identity is required")
	}
	instanceKey := digest(instanceIdentity)[:32]
	imageKey := digest(imageIdentity)[:32]
	value := parsed.RegistryStr() + "/" + strings.Trim(parsed.RepositoryStr(), "/") + "/" + instanceKey + "/" + imageKey
	repository, err := name.NewRepository(value, name.StrictValidation)
	if err != nil {
		return name.Repository{}, fail(500, "invalid scoped registry repository")
	}
	return repository, nil
}

func isLoopbackRegistry(host string) bool {
	host = strings.TrimSpace(strings.ToLower(host))
	if parsed, _, err := net.SplitHostPort(host); err == nil {
		host = parsed
	} else if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
		host = strings.TrimSuffix(strings.TrimPrefix(host, "["), "]")
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func normalizeRegistryAuthHost(value string) string {
	value = strings.ToLower(strings.TrimSpace(value))
	if index := strings.Index(value, "://"); index >= 0 {
		value = value[index+3:]
	}
	if index := strings.Index(value, "/"); index >= 0 {
		value = value[:index]
	}
	value = strings.TrimSuffix(value, "/")
	switch value {
	case "index.docker.io", "registry-1.docker.io":
		return "docker.io"
	}
	return value
}

// registryNameOptions selects plaintext HTTP only for a registry the operator
// explicitly configured and only when the test-only --registry-allow-http flag
// is set. User-supplied pull references and every other registry remain
// HTTPS-only, so the flag cannot downgrade arbitrary traffic.
func (e *Engine) registryNameOptions(registryHost string) []name.Option {
	if e.cfg.RegistryAllowHTTP && e.verifiableRegistryHosts()[normalizeRegistryAuthHost(registryHost)] {
		return []name.Option{name.StrictValidation, name.Insecure}
	}
	return []name.Option{name.StrictValidation}
}

func (e *Engine) parseRegistryReference(value string) (name.Reference, error) {
	provisional, err := name.ParseReference(value, name.StrictValidation)
	if err != nil {
		return nil, err
	}
	return name.ParseReference(value, e.registryNameOptions(provisional.Context().RegistryStr())...)
}

func (e *Engine) parseRegistryTag(value string) (name.Tag, error) {
	provisional, err := name.NewTag(value, name.StrictValidation)
	if err != nil {
		return name.Tag{}, err
	}
	return name.NewTag(value, e.registryNameOptions(provisional.RegistryStr())...)
}

type registryAuthFileEntry struct {
	Username      string `json:"username"`
	Password      string `json:"password"`
	Auth          string `json:"auth"`
	IdentityToken string `json:"identitytoken"`
	RegistryToken string `json:"registrytoken"`
}

type registryAuthFile struct {
	Auths       map[string]registryAuthFileEntry `json:"auths"`
	CredsStore  string                           `json:"credsStore"`
	CredHelpers map[string]string                `json:"credHelpers"`
}

// registryPushAuthenticator resolves push credentials only from an explicitly
// configured static Docker config file. It never reads ~/.docker/config.json,
// never invokes credential helpers, and must not be given a ConfigMap-mounted
// file. Anonymous push is accepted only when the push registry is loopback,
// which is intended for disposable test registries.
// registryAuthForHost resolves static credentials for a registry host from an
// explicitly configured Docker config JSON file. It returns (nil, nil) when no
// file is configured or the file has no entry for the host, allowing callers to
// apply their own loopback/anonymous policy. Credential helpers are rejected.
func registryAuthForHost(path, host string) (*RegistryAuth, error) {
	if strings.TrimSpace(path) == "" {
		return nil, nil
	}
	auths, usesHelpers, err := readRegistryAuthFile(path)
	if err != nil {
		return nil, err
	}
	host = normalizeRegistryAuthHost(host)
	keys := make([]string, 0, len(auths))
	for key := range auths {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		if normalizeRegistryAuthHost(key) != host {
			continue
		}
		return registryCredentialsFromEntry(auths[key], host)
	}
	if usesHelpers {
		return nil, fmt.Errorf("registry auth file has no static credentials for %s; credential helpers are not supported", host)
	}
	return nil, nil
}

func registryCredentialsFromEntry(entry registryAuthFileEntry, host string) (*RegistryAuth, error) {
	username, password := entry.Username, entry.Password
	if username == "" && entry.Auth != "" {
		decoded, err := base64.StdEncoding.DecodeString(entry.Auth)
		if err != nil {
			return nil, errors.New("configured registry auth entry has invalid base64 auth")
		}
		var ok bool
		username, password, ok = strings.Cut(string(decoded), ":")
		if !ok {
			return nil, errors.New("configured registry auth entry must decode to username:password")
		}
	}
	if username == "" && entry.IdentityToken == "" && entry.RegistryToken == "" {
		return nil, errors.New("configured registry auth entry has no usable credentials")
	}
	return &RegistryAuth{
		Username: username, Password: password, ServerAddress: host,
		IdentityToken: entry.IdentityToken, RegistryToken: entry.RegistryToken,
	}, nil
}

func registryPushAuthenticator(path, base string) (authn.Authenticator, error) {
	if strings.TrimSpace(base) == "" {
		if strings.TrimSpace(path) != "" {
			return nil, errors.New("registry push authentication file requires a registry push repository")
		}
		return authn.Anonymous, nil
	}
	parsed, err := parseRepositoryBase(base)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(path) == "" {
		if !isLoopbackRegistry(parsed.RegistryStr()) {
			return nil, errors.New("anonymous registry push is only allowed for loopback registries; configure --registry-push-auth-file from an operator-mounted Secret")
		}
		return authn.Anonymous, nil
	}
	auths, usesHelpers, err := readRegistryAuthFile(path)
	if err != nil {
		return nil, err
	}
	host := normalizeRegistryAuthHost(parsed.RegistryStr())
	keys := make([]string, 0, len(auths))
	for key := range auths {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		if normalizeRegistryAuthHost(key) != host {
			continue
		}
		entry := auths[key]
		return authenticatorFromEntry(entry)
	}
	if usesHelpers {
		return nil, fmt.Errorf("registry auth file has no static credentials for %s; credential helpers are not supported", parsed.RegistryStr())
	}
	return nil, fmt.Errorf("registry auth file has no credentials for %s", parsed.RegistryStr())
}

func readRegistryAuthFile(path string) (map[string]registryAuthFileEntry, bool, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, false, fmt.Errorf("open configured registry auth file: %w", err)
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, maxRegistryAuthFileBytes+1))
	if err != nil {
		return nil, false, fmt.Errorf("read configured registry auth file: %w", err)
	}
	if len(data) > maxRegistryAuthFileBytes {
		return nil, false, errors.New("configured registry auth file exceeds the size limit")
	}
	var document registryAuthFile
	if err := json.Unmarshal(data, &document); err != nil {
		return nil, false, errors.New("configured registry auth file is not valid Docker config JSON")
	}
	if len(document.Auths) == 0 {
		if document.CredsStore != "" || len(document.CredHelpers) > 0 {
			return nil, true, errors.New("credential helpers are not supported; provide static auths in the configured file")
		}
		return nil, false, errors.New("configured registry auth file contains no auths")
	}
	return document.Auths, document.CredsStore != "" || len(document.CredHelpers) > 0, nil
}

// registryAuthFromDockerConfig resolves one static credential entry from an
// in-memory dockerconfigjson Secret. It never executes credential helpers and
// does not retain the raw document after returning.
func registryAuthFromDockerConfig(data []byte, host string) (*RegistryAuth, error) {
	host = normalizeRegistryAuthHost(host)
	if host == "" {
		return nil, errors.New("configured registry auth requires a registry host")
	}
	if len(data) == 0 {
		return nil, errors.New("configured registry auth data is empty")
	}
	if len(data) > maxRegistryAuthFileBytes {
		return nil, errors.New("configured registry auth data exceeds the size limit")
	}
	var document registryAuthFile
	if err := json.Unmarshal(data, &document); err != nil {
		return nil, errors.New("configured registry auth data is not valid Docker config JSON")
	}
	if len(document.Auths) == 0 {
		if document.CredsStore != "" || len(document.CredHelpers) > 0 {
			return nil, errors.New("credential helpers are not supported; provide static auths in the configured Secret")
		}
		return nil, errors.New("configured registry auth data contains no auths")
	}
	keys := make([]string, 0, len(document.Auths))
	for key := range document.Auths {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		if normalizeRegistryAuthHost(key) != host {
			continue
		}
		return registryCredentialsFromEntry(document.Auths[key], host)
	}
	if document.CredsStore != "" || len(document.CredHelpers) > 0 {
		return nil, fmt.Errorf("configured registry auth data has no static credentials for %s; credential helpers are not supported", host)
	}
	return nil, fmt.Errorf("configured registry auth data has no credentials for %s", host)
}

func authenticatorFromEntry(entry registryAuthFileEntry) (authn.Authenticator, error) {
	username, password := entry.Username, entry.Password
	if username == "" && entry.Auth != "" {
		decoded, err := base64.StdEncoding.DecodeString(entry.Auth)
		if err != nil {
			return nil, errors.New("configured registry auth entry has invalid base64 auth")
		}
		var ok bool
		username, password, ok = strings.Cut(string(decoded), ":")
		if !ok {
			return nil, errors.New("configured registry auth entry must decode to username:password")
		}
	}
	if username == "" && entry.IdentityToken == "" && entry.RegistryToken == "" {
		return nil, errors.New("configured registry auth entry has no usable credentials")
	}
	return authn.FromConfig(authn.AuthConfig{
		Username: username, Password: password,
		IdentityToken: entry.IdentityToken, RegistryToken: entry.RegistryToken,
	}), nil
}

func (b RegistryImageBackend) pushAuthenticator() (authn.Authenticator, error) {
	if b.PushAuth != nil {
		return b.PushAuth, nil
	}
	parsed, err := parseRepositoryBase(b.PushRepository)
	if err != nil {
		return nil, err
	}
	if !isLoopbackRegistry(parsed.RegistryStr()) {
		return nil, errors.New("anonymous registry push is only allowed for loopback registries; configure registry push authentication")
	}
	return authn.Anonymous, nil
}

func dockerConfigJSON(reference string, auth *RegistryAuth) ([]byte, error) {
	if auth == nil {
		return nil, fmt.Errorf("no registry auth supplied")
	}
	username, password := auth.Username, auth.Password
	if username == "" && auth.Auth != "" {
		decoded, err := base64.StdEncoding.DecodeString(auth.Auth)
		if err != nil {
			return nil, fmt.Errorf("decode registry auth: %w", err)
		}
		username, password, _ = strings.Cut(string(decoded), ":")
	}
	server := auth.ServerAddress
	if server == "" {
		server = registryServer(reference)
	}
	entry := map[string]any{"username": username, "password": password, "auth": base64.StdEncoding.EncodeToString([]byte(username + ":" + password))}
	if auth.IdentityToken != "" {
		entry["identitytoken"] = auth.IdentityToken
	}
	if auth.RegistryToken != "" {
		entry["registrytoken"] = auth.RegistryToken
	}
	return json.Marshal(map[string]any{"auths": map[string]any{server: entry}})
}
