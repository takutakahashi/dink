package engine

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"sort"
	"strings"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	godigest "github.com/opencontainers/go-digest"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// registerBuiltImage records the result of a BuildKit solve. BuildKit has
// pushed the manifest to a dink-scoped repository by digest; dink never accepts
// a user-supplied push target. The runtime repository and immutable manifest
// digest are what workloads receive, while the requested tags remain local
// aliases that can be replaced by a later build.
func (e *Engine) registerBuiltImage(ctx context.Context, tags []string, manifestDigest, configDigest string, rawConfig []byte) error {
	if len(tags) == 0 {
		return nil
	}
	// /grpc is a long-lived route outside the mutation lock. Builds may finish
	// after the operator started deleting the instance root, so re-check the
	// ownership anchor before creating pull Secrets or image records.
	if err := e.ensureRootAlive(ctx); err != nil {
		return err
	}
	if strings.TrimSpace(e.buildRuntimeRepository) == "" {
		return errors.New("build runtime repository is not configured")
	}
	manifest, err := canonicalDockerDigest(manifestDigest)
	if err != nil {
		return errors.New("builder returned an invalid manifest digest")
	}
	if len(rawConfig) == 0 {
		return errors.New("builder returned no image configuration; the Docker image ID cannot be derived from the manifest digest")
	}
	configHash := sha256.Sum256(rawConfig)
	imageID := "sha256:" + hex.EncodeToString(configHash[:])
	if value := strings.TrimSpace(configDigest); value != "" {
		provided, err := canonicalDockerDigest(value)
		if err != nil {
			return errors.New("builder returned an invalid image config digest")
		}
		if provided != imageID {
			return errors.New("builder image configuration bytes do not match the returned config digest")
		}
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
		return errors.New("builder returned a malformed image configuration")
	}
	created := config.Created
	if created.IsZero() {
		created = time.Now().UTC()
	}
	runtimeReference := e.buildRuntimeRepository + "@" + manifest
	builderReference := ""
	if e.buildkit != nil {
		builderReference = e.buildkit.buildRepository + "@" + manifest
	}
	image := ImageRecord{
		ID: imageID, Ref: tags[0], DigestRef: runtimeReference, BuilderRef: builderReference,
		RepoTags: append([]string{}, tags...), RepoDigests: []string{runtimeReference},
		Created: created, Architecture: config.Architecture, Variant: config.Variant, OS: config.OS,
		Config: json.RawMessage(rawConfig), Labels: config.Config.Labels,
	}
	// Per-layer sizes are not part of the image config. Fetch them best-effort
	// from the immutable manifest BuildKit already pushed so docker history can
	// report real layer sizes. A metadata failure must not fail a successful
	// build; size-less history remains available with zero sizes.
	image.LayerSizes = e.builtImageLayerSizes(ctx, manifest, configDigest)
	if e.cfg.RegistryRuntimeSecret != "" {
		image.PullSecret = e.cfg.RegistryRuntimeSecret
	} else if e.buildRuntimeAuth != nil {
		authImage := image
		authImage.Ref = runtimeReference
		secret, err := e.ensurePullSecret(ctx, authImage, e.buildRuntimeAuth)
		if err != nil {
			return err
		}
		image.PullSecret = secret
	}

	e.mutate.Lock()
	defer e.mutate.Unlock()
	if err := e.ensureRootAlive(ctx); err != nil {
		return err
	}
	err = e.upsertImage(ctx, image)
	if err != nil {
		return err
	}
	e.emit("image", "build", image.ID, map[string]string{"name": image.Ref})
	return nil
}

func canonicalDockerDigest(value string) (string, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return "", errors.New("digest is required")
	}
	if !strings.Contains(value, ":") && len(value) == 64 {
		value = "sha256:" + value
	}
	parsed, err := godigest.Parse(value)
	if err != nil || parsed.Algorithm() != godigest.SHA256 {
		return "", errors.New("digest must be a sha256 digest")
	}
	return parsed.String(), nil
}

// fetchBuiltImageConfig reads the OCI image configuration for a manifest that
// BuildKit pushed into the dink-scoped runtime repository. Some BuildKit
// versions and exporters return only the descriptor, so dink resolves the
// config itself by immutable digest instead of requiring the builder to echo
// it. For a multi-platform index dink selects the child whose config digest
// matches the exporter response, which also keeps attestation manifests from
// being mistaken for a runnable image. Authentication comes from the
// operator-provided runtime pull Secret or from an explicitly configured
// static auth file; dink never logs credentials.
func (e *Engine) fetchBuiltImageConfig(ctx context.Context, manifestDigest, configDigest string) (string, []byte, error) {
	image, err := e.fetchBuiltImage(ctx, manifestDigest, configDigest)
	if err != nil {
		return "", nil, err
	}
	configName, err := image.ConfigName()
	if err != nil {
		return "", nil, fmt.Errorf("read built image config digest: %w", err)
	}
	rawConfig, err := image.RawConfigFile()
	if err != nil {
		return "", nil, fmt.Errorf("read built image config: %w", err)
	}
	return configName.String(), rawConfig, nil
}

func (e *Engine) fetchBuiltImage(ctx context.Context, manifestDigest, configDigest string) (v1.Image, error) {
	manifest, err := canonicalDockerDigest(manifestDigest)
	if err != nil {
		return nil, errors.New("builder returned an invalid manifest digest")
	}
	if strings.TrimSpace(e.buildRuntimeRepository) == "" {
		return nil, errors.New("build runtime repository is not configured")
	}
	ref, err := e.parseRegistryReference(e.buildRuntimeRepository + "@" + manifest)
	if err != nil {
		return nil, errors.New("built image reference is invalid")
	}
	options, err := e.buildRuntimeRemoteOptions(ctx)
	if err != nil {
		return nil, err
	}
	descriptor, err := remote.Get(ref, options...)
	if err != nil {
		return nil, fmt.Errorf("registry pull of built image failed: %w", err)
	}
	var image v1.Image
	if descriptor.MediaType.IsIndex() {
		index, err := descriptor.ImageIndex()
		if err != nil {
			return nil, fmt.Errorf("read built image index: %w", err)
		}
		image, err = selectBuildImageFromIndex(index, configDigest)
		if err != nil {
			return nil, err
		}
	} else {
		image, err = descriptor.Image()
		if err != nil {
			return nil, fmt.Errorf("read built image manifest: %w", err)
		}
	}
	return image, nil
}

func (e *Engine) buildRuntimeRemoteOptions(ctx context.Context) ([]remote.Option, error) {
	auth, err := e.buildRuntimeRegistryAuth(ctx)
	if err != nil {
		return nil, err
	}
	return runtimeRemoteOptions(ctx, auth), nil
}

// runtimeRemoteOptions builds registry options for the runtime-visible
// repository using only runtime pull credentials. Callers that have already
// resolved the runtime auth can reuse this without a second Secret read.
func runtimeRemoteOptions(ctx context.Context, auth *RegistryAuth) []remote.Option {
	options := []remote.Option{remote.WithContext(ctx)}
	if auth == nil {
		return append(options, remote.WithAuth(authn.Anonymous))
	}
	username, password := auth.Username, auth.Password
	if username == "" && auth.Auth != "" {
		if decoded, decodeErr := base64.StdEncoding.DecodeString(auth.Auth); decodeErr == nil {
			username, password, _ = strings.Cut(string(decoded), ":")
		}
	}
	return append(options, remote.WithAuth(authn.FromConfig(authn.AuthConfig{
		Username: username, Password: password, IdentityToken: auth.IdentityToken, RegistryToken: auth.RegistryToken,
	})))
}

func (e *Engine) builtImageLayerSizes(ctx context.Context, manifestDigest, configDigest string) []int64 {
	image, err := e.fetchBuiltImage(ctx, manifestDigest, configDigest)
	if err != nil {
		return nil
	}
	manifest, err := image.Manifest()
	if err != nil {
		return nil
	}
	sizes := make([]int64, 0, len(manifest.Layers))
	for _, layer := range manifest.Layers {
		sizes = append(sizes, layer.Size)
	}
	return sizes
}

// selectBuildImageFromIndex chooses the runnable image from a build index. A
// config digest reported by the exporter is authoritative, since it identifies
// exactly one child manifest. Without it, dink prefers the daemon's platform
// and otherwise takes the first non-attestation manifest.
func selectBuildImageFromIndex(index v1.ImageIndex, configDigest string) (v1.Image, error) {
	manifest, err := index.IndexManifest()
	if err != nil {
		return nil, fmt.Errorf("read built image index manifest: %w", err)
	}
	wanted := strings.TrimSpace(configDigest)
	var fallback v1.Image
	for _, candidate := range manifest.Manifests {
		if isAttestationManifest(candidate) {
			continue
		}
		image, err := index.Image(candidate.Digest)
		if err != nil {
			continue
		}
		configName, err := image.ConfigName()
		if err != nil {
			continue
		}
		if wanted != "" {
			if configName.String() == wanted {
				return image, nil
			}
			continue
		}
		if candidate.Platform != nil && candidate.Platform.OS == "linux" && candidate.Platform.Architecture == runtime.GOARCH {
			return image, nil
		}
		if fallback == nil {
			fallback = image
		}
	}
	if wanted != "" {
		return nil, errors.New("build index has no image matching the reported config digest")
	}
	if fallback == nil {
		return nil, errors.New("build index has no runnable image manifest")
	}
	return fallback, nil
}

func isAttestationManifest(candidate v1.Descriptor) bool {
	if candidate.Annotations["vnd.docker.reference.type"] == "attestation-manifest" {
		return true
	}
	return candidate.Platform != nil && strings.EqualFold(candidate.Platform.OS, "unknown")
}

// buildRuntimeRegistryAuth resolves credentials used to read the runtime
// repository. It prefers a static auth file and otherwise reads the operator's
// runtime pull Secret. It returns (nil, nil) when anonymous access is intended
// (loopback test registries); callers must not treat that as an error.
func (e *Engine) buildRuntimeRegistryAuth(ctx context.Context) (*RegistryAuth, error) {
	if e.buildRuntimeAuth != nil {
		return e.buildRuntimeAuth, nil
	}
	if e.cfg.RegistryRuntimeSecret == "" || e.buildRuntimeRepository == "" {
		return nil, nil
	}
	parsed, err := parseRepositoryBase(e.buildRuntimeRepository)
	if err != nil {
		return nil, err
	}
	secret, err := e.client.CoreV1().Secrets(e.namespace).Get(ctx, e.cfg.RegistryRuntimeSecret, meta.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("read runtime registry Secret: %w", err)
	}
	payload := secret.Data[core.DockerConfigJsonKey]
	if len(payload) == 0 {
		return nil, errors.New("runtime registry Secret has no .dockerconfigjson")
	}
	var file registryAuthFile
	if err := json.Unmarshal(payload, &file); err != nil {
		return nil, errors.New("runtime registry Secret is not valid Docker config JSON")
	}
	host := normalizeRegistryAuthHost(parsed.RegistryStr())
	keys := make([]string, 0, len(file.Auths))
	for key := range file.Auths {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		if normalizeRegistryAuthHost(key) != host {
			continue
		}
		return registryCredentialsFromEntry(file.Auths[key], host)
	}
	return nil, nil
}

// resolveLocalImageReference lets a BuildKit frontend resolve a tag that dink
// already knows (for example a Compose service image built moments earlier)
// to the immutable digest in the runtime registry. Unknown references are left
// for the builder's normal registry resolution.
func (e *Engine) resolveLocalImageReference(ctx context.Context, ref string) (string, bool) {
	if strings.TrimSpace(ref) == "" {
		return "", false
	}
	image, err := e.findImage(ctx, ref)
	if err != nil || image.DigestRef == "" {
		return "", false
	}
	if image.BuilderRef != "" {
		return image.BuilderRef, true
	}
	return image.DigestRef, true
}

// verifyBuiltTag confirms that the unique scoped tag allocated for a Solve
// resolves to an immutable manifest/index digest in the runtime-visible
// repository. The daemon generally cannot reach the builder-visible push
// address (a managed builder may only be reachable from inside its Pod or a
// builder network), while kubelet pulls the image through the configured
// runtime alias of the same scoped repository. Verification therefore projects
// the same scoped tag onto that alias and uses runtime pull credentials and TLS
// options, never push credentials. The Docker image ID is a separate config
// digest; callers must not substitute it here. A tag that has not landed (or a
// replacement manifest) is never published as a Docker alias.
func (e *Engine) verifyBuiltTag(ctx context.Context, tag string) (string, error) {
	if e.buildkit == nil {
		return "", errors.New("build backend is not configured")
	}
	trimmed := strings.TrimSpace(tag)
	if trimmed == "" {
		return "", errors.New("build tag is required")
	}
	parsed, err := e.parseRegistryTag(trimmed)
	if err != nil {
		return "", errors.New("build tag is invalid")
	}
	if !referenceWithinRepository(trimmed, e.buildkit.buildRepository) {
		return "", errors.New("build tag is outside the scoped build repository")
	}
	runtimeRepository := strings.TrimSuffix(strings.TrimSpace(e.buildRuntimeRepository), "/")
	if runtimeRepository == "" {
		runtimeRepository = strings.TrimSuffix(strings.TrimSpace(e.buildkit.runtimeRepository), "/")
	}
	if runtimeRepository == "" {
		return "", errors.New("build runtime repository is not configured")
	}
	runtimeParsed, err := e.parseRegistryTag(runtimeRepository + ":" + parsed.TagStr())
	if err != nil {
		return "", errors.New("runtime build tag is invalid")
	}
	auth, err := e.buildRuntimeRegistryAuth(ctx)
	if err != nil {
		return "", err
	}
	if auth == nil && !isLoopbackRegistry(runtimeParsed.RegistryStr()) {
		// Anonymous reads are an intentional option only for disposable
		// loopback registries. Without daemon-side runtime credentials this tag
		// cannot be verified, so fail explicitly instead of attempting (or
		// reporting) an anonymous publish.
		return "", fmt.Errorf("no runtime registry credentials are available to verify the scoped build tag at %s", runtimeParsed.RegistryStr())
	}
	options := runtimeRemoteOptions(ctx, auth)
	descriptor, err := remote.Head(runtimeParsed, options...)
	if err != nil {
		return "", fmt.Errorf("registry lookup of scoped build tag failed: %w", err)
	}
	digest, err := canonicalDockerDigest(descriptor.Digest.String())
	if err != nil {
		return "", errors.New("registry returned an invalid digest for the scoped build tag")
	}
	if !descriptor.MediaType.IsImage() && !descriptor.MediaType.IsIndex() {
		return "", fmt.Errorf("registry stored the scoped build tag as unsupported media type %s", descriptor.MediaType)
	}
	return digest, nil
}
