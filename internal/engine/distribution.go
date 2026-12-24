package engine

import (
	"context"
	"errors"
	"net/http"
	"sort"
	"strings"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/remote/transport"
	"github.com/google/go-containerregistry/pkg/v1/types"
)

// distributionInspect implements GET /distribution/{name}/json. Moby resolves
// a named reference directly against its registry on every request; local
// tag state is not authoritative. dink follows that behavior and only uses a
// local record when the request is an image ID, whose recorded immutable
// manifest digest names the registry object to inspect.
func (e *Engine) distributionInspect(w http.ResponseWriter, r *http.Request) error {
	value, ok := trimImageAction(r.PathValue("name"), "json")
	if !ok {
		return fail(404, "unsupported distribution endpoint")
	}

	// Moby ignores malformed X-Registry-Auth for distribution inspect and
	// falls back to anonymous access for compatibility.
	requestAuth, _ := registryAuthFromHeader(r.Header.Get("X-Registry-Auth"))

	var (
		fetchReference name.Reference
		auth           authn.Authenticator
	)
	if isDistributionImageID(value) {
		image, err := e.findImage(r.Context(), value)
		if err != nil {
			return err
		}
		recorded, err := imageManifestReference(image)
		if err != nil {
			return fail(404, "no manifest found for image ID %s", value)
		}
		if err := e.checkDistributionTransport(recorded.Context().RegistryStr()); err != nil {
			return err
		}
		registryOptions := e.registryNameOptions(recorded.Context().RegistryStr())
		fetchReference, err = name.NewDigest(recorded.String(), registryOptions...)
		if err != nil {
			return fail(500, "recorded registry digest for image %s is invalid", image.ID)
		}
		if requestAuth != nil {
			auth = registryAuthn(requestAuth)
		} else {
			auth, err = e.imageSaveRegistryAuth(r.Context(), image, fetchReference)
			if err != nil {
				return err
			}
		}
	} else {
		reference, err := e.parseDistributionReference(value)
		if err != nil {
			return err
		}
		fetchReference = reference
		if requestAuth != nil {
			auth = registryAuthn(requestAuth)
		} else {
			auth = authn.Anonymous
		}
	}

	descriptor, err := remote.Get(fetchReference,
		remote.WithContext(r.Context()), remote.WithAuth(auth))
	if err != nil {
		return distributionRegistryError(fetchReference, err)
	}

	platforms := []object{}
	seen := map[string]struct{}{}
	switch descriptor.MediaType {
	case types.OCIImageIndex, types.DockerManifestList:
		index, err := descriptor.ImageIndex()
		if err != nil {
			return fail(502, "decode image index %s: %v", fetchReference, err)
		}
		manifest, err := index.IndexManifest()
		if err != nil {
			return fail(502, "read image index %s: %v", fetchReference, err)
		}
		for _, candidate := range manifest.Manifests {
			if candidate.Platform == nil || candidate.Platform.OS == "" || candidate.Platform.Architecture == "" {
				continue
			}
			addDistributionPlatform(&platforms, seen, candidate.Platform)
		}
	case types.OCIManifestSchema1, types.DockerManifestSchema2:
		// Moby reads the single-manifest configuration and reports the
		// platform recorded there. A missing or unreadable config is ignored
		// rather than turning inspect into an error with no platform list.
		if image, err := descriptor.Image(); err == nil {
			if config, err := image.ConfigFile(); err == nil {
				platform := &v1.Platform{
					OS: config.OS, Architecture: config.Architecture,
					Variant: config.Variant, OSVersion: config.OSVersion,
					OSFeatures: config.OSFeatures,
				}
				if platform.OS != "" || platform.Architecture != "" {
					addDistributionPlatform(&platforms, seen, platform)
				}
			}
		}
	case types.DockerManifestSchema1, types.DockerManifestSchema1Signed:
		return fail(400, "Docker Image Format v1 and Docker Image manifest version 2 schema 1 are not supported")
	}

	sort.Slice(platforms, func(i, j int) bool {
		return distributionPlatformKey(platforms[i]) < distributionPlatformKey(platforms[j])
	})
	jsonResponse(w, http.StatusOK, object{
		"Descriptor": object{
			"mediaType": string(descriptor.MediaType),
			"digest":    descriptor.Digest.String(),
			"size":      descriptor.Size,
		},
		"Platforms": platforms,
	})
	return nil
}

// isDistributionImageID recognizes the full and abbreviated Docker image ID
// forms that a client may use instead of a repository name. A twelve-character
// prefix is the shortest common CLI abbreviation.
func isDistributionImageID(value string) bool {
	value = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(value), "sha256:"))
	if len(value) < 12 || len(value) > 64 {
		return false
	}
	for _, char := range value {
		switch {
		case char >= '0' && char <= '9':
		case char >= 'a' && char <= 'f':
		case char >= 'A' && char <= 'F':
		default:
			return false
		}
	}
	return true
}

func (e *Engine) parseDistributionReference(value string) (name.Reference, error) {
	provisional, err := name.ParseReference(value, name.StrictValidation)
	if err != nil {
		return nil, fail(400, "invalid image reference %q: %v", value, err)
	}
	if err := e.checkDistributionTransport(provisional.Context().RegistryStr()); err != nil {
		return nil, err
	}
	return name.ParseReference(value, e.registryNameOptions(provisional.Context().RegistryStr())...)
}

// checkDistributionTransport applies the same explicit plaintext policy as
// the configured registry backends. A user-supplied named reference cannot
// downgrade an arbitrary loopback or RFC1918 host to HTTP; only a host already
// configured as a push/runtime/build registry may use --registry-allow-http.
func (e *Engine) checkDistributionTransport(host string) error {
	if !isImplicitPlaintextRegistry(host) {
		return nil
	}
	if e.cfg.RegistryAllowHTTP && e.verifiableRegistryHosts()[normalizeRegistryAuthHost(host)] {
		return nil
	}
	return fail(500, "registry %q would use plain HTTP; pass --registry-allow-http only for an isolated test registry, or configure a TLS registry", host)
}

func distributionRegistryError(reference name.Reference, err error) error {
	registry := reference.Context().RegistryStr()
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return fail(504, "timed out while reading %s from registry %s", reference, registry)
	}
	var transportErr *transport.Error
	if errors.As(err, &transportErr) {
		switch transportErr.StatusCode {
		case http.StatusUnauthorized, http.StatusForbidden:
			return fail(401, "registry authentication failed for %s", registry)
		case http.StatusNotFound:
			return fail(404, "No such image: %s", reference)
		}
	}
	return fail(502, "read image %s from registry %s: %v", reference, registry, err)
}

func addDistributionPlatform(platforms *[]object, seen map[string]struct{}, platform *v1.Platform) {
	entry := object{"os": platform.OS, "architecture": platform.Architecture}
	if platform.Variant != "" {
		entry["variant"] = platform.Variant
	}
	if platform.OSVersion != "" {
		entry["os.version"] = platform.OSVersion
	}
	if len(platform.OSFeatures) > 0 {
		entry["os.features"] = append([]string(nil), platform.OSFeatures...)
	}
	key := distributionPlatformKey(entry)
	if _, ok := seen[key]; ok {
		return
	}
	seen[key] = struct{}{}
	*platforms = append(*platforms, entry)
}

func distributionPlatformKey(entry object) string {
	features := ""
	if values, ok := entry["os.features"].([]string); ok {
		features = strings.Join(values, ",")
	}
	return strings.Join([]string{
		stringValue(entry["os"]), stringValue(entry["architecture"]),
		stringValue(entry["variant"]), stringValue(entry["os.version"]), features,
	}, "\x00")
}

func stringValue(value any) string {
	if text, ok := value.(string); ok {
		return text
	}
	return ""
}
