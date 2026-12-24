package engine

import (
	"net/http"
	"sort"

	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/types"
)

// distributionInspect implements GET /distribution/{name}/json. dink stores
// immutable manifest digests rather than a local layer store, so the response
// is derived from that digest and the scope-local registry. It never resolves
// a mutable user tag at inspect time.
func (e *Engine) distributionInspect(w http.ResponseWriter, r *http.Request) error {
	value, ok := trimImageAction(r.PathValue("name"), "json")
	if !ok {
		return fail(404, "unsupported distribution endpoint")
	}
	image, err := e.findImage(r.Context(), value)
	if err != nil {
		return err
	}
	fetchReference, err := imageManifestReference(image)
	if err != nil {
		return err
	}
	auth, err := e.imageSaveRegistryAuth(r.Context(), image, fetchReference)
	if err != nil {
		return err
	}
	descriptor, err := remote.Get(fetchReference, remote.WithContext(r.Context()), remote.WithAuth(auth))
	if err != nil {
		return fail(502, "read image %s from its immutable registry digest: %v", image.ID, err)
	}
	platforms := []object{}
	switch descriptor.MediaType {
	case types.OCIImageIndex, types.DockerManifestList:
		index, err := descriptor.ImageIndex()
		if err != nil {
			return fail(502, "decode image index %s: %v", image.ID, err)
		}
		manifest, err := index.IndexManifest()
		if err != nil {
			return fail(502, "read image index %s: %v", image.ID, err)
		}
		seen := map[string]struct{}{}
		for _, candidate := range manifest.Manifests {
			if candidate.Platform == nil || candidate.Platform.OS == "" || candidate.Platform.Architecture == "" {
				continue
			}
			entry := object{"os": candidate.Platform.OS, "architecture": candidate.Platform.Architecture}
			if candidate.Platform.Variant != "" {
				entry["variant"] = candidate.Platform.Variant
			}
			key := candidate.Platform.OS + "/" + candidate.Platform.Architecture + "/" + candidate.Platform.Variant
			if _, ok := seen[key]; ok {
				continue
			}
			seen[key] = struct{}{}
			platforms = append(platforms, entry)
		}
	default:
		platforms = append(platforms, platformObject(image))
	}
	sort.Slice(platforms, func(i, j int) bool {
		left := platforms[i]["os"].(string) + "/" + platforms[i]["architecture"].(string) + "/" + stringValue(platforms[i]["variant"])
		right := platforms[j]["os"].(string) + "/" + platforms[j]["architecture"].(string) + "/" + stringValue(platforms[j]["variant"])
		return left < right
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

func platformObject(image ImageRecord) object {
	entry := object{"os": image.OS, "architecture": image.Architecture}
	if image.Variant != "" {
		entry["variant"] = image.Variant
	}
	return entry
}

func stringValue(value any) string {
	if text, ok := value.(string); ok {
		return text
	}
	return ""
}
