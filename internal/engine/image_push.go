package engine

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote"
)

// pushImage implements POST /images/{name}/push. dink does not store layers
// itself, so the source is always re-read by its recorded immutable manifest
// digest. The destination tag and the caller-supplied X-Registry-Auth are used
// only for this request; dink never persists push credentials.
func (e *Engine) pushImage(w http.ResponseWriter, r *http.Request) error {
	destination, err := imagePushDestination(r.PathValue("name"), r.URL.Query().Get("tag"))
	if err != nil {
		return err
	}
	// Docker CLI sends the repository in the path and the tag in the tag query.
	// Resolve the complete reference before looking up the local image; looking
	// up the repository-only path would canonicalize it to :latest and miss a
	// tagged image.
	image, err := e.findImage(r.Context(), destination.Name())
	if err != nil {
		return err
	}
	source, err := imageManifestReference(image)
	if err != nil {
		return err
	}
	sourceAuth, err := e.imageSaveRegistryAuth(r.Context(), image, source)
	if err != nil {
		return err
	}
	fetched, err := remote.Image(source, remote.WithContext(r.Context()), remote.WithAuth(sourceAuth))
	if err != nil {
		return fail(502, "read image %s from its immutable registry digest: %v", image.ID, err)
	}
	destinationAuth, err := registryAuthFromHeader(r.Header.Get("X-Registry-Auth"))
	if err != nil {
		return err
	}
	authenticator := authn.Anonymous
	if destinationAuth != nil {
		authenticator = registryAuthn(destinationAuth)
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	encoder := json.NewEncoder(w)
	_ = encoder.Encode(object{"status": "The push refers to repository [" + destination.Context().Name() + "]"})
	if err := remote.Write(destination, fetched, remote.WithContext(r.Context()), remote.WithAuth(authenticator)); err != nil {
		message := fmt.Sprintf("push %s: %v", destination.Name(), err)
		_ = encoder.Encode(object{"errorDetail": object{"message": message}, "error": message})
		return nil
	}
	manifest, err := fetched.Digest()
	if err != nil {
		message := fmt.Sprintf("read pushed manifest digest: %v", err)
		_ = encoder.Encode(object{"errorDetail": object{"message": message}, "error": message})
		return nil
	}
	size, err := imageManifestSize(fetched)
	if err != nil {
		message := fmt.Sprintf("read pushed manifest size: %v", err)
		_ = encoder.Encode(object{"errorDetail": object{"message": message}, "error": message})
		return nil
	}
	_ = encoder.Encode(object{"status": fmt.Sprintf("%s: digest: %s size: %d", destination.Identifier(), manifest.String(), size)})
	return nil
}

// imagePushDestination implements the Docker CLI convention of sending the
// repository in the path and the tag in the tag query parameter. It also
// accepts a fully tagged path when callers send no tag query.
func imagePushDestination(nameValue, tagValue string) (name.Tag, error) {
	nameValue = strings.TrimSpace(nameValue)
	tagValue = strings.TrimSpace(tagValue)
	if nameValue == "" {
		return name.Tag{}, fail(400, "image name is required")
	}
	if strings.Contains(nameValue, "@") {
		return name.Tag{}, fail(400, "image push requires a tag, not a digest reference")
	}
	if tagValue != "" {
		lastSlash := strings.LastIndex(nameValue, "/")
		if colon := strings.LastIndex(nameValue, ":"); colon > lastSlash {
			nameValue = nameValue[:colon]
		}
		nameValue += ":" + tagValue
	} else if colon := strings.LastIndex(nameValue, ":"); colon <= strings.LastIndex(nameValue, "/") {
		nameValue += ":latest"
	}
	destination, err := name.NewTag(nameValue, name.StrictValidation)
	if err != nil {
		return name.Tag{}, fail(400, "invalid image push reference %q", nameValue)
	}
	return destination, nil
}

func imageManifestSize(image v1.Image) (int64, error) {
	manifest, err := image.Manifest()
	if err != nil {
		return 0, err
	}
	var size int64
	for _, layer := range manifest.Layers {
		size += layer.Size
	}
	return size, nil
}
