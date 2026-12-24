package engine

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/tarball"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// saveImages implements GET /images/get. dink does not retain image layers in
// Kubernetes, so it re-reads only the immutable manifest digest recorded for
// the owned image record. User-selected tags and IDs never become mutable
// registry fetches. The resulting Docker-save tar is streamed to the client.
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
	if err := tarball.MultiRefWrite(archive, w); err != nil {
		return fmt.Errorf("write Docker image archive: %w", err)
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
	return nil, fail(409, "image %s has no immutable registry manifest digest; image save is available only for pulled, loaded, or built images", image.ID)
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
