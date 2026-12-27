package engine

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func (e *Engine) findImage(ctx context.Context, ref string) (ImageRecord, error) {
	return e.findImagePlatform(ctx, ref, Platform{})
}

// findImagePlatform resolves an image by ID, tag, or digest. An explicit
// platform must match exactly (arm64 without a variant is treated as v8).
// Without one the daemon's runtime platform wins; a unique match is accepted
// regardless so records written before platform tracking stay addressable.
func (e *Engine) findImagePlatform(ctx context.Context, ref string, requested Platform) (ImageRecord, error) {
	records, err := e.records(ctx, "image")
	if err != nil {
		return ImageRecord{}, err
	}
	ref = strings.TrimSpace(ref)
	matches := []ImageRecord{}
	idPrefix := []ImageRecord{}
	for i := range records {
		var image ImageRecord
		if err := json.Unmarshal([]byte(records[i].Data["record"]), &image); err != nil {
			return ImageRecord{}, err
		}
		if imageReferenceMatches(image, ref) {
			matches = append(matches, image)
			continue
		}
		if ref != "" && (strings.HasPrefix(image.ID, ref) || strings.HasPrefix(strings.TrimPrefix(image.ID, "sha256:"), ref)) {
			idPrefix = append(idPrefix, image)
		}
	}
	if len(matches) == 0 {
		if len(idPrefix) > 1 {
			return ImageRecord{}, fail(409, "ambiguous image ID prefix: %s", ref)
		}
		matches = idPrefix
	}
	if len(matches) == 0 {
		return ImageRecord{}, fail(404, "No such image: %s", ref)
	}
	requested = requested.normalized()
	if !requested.IsZero() {
		for _, image := range matches {
			if samePlatform(imagePlatform(image), requested) {
				return image, nil
			}
		}
		return ImageRecord{}, fail(404, "No such image: %s", ref)
	}
	want := runtimePlatform()
	for _, image := range matches {
		if samePlatform(imagePlatform(image), want) {
			return image, nil
		}
	}
	if len(matches) == 1 {
		return matches[0], nil
	}
	sortImagesByRecency(matches)
	return matches[0], nil
}

func imageReferenceMatches(image ImageRecord, ref string) bool {
	if ref == "" {
		return false
	}
	if image.ID == ref || strings.TrimPrefix(image.ID, "sha256:") == strings.TrimPrefix(ref, "sha256:") {
		return true
	}
	wanted := canonicalImageReference(ref)
	if wanted == "" {
		return false
	}
	values := append([]string{image.Ref, image.DigestRef}, image.RepoTags...)
	values = append(values, image.RepoDigests...)
	for _, value := range values {
		if value != "" && canonicalImageReference(value) == wanted {
			return true
		}
	}
	return false
}

func (e *Engine) imageStorageKey(image ImageRecord) string { return digest(image.ID)[:48] }

func (e *Engine) upsertImage(ctx context.Context, image ImageRecord) error {
	key := e.imageStorageKey(image)
	record, err := e.getRecord(ctx, "image", key)
	if statusOf(err) == 404 {
		if _, err := e.store(ctx, "image", key, image); err != nil {
			return err
		}
		return e.retagImages(ctx, image)
	}
	if err != nil {
		return err
	}
	var existing ImageRecord
	if err := json.Unmarshal([]byte(record.Data["record"]), &existing); err != nil {
		return err
	}
	merged := image
	merged.RepoTags = uniqueStrings(append(existing.RepoTags, image.RepoTags...))
	merged.RepoDigests = uniqueStrings(append(existing.RepoDigests, image.RepoDigests...))
	if merged.PullSecret == "" {
		merged.PullSecret = existing.PullSecret
	}
	if merged.DigestRef == "" {
		merged.DigestRef = existing.DigestRef
	}
	if merged.Ref == "" {
		merged.Ref = existing.Ref
	}
	if merged.Created.IsZero() {
		merged.Created = existing.Created
	}
	if len(merged.Config) == 0 {
		merged.Config = existing.Config
	}
	if merged.Labels == nil {
		merged.Labels = existing.Labels
	}
	if merged.Size == 0 {
		merged.Size = existing.Size
	}
	if len(merged.LayerSizes) == 0 {
		merged.LayerSizes = existing.LayerSizes
	}
	if merged.Architecture == "" {
		merged.Architecture = existing.Architecture
	}
	if merged.Variant == "" {
		merged.Variant = existing.Variant
	}
	if merged.OS == "" {
		merged.OS = existing.OS
	}
	if err := e.updateRecord(ctx, record, merged); err != nil {
		return err
	}
	return e.retagImages(ctx, merged)
}

// retagImages gives every tag a single current owner per platform. Image
// records are keyed by config digest, so a rebuilt image using the same Compose
// tag is a distinct record. The newer record owns the tag; the older record on
// the same platform remains inspectable by ID or digest but loses the
// user-facing tag. Records for a different platform keep their tag so one
// reference can resolve to both an amd64 and an arm64 image.
func (e *Engine) retagImages(ctx context.Context, current ImageRecord) error {
	tags := map[string]bool{}
	for _, value := range current.RepoTags {
		if key := canonicalImageReference(value); key != "" {
			tags[key] = true
		}
	}
	if key := canonicalImageReference(current.Ref); key != "" {
		tags[key] = true
	}
	if len(tags) == 0 {
		return nil
	}
	currentPlatform := imagePlatform(current)
	records, err := e.records(ctx, "image")
	if err != nil {
		return err
	}
	for i := range records {
		var image ImageRecord
		if err := json.Unmarshal([]byte(records[i].Data["record"]), &image); err != nil {
			return err
		}
		if image.ID == current.ID {
			continue
		}
		if !samePlatform(imagePlatform(image), currentPlatform) {
			continue
		}
		changed := tags[canonicalImageReference(image.Ref)]
		kept := make([]string, 0, len(image.RepoTags))
		for _, value := range image.RepoTags {
			if tags[canonicalImageReference(value)] {
				changed = true
				continue
			}
			kept = append(kept, value)
		}
		if !changed {
			continue
		}
		image.RepoTags = kept
		if tags[canonicalImageReference(image.Ref)] {
			switch {
			case len(image.RepoTags) > 0:
				image.Ref = image.RepoTags[0]
			case image.DigestRef != "":
				image.Ref = image.DigestRef
			default:
				image.Ref = image.ID
			}
		}
		if err := e.updateRecord(ctx, &records[i], image); err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) pullImage(w http.ResponseWriter, r *http.Request) error {
	// POST /images/create is shared by pull and import. Docker distinguishes
	// them with fromImage (pull) versus fromSrc (import); a request that names
	// fromSrc is never treated as a pull.
	if fromSrc := r.URL.Query().Get("fromSrc"); fromSrc != "" {
		return e.importImageHandler(w, r, fromSrc)
	}
	reference := r.URL.Query().Get("fromImage")
	if reference == "" {
		return fail(400, "fromImage is required")
	}
	if tag := r.URL.Query().Get("tag"); tag != "" && !strings.Contains(reference, "@") {
		// Docker sends an explicit digest as fromImage=<repository>&tag=sha256:<hex>
		// rather than embedding it in fromImage. Tags cannot contain a colon, so a
		// colon here means the value is a digest and must be joined with "@".
		if strings.Contains(tag, ":") {
			reference += "@" + tag
		} else {
			lastSlash := strings.LastIndex(reference, "/")
			lastColon := strings.LastIndex(reference, ":")
			if lastColon <= lastSlash {
				reference += ":" + tag
			}
		}
	}
	auth, err := registryAuthFromHeader(r.Header.Get("X-Registry-Auth"))
	if err != nil {
		return err
	}
	platform, err := parsePlatformQuery(r.URL.Query().Get("platform"))
	if err != nil {
		return err
	}
	image, err := e.images.Pull(r.Context(), reference, auth, platform)
	if err != nil {
		return err
	}
	if auth != nil {
		secret, err := e.ensurePullSecret(r.Context(), image, auth)
		if err != nil {
			return err
		}
		image.PullSecret = secret
	}
	if err := e.upsertImage(r.Context(), image); err != nil {
		return err
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	encoder := json.NewEncoder(w)
	_ = encoder.Encode(PullProgress{Status: "Pulling from " + reference, ID: image.ID})
	_ = encoder.Encode(PullProgress{Status: "Digest: " + image.DigestRef, ID: image.ID})
	_ = encoder.Encode(PullProgress{Status: "Status: Downloaded newer image for " + reference})
	e.emit("image", "pull", image.ID, map[string]string{"name": reference})
	return nil
}

func registryAuthFromHeader(value string) (*RegistryAuth, error) {
	if value == "" || value == "null" {
		return nil, nil
	}
	decoded, err := base64.StdEncoding.DecodeString(value)
	if err != nil {
		decoded, err = base64.RawURLEncoding.DecodeString(value)
	}
	if err != nil {
		return nil, fail(400, "X-Registry-Auth is not valid base64")
	}
	var auth RegistryAuth
	if err := json.Unmarshal(decoded, &auth); err != nil {
		return nil, fail(400, "X-Registry-Auth is not valid registry auth JSON")
	}
	// Docker CLI sends the base64 encoding of an empty JSON object for
	// anonymous pulls. Treat that exactly like a missing header so dink does
	// not create or read registry Secrets without credentials.
	if auth.Username == "" && auth.Password == "" && auth.Auth == "" && auth.Email == "" &&
		auth.IdentityToken == "" && auth.RegistryToken == "" && auth.ServerAddress == "" {
		return nil, nil
	}
	return &auth, nil
}

func (e *Engine) ensurePullSecret(ctx context.Context, image ImageRecord, auth *RegistryAuth) (string, error) {
	if e.cfg.ReservedSlots > 0 {
		return "", fail(501, "reserved slots do not support pull Secrets")
	}
	name := e.metadata("image", e.imageStorageKey(image)+"/pull").Name
	payload, err := dockerConfigJSON(image.Ref, auth)
	if err != nil {
		return "", fail(400, "invalid registry authentication")
	}
	secret := &core.Secret{
		ObjectMeta: e.metadata("image", e.imageStorageKey(image)+"/pull"),
		Type:       core.SecretTypeDockerConfigJson,
		Data:       map[string][]byte{core.DockerConfigJsonKey: payload},
	}
	secrets := e.client.CoreV1().Secrets(e.namespace)
	existing, err := secrets.Get(ctx, name, meta.GetOptions{})
	if apierrors.IsNotFound(err) {
		if _, err := secrets.Create(ctx, secret, meta.CreateOptions{}); err != nil {
			return "", err
		}
		return name, nil
	}
	if err != nil {
		return "", err
	}
	if !e.owns(existing, "image") {
		return "", fail(409, "registry pull Secret name is occupied by an unowned object")
	}
	existing.Data = secret.Data
	existing.Type = secret.Type
	if _, err := secrets.Update(ctx, existing, meta.UpdateOptions{}); err != nil {
		return "", err
	}
	return name, nil
}

func (e *Engine) listImages(w http.ResponseWriter, r *http.Request) error {
	filters, err := parseFilters(r)
	if err != nil {
		return err
	}
	records, err := e.records(r.Context(), "image")
	if err != nil {
		return err
	}
	result := []object{}
	for i := range records {
		var image ImageRecord
		if err := json.Unmarshal([]byte(records[i].Data["record"]), &image); err != nil {
			return err
		}
		if !matchesAny(filters["reference"], func(value string) bool {
			for _, tag := range append(append([]string{}, image.RepoTags...), image.RepoDigests...) {
				if strings.Contains(tag, value) {
					return true
				}
			}
			return false
		}) {
			continue
		}
		result = append(result, imageSummary(image))
	}
	jsonResponse(w, 200, result)
	return nil
}

func imageSummary(image ImageRecord) object {
	labels := image.Labels
	if labels == nil {
		labels = map[string]string{}
	}
	return object{
		"Id": image.ID, "ParentId": "", "RepoTags": nonNilStrings(image.RepoTags),
		"RepoDigests": nonNilStrings(image.RepoDigests), "Created": image.Created.Unix(),
		"Size": image.Size, "VirtualSize": image.Size, "SharedSize": -1, "Labels": labels,
		"Containers": -1, "Architecture": image.Architecture, "Os": image.OS,
	}
}

func nonNilStrings(values []string) []string {
	if values == nil {
		return []string{}
	}
	return values
}

func (e *Engine) inspectImage(w http.ResponseWriter, r *http.Request) error {
	platform, err := parsePlatformQuery(r.URL.Query().Get("platform"))
	if err != nil {
		return err
	}
	image, err := e.findImagePlatform(r.Context(), r.PathValue("name"), platform)
	if err != nil {
		return err
	}
	result := imageSummary(image)
	// ImageSummary.Created is Unix seconds, while ImageInspect.Created is an
	// RFC3339 timestamp. Compose's ImageInspectResult decoder relies on this
	// distinction.
	result["Created"] = image.Created.UTC().Format(time.RFC3339Nano)
	result["Config"] = imageInspectConfig(image.Config)
	result["Container"] = ""
	result["DockerVersion"] = ""
	result["Author"] = imageAuthor(image.Config)
	result["GraphDriver"] = object{"Data": object{}, "Name": "kubernetes"}
	result["RootFS"] = object{"Type": "layers", "Layers": imageRootFSLayers(image.Config)}
	result["Metadata"] = object{"LastTagTime": "0001-01-01T00:00:00Z"}
	if image.Variant != "" {
		result["Variant"] = image.Variant
	}
	jsonResponse(w, 200, result)
	return nil
}

// imageInspectConfig returns the Docker-style container configuration. The
// OCI image config file stores those fields under a nested "config" key, but
// Docker's ImageInspect.Config exposes them at the top level. Compose's
// ImageInspectResult decoder indexes fields such as Config.Cmd directly, so a
// raw OCI envelope would silently produce empty commands and entrypoints.
func imageAuthor(raw json.RawMessage) string {
	var envelope struct {
		Author string `json:"author"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return ""
	}
	return envelope.Author
}

func imageInspectConfig(raw json.RawMessage) object {
	cfg := object{}
	var envelope map[string]json.RawMessage
	if err := json.Unmarshal(raw, &envelope); err == nil {
		inner, ok := envelope["config"]
		if ok && len(inner) > 0 && string(inner) != "null" {
			if err := json.Unmarshal(inner, &cfg); err != nil {
				cfg = object{}
			}
		} else if err := json.Unmarshal(raw, &cfg); err != nil {
			cfg = object{}
		}
	}
	defaults := object{
		"Hostname": "", "Domainname": "", "User": "", "AttachStdin": false,
		"AttachStdout": false, "AttachStderr": false, "Tty": false,
		"OpenStdin": false, "StdinOnce": false, "Env": []string{},
		"Cmd": nil, "Image": "", "Volumes": nil, "WorkingDir": "",
		"Entrypoint": nil, "OnBuild": nil, "Labels": map[string]string{},
		"StopSignal": "", "StopTimeout": nil, "Shell": nil,
	}
	for key, value := range defaults {
		if _, ok := cfg[key]; !ok {
			cfg[key] = value
		}
	}
	return cfg
}

func (e *Engine) imageHistory(w http.ResponseWriter, r *http.Request) error {
	platform, err := parsePlatformQuery(r.URL.Query().Get("platform"))
	if err != nil {
		return err
	}
	image, err := e.findImagePlatform(r.Context(), r.PathValue("name"), platform)
	if err != nil {
		return err
	}
	jsonResponse(w, 200, imageHistoryItems(image))
	return nil
}

// imageConfigMetadata is the subset of the OCI image configuration needed to
// describe an image's layers and build history. Docker reports RootFS.Layers as
// the config's uncompressed diff IDs, not the compressed manifest layer digests.
type imageConfigMetadata struct {
	RootFS struct {
		DiffIDs []string `json:"diff_ids"`
	} `json:"rootfs"`
	History []struct {
		Created    *time.Time `json:"created"`
		CreatedBy  string     `json:"created_by"`
		Comment    string     `json:"comment"`
		EmptyLayer bool       `json:"empty_layer"`
	} `json:"history"`
}

func parseImageConfigMetadata(raw json.RawMessage) imageConfigMetadata {
	var metadata imageConfigMetadata
	_ = json.Unmarshal(raw, &metadata)
	return metadata
}

func imageRootFSLayers(raw json.RawMessage) []string {
	layers := parseImageConfigMetadata(raw).RootFS.DiffIDs
	if layers == nil {
		return []string{}
	}
	return layers
}

// imageHistoryItems mirrors the Docker daemon's history shape: OCI history is
// oldest-first while the Engine API returns newest-first. Non-empty history
// entries consume diff IDs in order and receive that layer's compressed size.
// dink does not retain parent image records, so only the newest entry is
// addressable by the image ID and carries the image's tags.
func imageHistoryItems(image ImageRecord) []object {
	metadata := parseImageConfigMetadata(image.Config)
	items := make([]object, 0, len(metadata.History))
	layerIndex := 0
	for _, entry := range metadata.History {
		var size int64
		if !entry.EmptyLayer {
			if layerIndex < len(image.LayerSizes) {
				size = image.LayerSizes[layerIndex]
			}
			layerIndex++
		}
		var created int64
		if entry.Created != nil {
			created = entry.Created.Unix()
		}
		items = append(items, object{
			"Id": "<missing>", "Created": created, "CreatedBy": entry.CreatedBy,
			"Comment": entry.Comment, "Size": size, "Tags": []string{},
		})
	}
	for left, right := 0, len(items)-1; left < right; left, right = left+1, right-1 {
		items[left], items[right] = items[right], items[left]
	}
	if len(items) > 0 {
		items[0]["Id"] = image.ID
		items[0]["Tags"] = nonNilStrings(image.RepoTags)
	}
	return items
}

func (e *Engine) tagImage(w http.ResponseWriter, r *http.Request) error {
	image, err := e.findImage(r.Context(), r.PathValue("name"))
	if err != nil {
		return err
	}
	repo := r.URL.Query().Get("repo")
	tag := r.URL.Query().Get("tag")
	if repo == "" {
		return fail(400, "repo is required")
	}
	if tag == "" {
		tag = "latest"
	}
	reference := normalizeImageReference(repo + ":" + tag)
	image.RepoTags = uniqueStrings(append(image.RepoTags, reference))
	// Keep the first user-facing reference as the record's primary ref. The
	// new tag is still discoverable through RepoTags, and replacing Ref here
	// would make a later `docker image rm <new-tag>` leave the removed alias
	// resolvable through Ref.
	if image.Ref == "" || image.Ref == image.ID {
		image.Ref = reference
	}
	if err := e.upsertImage(r.Context(), image); err != nil {
		return err
	}
	w.WriteHeader(http.StatusCreated)
	return nil
}

func (e *Engine) deleteImage(w http.ResponseWriter, r *http.Request) error {
	ref := r.PathValue("name")
	image, err := e.findImage(r.Context(), ref)
	if err != nil {
		return err
	}
	record, err := e.getRecord(r.Context(), "image", e.imageStorageKey(image))
	if err != nil {
		return err
	}
	force := queryTrue(r, "force")
	inUse, err := e.imageContainerUser(r.Context(), image.ID)
	if err != nil {
		return err
	}

	// A tag reference removes only that tag. The image record (and every other
	// tag, digest, and the Docker image ID) stays inspectable and runnable.
	if index, tag := imageTagPosition(image, ref); index >= 0 {
		remaining := append([]string{}, image.RepoTags[:index]...)
		remaining = append(remaining, image.RepoTags[index+1:]...)
		if len(remaining) > 0 {
			image.RepoTags = remaining
			if canonicalImageReference(image.Ref) == canonicalImageReference(tag) {
				image.Ref = imageDisplayReference(image)
			}
			if err := e.updateRecord(r.Context(), record, image); err != nil {
				return err
			}
			e.emit("image", "untag", image.ID, map[string]string{"name": tag})
			jsonResponse(w, 200, []object{{"Untagged": tag}})
			return nil
		}
		if inUse != "" && !force {
			return fail(409, "image is being used by container %s", inUse)
		}
		if err := e.deleteImageRecord(r.Context(), record, image); err != nil {
			return err
		}
		jsonResponse(w, 200, []object{{"Untagged": tag}, {"Deleted": image.ID}})
		return nil
	}

	// A digest reference removes only that digest. If tags remain the image
	// record is retained, matching Docker's repository-reference semantics.
	if index, digestRef := imageDigestPosition(image, ref); index >= 0 {
		remaining := append([]string{}, image.RepoDigests[:index]...)
		remaining = append(remaining, image.RepoDigests[index+1:]...)
		if len(image.RepoTags) > 0 || len(remaining) > 0 {
			image.RepoDigests = remaining
			if canonicalImageReference(image.DigestRef) == canonicalImageReference(digestRef) {
				image.DigestRef = ""
				if len(remaining) > 0 {
					image.DigestRef = remaining[0]
				}
			}
			if err := e.updateRecord(r.Context(), record, image); err != nil {
				return err
			}
			e.emit("image", "untag", image.ID, map[string]string{"name": digestRef})
			jsonResponse(w, 200, []object{{"Untagged": digestRef}})
			return nil
		}
		if inUse != "" && !force {
			return fail(409, "image is being used by container %s", inUse)
		}
		if err := e.deleteImageRecord(r.Context(), record, image); err != nil {
			return err
		}
		jsonResponse(w, 200, []object{{"Untagged": digestRef}, {"Deleted": image.ID}})
		return nil
	}

	// The reference is the image ID. Docker refuses to delete an image that is
	// referenced by more than one repository unless force is set.
	if len(uniqueCanonicalTags(image.RepoTags)) > 1 && !force {
		return fail(409, "conflict: unable to delete %s (must be forced) - image is referenced in multiple repositories", ref)
	}
	if inUse != "" && !force {
		return fail(409, "image is being used by container %s", inUse)
	}
	if err := e.deleteImageRecord(r.Context(), record, image); err != nil {
		return err
	}
	result := make([]object, 0, len(image.RepoTags)+1)
	for _, tag := range image.RepoTags {
		result = append(result, object{"Untagged": tag})
	}
	result = append(result, object{"Deleted": image.ID})
	jsonResponse(w, 200, result)
	return nil
}

func imageTagPosition(image ImageRecord, ref string) (int, string) {
	wanted := canonicalImageReference(ref)
	if wanted == "" {
		return -1, ""
	}
	for i, tag := range image.RepoTags {
		if canonicalImageReference(tag) == wanted {
			return i, tag
		}
	}
	return -1, ""
}

func imageDigestPosition(image ImageRecord, ref string) (int, string) {
	wanted := canonicalImageReference(ref)
	if wanted == "" {
		return -1, ""
	}
	for i, digestRef := range image.RepoDigests {
		if canonicalImageReference(digestRef) == wanted {
			return i, digestRef
		}
	}
	return -1, ""
}

func uniqueCanonicalTags(tags []string) []string {
	seen := map[string]bool{}
	result := make([]string, 0, len(tags))
	for _, tag := range tags {
		key := canonicalImageReference(tag)
		if key == "" || seen[key] {
			continue
		}
		seen[key] = true
		result = append(result, key)
	}
	return result
}

func imageDisplayReference(image ImageRecord) string {
	if len(image.RepoTags) > 0 {
		return image.RepoTags[0]
	}
	if image.DigestRef != "" {
		return image.DigestRef
	}
	if len(image.RepoDigests) > 0 {
		return image.RepoDigests[0]
	}
	return image.ID
}

func (e *Engine) imageContainerUser(ctx context.Context, imageID string) (string, error) {
	containers, err := e.records(ctx, "container")
	if err != nil {
		return "", err
	}
	for i := range containers {
		var c ContainerRecord
		if err := json.Unmarshal([]byte(containers[i].Data["record"]), &c); err != nil {
			continue
		}
		if c.ImageID == imageID {
			return c.Name, nil
		}
	}
	return "", nil
}

func (e *Engine) deleteImageRecord(ctx context.Context, record *core.ConfigMap, image ImageRecord) error {
	if image.PullSecret != "" && image.PullSecret != e.cfg.RegistryRuntimeSecret {
		secret, err := e.client.CoreV1().Secrets(e.namespace).Get(ctx, image.PullSecret, meta.GetOptions{})
		if err == nil {
			if !e.owns(secret, "image") {
				return fail(409, "refusing to delete an unowned image pull Secret")
			}
			if err := e.client.CoreV1().Secrets(e.namespace).Delete(ctx, secret.Name, meta.DeleteOptions{Preconditions: &meta.Preconditions{UID: &secret.UID}}); err != nil && !apierrors.IsNotFound(err) {
				return err
			}
		}
	}
	if err := e.removeRecord(ctx, record); err != nil {
		return err
	}
	e.emit("image", "delete", image.ID, map[string]string{"name": imageDisplayReference(image)})
	return nil
}

func (e *Engine) loadImages(w http.ResponseWriter, r *http.Request) error {
	if r.Body == nil {
		return fail(400, "image archive is empty")
	}
	body := http.MaxBytesReader(w, r.Body, e.cfg.ImageLoadMaxBytes)
	images, err := e.images.Load(r.Context(), body)
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			return fail(413, "image archive exceeds the configured size limit")
		}
		return err
	}
	if len(images) == 0 {
		return fail(400, "image archive contains no images")
	}
	for _, image := range images {
		// A loaded image is pulled by kubelet from the configured runtime
		// repository. Only the Secret name is recorded; dink never reads or
		// stores its contents.
		if e.cfg.RegistryRuntimeSecret != "" {
			image.PullSecret = e.cfg.RegistryRuntimeSecret
		}
		if err := e.upsertImage(r.Context(), image); err != nil {
			return err
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	encoder := json.NewEncoder(w)
	for _, image := range images {
		if len(image.RepoTags) == 0 {
			_ = encoder.Encode(PullProgress{Stream: "Loaded image ID: " + image.ID + "\n"})
		} else {
			for _, tag := range image.RepoTags {
				_ = encoder.Encode(PullProgress{Stream: "Loaded image: " + tag + "\n"})
			}
		}
		e.emit("image", "load", image.ID, map[string]string{"name": image.Ref})
	}
	return nil
}

func (e *Engine) pruneImages(w http.ResponseWriter, r *http.Request) error {
	records, err := e.records(r.Context(), "image")
	if err != nil {
		return err
	}
	inUse := map[string]bool{}
	containers, err := e.records(r.Context(), "container")
	if err != nil {
		return err
	}
	for i := range containers {
		var c ContainerRecord
		if err := json.Unmarshal([]byte(containers[i].Data["record"]), &c); err == nil {
			inUse[c.ImageID] = true
		}
	}
	deleted := []object{}
	for i := range records {
		var image ImageRecord
		if err := json.Unmarshal([]byte(records[i].Data["record"]), &image); err != nil || inUse[image.ID] {
			continue
		}
		if err := e.removeRecord(r.Context(), &records[i]); err != nil {
			return err
		}
		deleted = append(deleted, object{"Untagged": image.Ref, "Deleted": image.ID})
	}
	jsonResponse(w, 200, object{"ImagesDeleted": deleted, "SpaceReclaimed": 0})
	return nil
}

func (e *Engine) imageRoutes() {
	// Docker image references contain literal slashes for repository paths and
	// registry ports (for example docker.io/library/busybox:1.37 or
	// 127.0.0.1:5000/repo/name:tag). A single-segment {name} wildcard cannot
	// match those, so the three variable methods match the whole /images
	// subtree and dispatch on a recognized trailing action. Go's ServeMux
	// always prefers the exact static patterns below over {name...}.
	e.handle("POST /images/create", true, e.pullImage)
	e.handle("GET /images/json", false, e.listImages)
	e.handle("POST /images/prune", true, e.pruneImages)
	e.handle("GET /images/search", false, func(w http.ResponseWriter, r *http.Request) error {
		return fail(501, "registry search is not implemented by dink")
	})
	e.handle("POST /images/load", true, e.loadImages)
	e.handle("GET /images/get", false, e.saveImages)
	e.handle("GET /images/{name...}", false, func(w http.ResponseWriter, r *http.Request) error {
		value := r.PathValue("name")
		if name, ok := trimImageAction(value, "json"); ok {
			r.SetPathValue("name", name)
			return e.inspectImage(w, r)
		}
		if name, ok := trimImageAction(value, "history"); ok {
			r.SetPathValue("name", name)
			return e.imageHistory(w, r)
		}
		if name, ok := trimImageAction(value, "get"); ok {
			query := r.URL.Query()
			query.Set("names", name)
			r.URL.RawQuery = query.Encode()
			return e.saveImages(w, r)
		}
		return fail(404, "unsupported image endpoint /images/%s", value)
	})
	e.handle("POST /images/{name...}", true, func(w http.ResponseWriter, r *http.Request) error {
		value := r.PathValue("name")
		if name, ok := trimImageAction(value, "tag"); ok {
			r.SetPathValue("name", name)
			return e.tagImage(w, r)
		}
		if name, ok := trimImageAction(value, "push"); ok {
			r.SetPathValue("name", name)
			return e.pushImage(w, r)
		}
		return fail(404, "unsupported image endpoint /images/%s", value)
	})
	e.handle("DELETE /images/{name...}", true, e.deleteImage)
	e.handle("GET /distribution/{name...}", false, e.distributionInspect)
}

// trimImageAction removes a recognized Docker image action suffix from a
// multi-segment image reference. It returns false when the reference does not
// end in that action or when removing it would leave an empty reference.
func trimImageAction(value, action string) (string, bool) {
	suffix := "/" + action
	if !strings.HasSuffix(value, suffix) {
		return "", false
	}
	name := strings.TrimSuffix(value, suffix)
	if name == "" {
		return "", false
	}
	return name, true
}
