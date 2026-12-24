package engine

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/google/go-containerregistry/pkg/name"
	core "k8s.io/api/core/v1"
)

// commitContainer implements POST /commit. Docker's commit is a daemon-side
// filesystem export of the container followed by image configuration changes.
// dink has no retained container filesystem, so only a running owned Pod can
// be committed: the rootfs archive is produced by tar inside the workload and
// fed directly into the configured registry-backed image importer. A stopped
// container is reported as an unsupported capability rather than pretending
// the Kubernetes node filesystem is the container.
func (e *Engine) commitContainer(w http.ResponseWriter, r *http.Request) error {
	importer, ok := e.images.(interface {
		Import(context.Context, io.Reader, ImportOptions) (ImageRecord, error)
	})
	if !ok {
		return fail(501, "docker commit is not configured; dink needs a registry push backend (--registry-push)")
	}
	containerRef := strings.TrimSpace(r.URL.Query().Get("container"))
	if containerRef == "" {
		return fail(400, "docker commit requires the container query parameter")
	}
	reference, err := commitReference(r.URL.Query().Get("repo"), r.URL.Query().Get("tag"))
	if err != nil {
		return err
	}
	platform, err := parsePlatformQuery(r.URL.Query().Get("platform"))
	if err != nil {
		return err
	}
	overrides, err := decodeCommitBody(w, r)
	if err != nil {
		return err
	}
	_, c, err := e.findContainer(r.Context(), containerRef)
	if err != nil {
		return err
	}
	pod, err := e.commitPod(r.Context(), c)
	if err != nil {
		return err
	}
	base := c.Config
	if overrides != nil {
		base = *overrides
	}
	effective := mergeCommitConfig(base, e.containerImageDefaults(r.Context(), c))
	comment := strings.TrimSpace(r.URL.Query().Get("comment"))
	author := strings.TrimSpace(r.URL.Query().Get("author"))

	command := exportTarCommand(exportExcludeMembers(c))
	reader, result, _ := e.startArchiveTar(r.Context(), pod, c, command)
	limit := e.cfg.ImageLoadMaxBytes
	if limit <= 0 {
		limit = 4 << 30
	}
	bounded := http.MaxBytesReader(w, reader, limit)
	image, importErr := importer.Import(r.Context(), bounded, ImportOptions{
		Reference: reference,
		Changes:   r.URL.Query()["changes"],
		Platform:  platform,
		Comment:   comment,
		Config:    &effective,
		Author:    author,
	})
	_ = reader.Close()
	execResult := <-result
	if importErr != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(importErr, &tooLarge) {
			return fail(413, "committed container filesystem exceeds the configured %d byte image limit", limit)
		}
		if execResult.err != nil {
			return execResult.err
		}
		if execResult.code != 0 {
			return archiveReadFailure(execResult.code, execResult.stderr)
		}
		return importErr
	}
	if execResult.err != nil {
		return execResult.err
	}
	if execResult.code != 0 {
		return archiveReadFailure(execResult.code, execResult.stderr)
	}
	if e.cfg.RegistryRuntimeSecret != "" {
		image.PullSecret = e.cfg.RegistryRuntimeSecret
	}
	if err := e.upsertImage(r.Context(), image); err != nil {
		return err
	}
	e.emit("container", "commit", c.ID, map[string]string{
		"imageID": image.ID, "imageRef": image.Ref, "comment": comment,
	})
	jsonResponse(w, http.StatusCreated, object{"Id": image.ID})
	return nil
}

// commitPod mirrors runningPod but distinguishes the unsupported stopped /
// deleted-filesystem case from a genuine Kubernetes identity conflict.
func (e *Engine) commitPod(ctx context.Context, c ContainerRecord) (*core.Pod, error) {
	pod, err := e.podFor(ctx, c)
	if err != nil {
		return nil, err
	}
	if pod == nil {
		return nil, fail(501, "committing container %s is not supported because its Kubernetes pod filesystem is not retained", c.Name)
	}
	if pod.UID == "" {
		return nil, fail(409, "container %s has no stable Kubernetes UID", c.Name)
	}
	if !e.stateFor(ctx, c, pod).Running {
		return nil, fail(501, "committing a stopped container is not supported because dink does not retain container filesystems")
	}
	return pod, nil
}

// decodeCommitBody accepts the optional containerConfig body. Moby ignores an
// empty body; a present body replaces the stored container configuration and is
// then filled from image defaults and the stored config.
func decodeCommitBody(w http.ResponseWriter, r *http.Request) (*ContainerConfig, error) {
	if r.Body == nil {
		return nil, nil
	}
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8<<20))
	var cfg ContainerConfig
	if err := decoder.Decode(&cfg); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, nil
		}
		return nil, fail(400, "invalid commit container configuration: %v", err)
	}
	return &cfg, nil
}

// commitReference reproduces RepoTagReference: an empty repo creates an
// untagged image, a missing tag means latest, and digest targets are rejected.
func commitReference(repo, tag string) (string, error) {
	repo = strings.TrimSpace(repo)
	tag = strings.TrimSpace(tag)
	if repo == "" {
		if tag != "" {
			return "", fail(400, "a commit tag requires a repository")
		}
		return "", nil
	}
	if strings.Contains(repo, "@") {
		return "", fail(400, "cannot commit to a digest reference")
	}
	lastSlash := strings.LastIndex(repo, "/")
	lastColon := strings.LastIndex(repo, ":")
	if tag != "" {
		if lastColon > lastSlash {
			repo = repo[:lastColon]
		}
		repo += ":" + tag
	}
	if _, err := name.NewTag(repo); err != nil {
		return "", fail(400, "invalid commit repository %q", repo)
	}
	return repo, nil
}

// containerImageDefaults reads the image configuration recorded for a
// container so commit can apply the same defaults Moby merges into
// container.Config at create time.
func (e *Engine) containerImageDefaults(ctx context.Context, c ContainerRecord) ContainerConfig {
	if strings.TrimSpace(c.ImageID) == "" {
		return ContainerConfig{}
	}
	image, err := e.findImage(ctx, c.ImageID)
	if err != nil || len(image.Config) == 0 {
		return ContainerConfig{}
	}
	var envelope struct {
		Config ContainerConfig `json:"config"`
	}
	if err := json.Unmarshal(image.Config, &envelope); err != nil {
		return ContainerConfig{}
	}
	return envelope.Config
}

// mergeCommitConfig mirrors Moby's daemon merge of a container configuration
// with the image defaults. Runtime-only fields are intentionally not copied;
// applyContainerConfig in the import pipeline owns the image shape.
func mergeCommitConfig(user, image ContainerConfig) ContainerConfig {
	if user.User == "" {
		user.User = image.User
	}
	if len(user.ExposedPorts) == 0 {
		user.ExposedPorts = copyPortSet(image.ExposedPorts)
	} else if len(image.ExposedPorts) != 0 {
		user.ExposedPorts = copyPortSet(user.ExposedPorts)
		for port, value := range image.ExposedPorts {
			if _, ok := user.ExposedPorts[port]; !ok {
				user.ExposedPorts[port] = value
			}
		}
	}
	if len(user.Env) == 0 {
		user.Env = append([]string{}, image.Env...)
	} else if len(image.Env) != 0 {
		user.Env = append([]string{}, user.Env...)
		for _, imageEnv := range image.Env {
			key, _, _ := strings.Cut(imageEnv, "=")
			found := false
			for _, userEnv := range user.Env {
				userKey, _, _ := strings.Cut(userEnv, "=")
				if key == userKey {
					found = true
					break
				}
			}
			if !found {
				user.Env = append(user.Env, imageEnv)
			}
		}
	}
	if user.Labels == nil {
		user.Labels = map[string]string{}
	} else {
		copied := make(map[string]string, len(user.Labels)+len(image.Labels))
		for key, value := range user.Labels {
			copied[key] = value
		}
		user.Labels = copied
	}
	for key, value := range image.Labels {
		if _, ok := user.Labels[key]; !ok {
			user.Labels[key] = value
		}
	}
	if len(user.Entrypoint) == 0 {
		if len(user.Cmd) == 0 {
			user.Cmd = append([]string{}, image.Cmd...)
		}
		if user.Entrypoint == nil {
			user.Entrypoint = append([]string{}, image.Entrypoint...)
		}
	}
	user.Healthcheck = mergeHealthcheck(user.Healthcheck, image.Healthcheck)
	if user.WorkingDir == "" {
		user.WorkingDir = image.WorkingDir
	}
	if len(user.Volumes) == 0 {
		user.Volumes = copyPortSet(image.Volumes)
	} else if len(image.Volumes) != 0 {
		user.Volumes = copyPortSet(user.Volumes)
		for path, value := range image.Volumes {
			user.Volumes[path] = value
		}
	}
	if user.StopSignal == "" {
		user.StopSignal = image.StopSignal
	}
	return user
}

func copyPortSet(source map[string]object) map[string]object {
	if len(source) == 0 {
		return nil
	}
	copied := make(map[string]object, len(source))
	for key, value := range source {
		copied[key] = value
	}
	return copied
}

func mergeHealthcheck(user, image *HealthConfig) *HealthConfig {
	if image == nil {
		return user
	}
	if user == nil {
		copied := *image
		copied.Test = append([]string{}, image.Test...)
		return &copied
	}
	copied := *user
	copied.Test = append([]string{}, user.Test...)
	if len(copied.Test) == 0 {
		copied.Test = append([]string{}, image.Test...)
	}
	if copied.Interval == 0 {
		copied.Interval = image.Interval
	}
	if copied.Timeout == 0 {
		copied.Timeout = image.Timeout
	}
	if copied.StartPeriod == 0 {
		copied.StartPeriod = image.StartPeriod
	}
	if copied.StartInterval == 0 {
		copied.StartInterval = image.StartInterval
	}
	if copied.Retries == 0 {
		copied.Retries = image.Retries
	}
	return &copied
}
