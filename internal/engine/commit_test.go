package engine

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	v1 "github.com/google/go-containerregistry/pkg/v1"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

type fakeCommitImporter struct {
	record ImageRecord
	opts   ImportOptions
	body   []byte
	called bool
	err    error
}

func (f *fakeCommitImporter) Pull(context.Context, string, *RegistryAuth, Platform) (ImageRecord, error) {
	return ImageRecord{}, nil
}

func (f *fakeCommitImporter) Load(context.Context, io.Reader) ([]ImageRecord, error) {
	return nil, nil
}

func (f *fakeCommitImporter) Import(_ context.Context, archive io.Reader, opts ImportOptions) (ImageRecord, error) {
	f.called = true
	f.opts = opts
	if opts.Config != nil {
		copied := *opts.Config
		f.opts.Config = &copied
	}
	body, err := io.ReadAll(archive)
	f.body = body
	if err != nil {
		return ImageRecord{}, err
	}
	if f.err != nil {
		return ImageRecord{}, f.err
	}
	return f.record, nil
}

type commitRuntime struct {
	requests []ExecRequest
	payload  []byte
	code     int
	execErr  error
}

func (r *commitRuntime) Logs(context.Context, string, types.UID, string, LogOptions) (io.ReadCloser, error) {
	return nil, nil
}
func (r *commitRuntime) Attach(context.Context, AttachRequest) error { return nil }
func (r *commitRuntime) Exec(_ context.Context, request ExecRequest) (int, error) {
	r.requests = append(r.requests, request)
	if len(r.payload) > 0 && request.Stdout != nil {
		if _, err := request.Stdout.Write(r.payload); err != nil {
			return 1, err
		}
	}
	return r.code, r.execErr
}

func runningCommitContainer(t *testing.T, engine *Engine) ContainerRecord {
	t.Helper()
	c := ContainerRecord{
		ID: "commit1234567890abcdef", Name: "commit-me", Created: time.Now().UTC(),
		ImageID:  "sha256:1111111111111111111111111111111111111111111111111111111111111111",
		ImageRef: "docker.io/library/busybox:1.37",
		Config: ContainerConfig{
			Image: "busybox:1.37", Env: []string{"USER=one", "SHARED=user"},
			Labels: map[string]string{"user": "label"}, WorkingDir: "/user",
		},
	}
	if _, err := engine.store(context.Background(), "container", c.Name, c); err != nil {
		t.Fatal(err)
	}
	pod := &core.Pod{ObjectMeta: engine.metadata("pod", c.ID)}
	pod.UID = types.UID("pod-uid-" + c.ID)
	pod.Labels[containerLabel] = shortID(c.ID)
	pod.Status.PodIP = "10.0.0.17"
	pod.Status.Phase = core.PodRunning
	pod.Status.ContainerStatuses = []core.ContainerStatus{{
		Name: workloadContainer, State: core.ContainerState{Running: &core.ContainerStateRunning{StartedAt: meta.Now()}},
	}}
	if _, err := engine.client.CoreV1().Pods(engine.namespace).Create(context.Background(), pod, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	return c
}

func commitRequest(t *testing.T, values url.Values) *http.Request {
	t.Helper()
	return httptest.NewRequest(http.MethodPost, "/commit?"+values.Encode(), nil)
}

func TestCommitStreamsRootfsAndCreatesImage(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	engine.cfg.ImageLoadMaxBytes = 1 << 20
	c := runningCommitContainer(t, engine)

	rawConfig, err := json.Marshal(object{"config": object{
		"Env": []string{"IMAGE=one", "SHARED=image"}, "Cmd": []string{"true"},
		"WorkingDir": "/image", "Labels": map[string]string{"image": "label", "user": "image"},
		"ExposedPorts": map[string]object{"8080/tcp": {}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	imageID := "sha256:2222222222222222222222222222222222222222222222222222222222222222"
	if err := engine.upsertImage(context.Background(), ImageRecord{
		ID: imageID, Ref: "docker.io/library/busybox:1.37",
		RepoTags: []string{"docker.io/library/busybox:1.37"}, Config: rawConfig,
	}); err != nil {
		t.Fatal(err)
	}
	c.ImageID = imageID
	if err := engine.updateRecord(context.Background(), mustRecord(t, engine, "container", c.Name), c); err != nil {
		t.Fatal(err)
	}

	tarPayload := strings.Repeat("tar-bytes", 32)
	runtime := &commitRuntime{payload: []byte(tarPayload)}
	engine.runtime = runtime
	importer := &fakeCommitImporter{record: ImageRecord{
		ID:       "sha256:3333333333333333333333333333333333333333333333333333333333333333",
		Ref:      "index.docker.io/library/committed:revision",
		RepoTags: []string{"index.docker.io/library/committed:revision"},
	}}
	engine.images = importer

	values := url.Values{}
	values.Set("container", "commit-me")
	values.Set("repo", "example.test/dink/committed")
	values.Set("tag", "revision")
	values.Set("comment", "a commit")
	values.Set("author", "A. Tester")
	values.Add("changes", "LABEL probe=yes")
	values.Add("changes", "ENV EXTRA=value")
	response := httptest.NewRecorder()
	if err := engine.commitContainer(response, commitRequest(t, values)); err != nil {
		t.Fatalf("commit failed: %v", err)
	}
	if response.Code != http.StatusCreated {
		t.Fatalf("commit status = %d: %s", response.Code, response.Body.String())
	}
	var result object
	if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
		t.Fatalf("decode commit response: %v", err)
	}
	if result["Id"] != importer.record.ID {
		t.Fatalf("commit Id = %v, want %s", result["Id"], importer.record.ID)
	}
	if !importer.called {
		t.Fatal("importer was not called")
	}
	if string(importer.body) != tarPayload {
		t.Fatalf("importer received %q, want the exported tar stream", importer.body)
	}
	if importer.opts.Reference != "example.test/dink/committed:revision" {
		t.Errorf("reference = %q", importer.opts.Reference)
	}
	if importer.opts.Author != "A. Tester" || importer.opts.Comment != "a commit" {
		t.Errorf("author/comment = %q/%q", importer.opts.Author, importer.opts.Comment)
	}
	if len(importer.opts.Changes) != 2 {
		t.Errorf("changes = %#v", importer.opts.Changes)
	}
	if importer.opts.Config == nil {
		t.Fatal("commit did not pass a container configuration")
	}
	if !contains(importer.opts.Config.Env, "IMAGE=one") || !contains(importer.opts.Config.Env, "SHARED=user") {
		t.Errorf("commit env = %#v, want image defaults merged with user values", importer.opts.Config.Env)
	}
	if importer.opts.Config.WorkingDir != "/user" {
		t.Errorf("commit working dir = %q", importer.opts.Config.WorkingDir)
	}
	if _, ok := importer.opts.Config.ExposedPorts["8080/tcp"]; !ok {
		t.Errorf("commit exposed ports = %#v", importer.opts.Config.ExposedPorts)
	}
	if importer.opts.Config.Labels["image"] != "label" || importer.opts.Config.Labels["user"] != "label" {
		t.Errorf("commit labels = %#v", importer.opts.Config.Labels)
	}

	if len(runtime.requests) != 1 {
		t.Fatalf("exec requests = %d, want one tar stream", len(runtime.requests))
	}
	exec := runtime.requests[0]
	if exec.Namespace != engine.namespace || exec.PodUID == "" {
		t.Errorf("commit exec lost namespace/UID: %#v", exec)
	}
	wantCommand := strings.Join(exportTarCommand(exportExcludeMembers(c)), " ")
	if strings.Join(exec.Command, " ") != wantCommand {
		t.Errorf("commit command = %v, want %s", exec.Command, wantCommand)
	}
	for _, excluded := range []string{"./proc", "./sys", "./dev", "./etc/hosts", "./etc/resolv.conf"} {
		if !contains(exec.Command, "--exclude="+excluded) {
			t.Errorf("commit command missing %s: %v", excluded, exec.Command)
		}
	}

	stored, err := engine.findImage(context.Background(), "committed:revision")
	if err != nil {
		t.Fatalf("stored commit image is not addressable: %v", err)
	}
	if stored.ID != importer.record.ID {
		t.Fatalf("stored image ID = %s", stored.ID)
	}
}

func TestCommitRejectsStoppedContainer(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	engine.images = &fakeCommitImporter{}
	c := ContainerRecord{ID: "stopped1234567890", Name: "stopped", Created: time.Now().UTC(), Config: ContainerConfig{Image: "busybox:1.37"}}
	if _, err := engine.store(context.Background(), "container", c.Name, c); err != nil {
		t.Fatal(err)
	}
	values := url.Values{}
	values.Set("container", c.Name)
	response := httptest.NewRecorder()
	err := engine.commitContainer(response, commitRequest(t, values))
	if statusOf(err) != http.StatusNotImplemented {
		t.Fatalf("stopped commit error = %v, want 501", err)
	}
	if engine.images.(*fakeCommitImporter).called {
		t.Fatal("stopped container should not be exported")
	}
}

func TestCommitWithoutRegistryBackendIsNotConfigured(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	engine.images = fakeImageBackend{}
	values := url.Values{}
	values.Set("container", "anything")
	response := httptest.NewRecorder()
	err := engine.commitContainer(response, commitRequest(t, values))
	if statusOf(err) != http.StatusNotImplemented {
		t.Fatalf("commit without registry error = %v, want 501", err)
	}
}

func TestCommitRejectsInvalidReferenceAndDigest(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	engine.images = &fakeCommitImporter{}
	runningCommitContainer(t, engine)
	for _, test := range []struct{ repo, tag string }{
		{"", "orphan"},
		{"bad reference", ""},
		{"example.test/dink/image@sha256:abc", ""},
	} {
		values := url.Values{}
		values.Set("container", "commit-me")
		if test.repo != "" {
			values.Set("repo", test.repo)
		}
		if test.tag != "" {
			values.Set("tag", test.tag)
		}
		response := httptest.NewRecorder()
		err := engine.commitContainer(response, commitRequest(t, values))
		if statusOf(err) != http.StatusBadRequest {
			t.Errorf("commit repo=%q tag=%q error = %v, want 400", test.repo, test.tag, err)
		}
	}
}

func TestMergeCommitConfigMirrorsMobyDefaults(t *testing.T) {
	user := ContainerConfig{
		Env: []string{"USER=one", "SHARED=user"}, Cmd: nil, Entrypoint: nil,
		Labels: map[string]string{"user": "label"}, Volumes: map[string]object{"/user": {}},
	}
	image := ContainerConfig{
		Env: []string{"IMAGE=one", "SHARED=image"}, Cmd: []string{"default-cmd"},
		Entrypoint: []string{"/init"}, Labels: map[string]string{"image": "label"},
		WorkingDir: "/image", StopSignal: "SIGTERM", User: "1000",
		Volumes: map[string]object{"/image": {}},
		Healthcheck: &HealthConfig{
			Test: []string{"CMD", "true"}, Interval: time.Second, Timeout: 2 * time.Second,
			StartPeriod: 3 * time.Second, StartInterval: 4 * time.Second, Retries: 5,
		},
	}
	merged := mergeCommitConfig(user, image)
	if !contains(merged.Env, "IMAGE=one") || !contains(merged.Env, "SHARED=user") {
		t.Fatalf("merged env = %#v", merged.Env)
	}
	if strings.Join(merged.Cmd, " ") != "default-cmd" || strings.Join(merged.Entrypoint, " ") != "/init" {
		t.Fatalf("merged cmd/entrypoint = %#v/%#v", merged.Cmd, merged.Entrypoint)
	}
	if merged.Labels["user"] != "label" || merged.Labels["image"] != "label" {
		t.Fatalf("merged labels = %#v", merged.Labels)
	}
	if merged.WorkingDir != "/image" || merged.User != "1000" || merged.StopSignal != "SIGTERM" {
		t.Fatalf("merged scalar defaults = %#v", merged)
	}
	if _, ok := merged.Volumes["/user"]; !ok {
		t.Fatalf("merged volumes = %#v", merged.Volumes)
	}
	if _, ok := merged.Volumes["/image"]; !ok {
		t.Fatalf("merged volumes = %#v", merged.Volumes)
	}
	if merged.Healthcheck == nil || merged.Healthcheck.Retries != 5 || merged.Healthcheck.StartInterval != 4*time.Second {
		t.Fatalf("merged healthcheck = %#v", merged.Healthcheck)
	}
}

func TestApplyContainerConfigCopiesCommittedFields(t *testing.T) {
	config := v1.ConfigFile{}
	container := ContainerConfig{
		Env: []string{"A=1"}, Cmd: []string{"run"}, Entrypoint: []string{"/init"},
		WorkingDir: "/work", User: "1000", StopSignal: "SIGTERM",
		Shell: []string{"/bin/sh", "-c"}, OnBuild: []string{"RUN true"},
		Labels: map[string]string{"key": "value"}, ExposedPorts: map[string]object{"8080/tcp": {}},
		Volumes:     map[string]object{"/data": {}},
		Healthcheck: &HealthConfig{Test: []string{"CMD", "true"}, Interval: time.Second, Retries: 2},
	}
	applyContainerConfig(&config, &container)
	if strings.Join(config.Config.Env, ",") != "A=1" || strings.Join(config.Config.Cmd, " ") != "run" {
		t.Fatalf("config env/cmd = %#v/%#v", config.Config.Env, config.Config.Cmd)
	}
	if strings.Join(config.Config.Entrypoint, " ") != "/init" || config.Config.WorkingDir != "/work" || config.Config.User != "1000" {
		t.Fatalf("config entrypoint/workdir/user = %#v/%q/%q", config.Config.Entrypoint, config.Config.WorkingDir, config.Config.User)
	}
	if config.Config.StopSignal != "SIGTERM" || len(config.Config.Shell) != 2 || len(config.Config.OnBuild) != 1 {
		t.Fatalf("config stop/shell/onbuild = %q/%#v/%#v", config.Config.StopSignal, config.Config.Shell, config.Config.OnBuild)
	}
	if config.Config.Labels["key"] != "value" || len(config.Config.ExposedPorts) != 1 || len(config.Config.Volumes) != 1 {
		t.Fatalf("config maps = %#v/%#v/%#v", config.Config.Labels, config.Config.ExposedPorts, config.Config.Volumes)
	}
	if config.Config.Healthcheck == nil || config.Config.Healthcheck.Retries != 2 || config.Config.Healthcheck.Interval != time.Second {
		t.Fatalf("config healthcheck = %#v", config.Config.Healthcheck)
	}
	container.Labels["key"] = "mutated"
	if config.Config.Labels["key"] != "value" {
		t.Fatal("applyContainerConfig retained the caller's label map")
	}
}

func TestImageInspectExposesOCIAuthor(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	for _, author := range []string{"A. Tester <a@example.test>", ""} {
		raw, err := json.Marshal(object{"author": author, "config": object{"Cmd": []string{"true"}}})
		if err != nil {
			t.Fatal(err)
		}
		record := ImageRecord{
			ID: "sha256:" + digest(author, "author-image"), Ref: "docker.io/library/author:latest",
			RepoTags: []string{"docker.io/library/author:latest"}, Created: time.Now().UTC(), Config: raw,
		}
		if err := engine.upsertImage(context.Background(), record); err != nil {
			t.Fatal(err)
		}
		request := httptest.NewRequest(http.MethodGet, "/images/author:latest/json", nil)
		request.SetPathValue("name", "author:latest")
		response := httptest.NewRecorder()
		if err := engine.inspectImage(response, request); err != nil {
			t.Fatalf("inspect image with author %q: %v", author, err)
		}
		var result object
		if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		if result["Author"] != author {
			t.Errorf("inspect Author = %v, want %q", result["Author"], author)
		}
	}
}
