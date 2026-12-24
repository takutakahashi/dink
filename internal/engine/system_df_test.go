package engine

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type diskUsageObject struct {
	ActiveCount int64            `json:"ActiveCount"`
	TotalCount  int64            `json:"TotalCount"`
	Reclaimable int64            `json:"Reclaimable"`
	TotalSize   int64            `json:"TotalSize"`
	Items       []map[string]any `json:"Items"`
}

type diskUsageResponse struct {
	ImageUsage      *diskUsageObject `json:"ImageUsage"`
	ContainerUsage  *diskUsageObject `json:"ContainerUsage"`
	VolumeUsage     *diskUsageObject `json:"VolumeUsage"`
	BuildCacheUsage *diskUsageObject `json:"BuildCacheUsage"`
}

func seedDiskUsage(t *testing.T, engine *Engine) (ImageRecord, ContainerRecord, VolumeRecord) {
	t.Helper()
	ctx := context.Background()
	image := ImageRecord{
		ID: "sha256:abc", Ref: "docker.io/library/app:latest", RepoTags: []string{"docker.io/library/app:latest"},
		Size: 12345, Architecture: "amd64", OS: "linux", Created: time.Now().UTC(),
	}
	if _, err := engine.store(ctx, "image", engine.imageStorageKey(image), image); err != nil {
		t.Fatal(err)
	}
	container := ContainerRecord{
		ID: "container-1", Name: "app", ImageID: image.ID, Created: time.Now().UTC(),
		Config: ContainerConfig{Image: "app:latest", HostConfig: HostConfig{Binds: []string{"data:/data"}}},
	}
	if _, err := engine.store(ctx, "container", container.Name, container); err != nil {
		t.Fatal(err)
	}
	pod := &core.Pod{ObjectMeta: engine.metadata("pod", container.ID)}
	pod.Labels[containerLabel] = shortID(container.ID)
	pod.Status.PodIP = "10.0.0.5"
	pod.Status.Phase = core.PodRunning
	pod.Status.ContainerStatuses = []core.ContainerStatus{{
		Name: container.kubeContainer(), State: core.ContainerState{Running: &core.ContainerStateRunning{}},
	}}
	if _, err := engine.client.CoreV1().Pods(engine.namespace).Create(ctx, pod, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	volume := VolumeRecord{Name: "data", CreatedAt: time.Now().UTC(), Driver: "kubernetes", Mountpoint: "/var/lib/dink/volumes/data"}
	if _, err := engine.store(ctx, "volume", volume.Name, volume); err != nil {
		t.Fatal(err)
	}
	return image, container, volume
}

func queryDiskUsage(t *testing.T, engine *Engine, target string) diskUsageResponse {
	t.Helper()
	response := httptest.NewRecorder()
	if err := engine.systemDF(response, httptest.NewRequest(http.MethodGet, target, nil)); err != nil {
		t.Fatal(err)
	}
	var body diskUsageResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("invalid disk usage response: %v (%s)", err, response.Body.String())
	}
	return body
}

func TestSystemDFReportsV153UsageShape(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	image, container, volume := seedDiskUsage(t, engine)

	body := queryDiskUsage(t, engine, "/system/df")
	if body.ImageUsage == nil || body.ContainerUsage == nil || body.VolumeUsage == nil || body.BuildCacheUsage == nil {
		t.Fatalf("default response must include all usage objects: %#v", body)
	}
	if body.ImageUsage.TotalCount != 1 || body.ImageUsage.ActiveCount != 1 {
		t.Fatalf("ImageUsage = %#v, want one active image", body.ImageUsage)
	}
	if body.ContainerUsage.TotalCount != 1 || body.ContainerUsage.ActiveCount != 1 {
		t.Fatalf("ContainerUsage = %#v, want one active container", body.ContainerUsage)
	}
	if body.VolumeUsage.TotalCount != 1 || body.VolumeUsage.ActiveCount != 1 || body.VolumeUsage.Items != nil {
		t.Fatalf("VolumeUsage = %#v, want one active volume and no items without verbose", body.VolumeUsage)
	}
	if body.ImageUsage.Items != nil || body.ContainerUsage.Items != nil {
		t.Fatalf("items must be omitted without verbose: image=%#v container=%#v", body.ImageUsage.Items, body.ContainerUsage.Items)
	}
	if body.ImageUsage.TotalSize != 0 || body.ContainerUsage.TotalSize != 0 || body.VolumeUsage.TotalSize != 0 {
		t.Fatalf("local sizes must be zero: %#v", body)
	}
	_ = image
	_ = container
	_ = volume
}

func TestSystemDFHonorsTypeAndVerbose(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	image, container, _ := seedDiskUsage(t, engine)

	body := queryDiskUsage(t, engine, "/system/df?type=image&verbose=1")
	if body.ImageUsage == nil {
		t.Fatal("verbose image query omitted ImageUsage")
	}
	if body.ContainerUsage != nil || body.VolumeUsage != nil || body.BuildCacheUsage != nil {
		t.Fatalf("type=image must not return other usage objects: %#v", body)
	}
	if len(body.ImageUsage.Items) != 1 || body.ImageUsage.Items[0]["Id"] != image.ID {
		t.Fatalf("verbose items = %#v, want the owned image", body.ImageUsage.Items)
	}

	body = queryDiskUsage(t, engine, "/system/df?type=container&type=volume&verbose=true")
	if body.ImageUsage != nil || body.BuildCacheUsage != nil {
		t.Fatalf("multi-type query returned unexpected objects: %#v", body)
	}
	if body.ContainerUsage == nil || body.VolumeUsage == nil {
		t.Fatalf("multi-type query omitted requested objects: %#v", body)
	}
	if len(body.ContainerUsage.Items) != 1 || body.ContainerUsage.Items[0]["Id"] != container.ID {
		t.Fatalf("container items = %#v, want the owned container", body.ContainerUsage.Items)
	}

	body = queryDiskUsage(t, engine, "/system/df?type=build-cache")
	if body.BuildCacheUsage == nil || body.BuildCacheUsage.TotalCount != 0 || body.ImageUsage != nil {
		t.Fatalf("build-cache query = %#v, want only an empty BuildCacheUsage", body)
	}

	// The generated Engine API docs spell the repeatable parameter "type[]".
	body = queryDiskUsage(t, engine, "/system/df?type[]=image&type[]=volume&verbose=true")
	if body.ContainerUsage != nil || body.BuildCacheUsage != nil {
		t.Fatalf("type[] query returned unexpected objects: %#v", body)
	}
	if body.ImageUsage == nil || body.VolumeUsage == nil {
		t.Fatalf("type[] query omitted requested objects: %#v", body)
	}

	err := engine.systemDF(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/system/df?type=bogus", nil))
	if err == nil || statusOf(err) != http.StatusBadRequest {
		t.Fatalf("unknown type error = %v, want 400", err)
	}
	err = engine.systemDF(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/system/df?type[]=bogus", nil))
	if err == nil || statusOf(err) != http.StatusBadRequest {
		t.Fatalf("unknown type[] error = %v, want 400", err)
	}
}
