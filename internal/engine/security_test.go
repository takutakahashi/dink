package engine

import (
	"context"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	restclient "k8s.io/client-go/rest"
)

func TestPlainCLIContainerConfigIsAccepted(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	off := false
	cfg := ContainerConfig{
		Image: "busybox:1.37",
		Cmd:   []string{"true"},
		HostConfig: HostConfig{
			OomKillDisable: &off,
			RestartPolicy:  RestartPolicy{Name: "no"},
		},
	}
	if err := engine.validateContainerConfig(context.Background(), &cfg); err != nil {
		t.Fatalf("plain docker CLI create config was rejected: %v", err)
	}
	on := true
	cfg.HostConfig.OomKillDisable = &on
	if err := engine.validateContainerConfig(context.Background(), &cfg); err == nil {
		t.Fatal("OomKillDisable=true should still be rejected")
	}
}

// Buildx's docker driver probes POST /grpc before selecting it. A required
// 501 makes Buildx choose the client-side docker-container driver instead, so
// dink cannot prevent that attempt from the transport response alone. It can
// and must fail closed when that driver asks dink to create its privileged
// builder container: no container record, Pod, or scheduler object may exist.
func TestBuildxFallbackPrivilegedBuilderCreateRejected(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	create := func(name string) error {
		body := `{
			"Image": "moby/buildkit:buildx-stable-1",
			"Cmd": ["buildkitd"],
			"HostConfig": {"Privileged": true}
		}`
		request := httptest.NewRequest(http.MethodPost, "/containers/create?name="+name, strings.NewReader(body))
		return engine.createContainer(httptest.NewRecorder(), request)
	}
	// The real docker-container fallback names its builder
	// buildx_buildkit_<name>0. The underscore is not a DNS-1123 label, so dink
	// rejects that exact request up front; it must still be an explicit 400
	// with no record and no Pod.
	if err := create("buildx_buildkit_default0"); err == nil || statusOf(err) != http.StatusBadRequest {
		t.Fatalf("Buildx fallback create error = %v, want an explicit 400 rejection", err)
	}
	// A DNS-labelled privileged create must be rejected for privilege itself,
	// proving the guard does not rely on the fallback name being invalid.
	err := create("buildx-buildkit-fallback0")
	if err == nil || statusOf(err) != http.StatusBadRequest || !strings.Contains(err.Error(), "privileged containers are not supported") {
		t.Fatalf("privileged create error = %v, want an explicit 400 privileged-container rejection", err)
	}
	records, listErr := engine.records(context.Background(), "container")
	if listErr != nil {
		t.Fatal(listErr)
	}
	if len(records) != 0 {
		t.Fatalf("rejected fallback left container records: %#v", records)
	}
}

func TestPodSpecSearchesOnlyDinkDomain(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	record := ContainerRecord{
		ID: "cid-dns-search", Name: "dns-search", Created: time.Now().UTC(),
		ImageRef: "docker.io/library/busybox:1.37", Command: []string{"true"},
		Config:     ContainerConfig{Image: "busybox:1.37"},
		DNSAddress: "10.53.0.10",
	}
	pod, err := engine.podSpec(context.Background(), record, false)
	if err != nil {
		t.Fatal(err)
	}
	if pod.Spec.DNSConfig == nil {
		t.Fatal("pod has no DNS config")
	}
	if len(pod.Spec.DNSConfig.Searches) != 1 || pod.Spec.DNSConfig.Searches[0] != engine.cfg.DNSDomain {
		t.Fatalf("pod DNS search list must contain only %q, got %v", engine.cfg.DNSDomain, pod.Spec.DNSConfig.Searches)
	}
}

func TestExecEnvValidationDoesNotLeakValues(t *testing.T) {
	_, err := shellWrappedCommand(ExecRequest{
		Command: []string{"env"},
		Env:     []string{"BAD-NAME=super-secret-value"},
	})
	if err == nil {
		t.Fatal("invalid POSIX environment name was accepted")
	}
	if strings.Contains(err.Error(), "super-secret-value") {
		t.Fatalf("exec error leaked an environment value: %v", err)
	}
	if _, err := shellWrappedCommand(ExecRequest{
		Command: []string{"echo", "hello world"},
		Env:     []string{"GOOD_NAME=value with 'quotes'"},
	}); err != nil {
		t.Fatalf("valid environment was rejected: %v", err)
	}
}

func TestRegistryAuthEmptyObjectIsAnonymous(t *testing.T) {
	for name, header := range map[string]string{
		"empty":     "",
		"null":      "null",
		"empty-obj": base64.StdEncoding.EncodeToString([]byte("{}")),
	} {
		t.Run(name, func(t *testing.T) {
			auth, err := registryAuthFromHeader(header)
			if err != nil {
				t.Fatal(err)
			}
			if auth != nil {
				t.Fatalf("anonymous auth should be nil, got %#v", auth)
			}
		})
	}
	auth, err := registryAuthFromHeader(base64.StdEncoding.EncodeToString([]byte(`{"username":"u","password":"p"}`)))
	if err != nil || auth == nil || auth.Username != "u" {
		t.Fatalf("real auth was not parsed: %#v %v", auth, err)
	}
}

func TestNormalizeImageReferenceHandlesRegistryPorts(t *testing.T) {
	cases := map[string]string{
		"busybox":                         "docker.io/library/busybox:latest",
		"busybox:1.37":                    "docker.io/library/busybox:1.37",
		"myorg/image":                     "docker.io/myorg/image:latest",
		"localhost:5000/team/image":       "localhost:5000/team/image:latest",
		"registry.example.com:5000/x:tag": "registry.example.com:5000/x:tag",
		"localhost/image":                 "localhost/image:latest",
		"gcr.io/project/image":            "gcr.io/project/image:latest",
	}
	for input, expected := range cases {
		if actual := normalizeImageReference(input); actual != expected {
			t.Errorf("normalizeImageReference(%q) = %q, want %q", input, actual, expected)
		}
	}
}

func TestOwnershipIsPerDinkInstance(t *testing.T) {
	first, client, _ := newTestEngine(t, nil)
	second, _, _ := newTestEngine(t, func(cfg *Config) { cfg.Scope = "scope-b" })
	first.testContainer(t, "container-owned", "owned", nil, "")
	records, err := second.records(context.Background(), "container")
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 0 {
		t.Fatalf("second dink instance observed another instance's records: %#v", records)
	}
	foreign, err := client.CoreV1().ConfigMaps("test-ns").Get(context.Background(), first.metadata("container", "owned").Name, meta.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if second.owns(foreign, "container") {
		t.Fatal("ownership predicate accepted an object from another dink instance")
	}
}

func TestStreamingRequiresPodUIDAndScope(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	runtime, err := NewKubeRuntime(client, "test-ns", &restclient.Config{}, engine.root.UID, digest(engine.scope)[:16])
	if err != nil {
		t.Fatal(err)
	}
	object := engine.metadata("pod", "container-stream")
	object.Labels[containerLabel] = "stream"
	pod := &core.Pod{ObjectMeta: object}
	created, err := client.CoreV1().Pods("test-ns").Create(context.Background(), pod, meta.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.CoreV1().Pods("test-ns").Update(context.Background(), created, meta.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	created.UID = types.UID("pod-uid")
	if _, err := client.CoreV1().Pods("test-ns").Update(context.Background(), created, meta.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := runtime.ownedPod(context.Background(), created.Name, ""); err == nil {
		t.Fatal("streaming accepted an empty expected pod UID")
	}
	if _, err := runtime.ownedPod(context.Background(), created.Name, types.UID("different")); err == nil {
		t.Fatal("streaming accepted a mismatched pod UID")
	}
	other, err := NewKubeRuntime(client, "test-ns", &restclient.Config{}, engine.root.UID, digest("other-scope")[:16])
	if err != nil {
		t.Fatal(err)
	}
	if _, err := other.ownedPod(context.Background(), created.Name, types.UID("pod-uid")); err == nil {
		t.Fatal("streaming accepted a pod owned by another dink scope")
	}
}

func TestPodSpecSearchesOnlyConfiguredDNSDomain(t *testing.T) {
	engine, _, _ := newTestEngine(t, func(cfg *Config) {
		cfg.DNSDomain = "proof.dink.test"
		cfg.ClusterDomain = "isolated.cluster.test"
	})
	record := ContainerRecord{
		ID: "cid-custom-dns-search", Name: "custom-dns-search", Created: time.Now().UTC(),
		ImageRef: "docker.io/library/busybox:1.37", Command: []string{"true"},
		Config:     ContainerConfig{Image: "busybox:1.37"},
		DNSAddress: "10.53.0.10",
	}
	pod, err := engine.podSpec(context.Background(), record, false)
	if err != nil {
		t.Fatal(err)
	}
	if pod.Spec.DNSConfig == nil {
		t.Fatal("pod has no DNS config")
	}
	if len(pod.Spec.DNSConfig.Searches) != 1 || pod.Spec.DNSConfig.Searches[0] != "proof.dink.test" {
		t.Fatalf("pod DNS search list must contain only proof.dink.test, got %v", pod.Spec.DNSConfig.Searches)
	}
	if contains(pod.Spec.DNSConfig.Searches, "isolated.cluster.test") {
		t.Fatalf("pod DNS search list leaked the configured cluster domain: %v", pod.Spec.DNSConfig.Searches)
	}
}
