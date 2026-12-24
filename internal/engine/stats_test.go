package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
)

type fakeMetricsSource struct {
	mu        sync.Mutex
	samples   []ContainerMetricSample
	errs      []error
	err       error
	container string
	calls     int
}

func (f *fakeMetricsSource) ContainerMetrics(_ context.Context, _, _, container string) (ContainerMetricSample, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.container = container
	if index := f.calls - 1; index < len(f.errs) {
		if err := f.errs[index]; err != nil {
			return ContainerMetricSample{}, err
		}
	}
	if f.err != nil {
		return ContainerMetricSample{}, f.err
	}
	if len(f.samples) == 0 {
		return ContainerMetricSample{}, errors.New("no metric samples configured")
	}
	index := f.calls - 1
	if index >= len(f.samples) {
		index = len(f.samples) - 1
	}
	return f.samples[index], nil
}

func (f *fakeMetricsSource) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func statsTestEngine(t *testing.T) (*Engine, *core.Pod) {
	t.Helper()
	engine, client, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "container-stats", "stats-app", nil, "")
	pod := &core.Pod{ObjectMeta: engine.metadata("pod", container.ID)}
	pod.UID = types.UID("stats-pod-uid")
	pod.Labels[containerLabel] = shortID(container.ID)
	pod.Spec.Containers = []core.Container{{
		Name: workloadContainer,
		Resources: core.ResourceRequirements{Limits: core.ResourceList{
			core.ResourceMemory: resource.MustParse("64Mi"),
		}},
	}}
	pod.Status.Phase = core.PodRunning
	pod.Status.ContainerStatuses = []core.ContainerStatus{{
		Name: workloadContainer,
		State: core.ContainerState{Running: &core.ContainerStateRunning{
			StartedAt: meta.NewTime(time.Now().Add(-10 * time.Second)),
		}},
	}}
	if _, err := client.CoreV1().Pods(engine.namespace).Create(context.Background(), pod, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	return engine, pod
}

func TestContainerStatsRequiresMetricsSource(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	engine.routes()
	server := httptest.NewServer(engine)
	defer server.Close()
	response, err := http.Get(server.URL + "/containers/stats-app/stats?stream=0")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusNotImplemented {
		t.Fatalf("expected 501 without a metrics source, got %d", response.StatusCode)
	}
	var body object
	if err := json.NewDecoder(response.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if message, _ := body["message"].(string); !strings.Contains(message, "--metrics-source=kubernetes") {
		t.Fatalf("501 response must name the prerequisite, got %q", message)
	}
}

func TestContainerStatsSingleSample(t *testing.T) {
	engine, _ := statsTestEngine(t)
	engine.metrics = &fakeMetricsSource{samples: []ContainerMetricSample{{
		CPUUsageNanoCores: 500_000_000,
		MemoryUsageBytes:  32 << 20,
	}}}
	engine.routes()
	server := httptest.NewServer(engine)
	defer server.Close()
	response, err := http.Get(server.URL + "/containers/stats-app/stats?stream=0")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", response.StatusCode)
	}
	if got := response.Header.Get("Content-Type"); !strings.HasPrefix(got, "application/json") {
		t.Fatalf("unexpected content type %q", got)
	}
	var stats struct {
		ID     string `json:"id"`
		Name   string `json:"name"`
		Read   string `json:"read"`
		Memory struct {
			Usage uint64 `json:"usage"`
			Limit uint64 `json:"limit"`
		} `json:"memory_stats"`
		CPU struct {
			CPUUsage struct {
				TotalUsage uint64 `json:"total_usage"`
			} `json:"cpu_usage"`
			OnlineCPUs uint32 `json:"online_cpus"`
		} `json:"cpu_stats"`
		PreCPU struct {
			CPUUsage struct {
				TotalUsage uint64 `json:"total_usage"`
			} `json:"cpu_usage"`
		} `json:"precpu_stats"`
	}
	if err := json.NewDecoder(response.Body).Decode(&stats); err != nil {
		t.Fatal(err)
	}
	if stats.ID != "container-stats" || stats.Name != "/stats-app" {
		t.Fatalf("unexpected identity: %#v", stats)
	}
	if stats.Memory.Usage != 32<<20 || stats.Memory.Limit != 64<<20 {
		t.Fatalf("unexpected memory stats: %#v", stats.Memory)
	}
	if stats.CPU.CPUUsage.TotalUsage == 0 {
		t.Fatalf("expected derived cumulative CPU usage, got %#v", stats.CPU)
	}
	if stats.CPU.OnlineCPUs != 1 {
		t.Fatalf("expected single-CPU normalization, got %#v", stats.CPU)
	}
	if stats.PreCPU.CPUUsage.TotalUsage != 0 {
		t.Fatalf("first sample must carry a zero precpu, got %#v", stats.PreCPU)
	}
	if _, err := time.Parse(time.RFC3339Nano, stats.Read); err != nil {
		t.Fatalf("read timestamp is not RFC3339: %v", err)
	}
}

func TestContainerStatsStreamsPrecpuContinuity(t *testing.T) {
	engine, _ := statsTestEngine(t)
	source := &fakeMetricsSource{samples: []ContainerMetricSample{
		{CPUUsageNanoCores: 500_000_000, MemoryUsageBytes: 16 << 20},
		{CPUUsageNanoCores: 900_000_000, MemoryUsageBytes: 24 << 20},
	}}
	engine.metrics = source
	engine.statsInterval = 10 * time.Millisecond
	engine.routes()
	server := httptest.NewServer(engine)
	defer server.Close()
	response, err := http.Get(server.URL + "/containers/stats-app/stats?stream=1")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	decoder := json.NewDecoder(response.Body)
	var first, second struct {
		CPU struct {
			CPUUsage struct {
				TotalUsage uint64 `json:"total_usage"`
			} `json:"cpu_usage"`
		} `json:"cpu_stats"`
		PreCPU struct {
			CPUUsage struct {
				TotalUsage uint64 `json:"total_usage"`
			} `json:"cpu_usage"`
		} `json:"precpu_stats"`
	}
	if err := decoder.Decode(&first); err != nil {
		t.Fatal(err)
	}
	if err := decoder.Decode(&second); err != nil {
		t.Fatal(err)
	}
	if source.callCount() < 2 {
		t.Fatalf("expected at least two metric samples, got %d", source.callCount())
	}
	if first.PreCPU.CPUUsage.TotalUsage != 0 {
		t.Fatalf("first sample must carry a zero precpu, got %d", first.PreCPU.CPUUsage.TotalUsage)
	}
	if second.PreCPU.CPUUsage.TotalUsage != first.CPU.CPUUsage.TotalUsage {
		t.Fatalf("second precpu %d did not continue from first cpu %d", second.PreCPU.CPUUsage.TotalUsage, first.CPU.CPUUsage.TotalUsage)
	}
	if second.CPU.CPUUsage.TotalUsage <= first.CPU.CPUUsage.TotalUsage {
		t.Fatalf("cumulative CPU did not advance: %d -> %d", first.CPU.CPUUsage.TotalUsage, second.CPU.CPUUsage.TotalUsage)
	}
}

func TestContainerStatsStoppedContainerIsConflict(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	engine.testContainer(t, "container-stopped", "stopped-app", nil, "")
	engine.metrics = &fakeMetricsSource{samples: []ContainerMetricSample{{}}}
	engine.routes()
	server := httptest.NewServer(engine)
	defer server.Close()
	response, err := http.Get(server.URL + "/containers/stopped-app/stats?stream=0")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409 for a stopped container, got %d", response.StatusCode)
	}
}

func TestContainerStatsUnavailableSourceIsServiceUnavailable(t *testing.T) {
	engine, _ := statsTestEngine(t)
	engine.metrics = &fakeMetricsSource{err: errors.New("metrics API is not installed")}
	engine.routes()
	server := httptest.NewServer(engine)
	defer server.Close()
	response, err := http.Get(server.URL + "/containers/stats-app/stats?stream=0")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when metrics are unavailable, got %d", response.StatusCode)
	}
}

func TestKubernetesMetricsSourceReadsPodMetrics(t *testing.T) {
	var path, accept string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path = r.URL.Path
		accept = r.Header.Get("Accept")
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{
			"kind":"PodMetrics","apiVersion":"metrics.k8s.io/v1beta1",
			"metadata":{"name":"pod-1","namespace":"test-ns"},
			"timestamp":"2026-01-01T00:00:00Z","window":"30s",
			"containers":[
				{"name":"sidecar","usage":{"cpu":"1","memory":"1Mi"}},
				{"name":"workload","usage":{"cpu":"123456789n","memory":"2048Ki"}}
			]}`)
	}))
	defer server.Close()
	source, err := newKubernetesMetricsSource(&rest.Config{Host: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	sample, err := source.ContainerMetrics(context.Background(), "test-ns", "pod-1", "workload")
	if err != nil {
		t.Fatal(err)
	}
	if path != "/apis/metrics.k8s.io/v1beta1/namespaces/test-ns/pods/pod-1" {
		t.Fatalf("unexpected metrics request path %q", path)
	}
	if !strings.Contains(accept, "application/json") {
		t.Fatalf("unexpected Accept header %q", accept)
	}
	if sample.CPUUsageNanoCores != 123456789 {
		t.Fatalf("unexpected CPU usage %d", sample.CPUUsageNanoCores)
	}
	if sample.MemoryUsageBytes != 2048*1024 {
		t.Fatalf("unexpected memory usage %d", sample.MemoryUsageBytes)
	}
	if !sample.Timestamp.Equal(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("unexpected metrics timestamp %s", sample.Timestamp)
	}
}

func TestKubernetesMetricsSourceRequiresTheContainer(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, `{"timestamp":"2026-01-01T00:00:00Z","containers":[{"name":"other","usage":{"cpu":"1m","memory":"1Mi"}}]}`)
	}))
	defer server.Close()
	source, err := newKubernetesMetricsSource(&rest.Config{Host: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	_, err = source.ContainerMetrics(context.Background(), "test-ns", "pod-1", "workload")
	if err == nil {
		t.Fatal("metrics without the requested container must be rejected")
	}
	if !isTransientMetricsError(err) {
		t.Fatalf("missing container metrics error = %v, want a transient error", err)
	}
}

func TestMetricsSourceConfigValidation(t *testing.T) {
	client := fake.NewSimpleClientset()
	root := &core.ConfigMap{ObjectMeta: meta.ObjectMeta{
		Name:        generatedName("instance", "scope"),
		UID:         types.UID("root-scope"),
		Labels:      map[string]string{baseLabel: "true", kindLabel: "instance", scopeHashLabel: digest("scope")[:16]},
		Annotations: map[string]string{"dink.io/scope": "scope"},
	}}
	if _, err := client.CoreV1().ConfigMaps("ns").Create(context.Background(), root, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := New(context.Background(), Config{Namespace: "ns", Scope: "scope", MetricsSource: "prometheus"}, Dependencies{Client: client}); err == nil || !strings.Contains(err.Error(), "unsupported metrics source") {
		t.Fatalf("expected unsupported metrics source rejection, got %v", err)
	}
	if _, err := New(context.Background(), Config{Namespace: "ns", Scope: "scope", MetricsSource: "kubernetes"}, Dependencies{Client: client}); err == nil || !strings.Contains(err.Error(), "REST config") {
		t.Fatalf("expected missing REST config rejection, got %v", err)
	}
	source := &fakeMetricsSource{}
	engine, err := New(context.Background(), Config{Namespace: "ns", Scope: "scope", MetricsSource: "kubernetes"}, Dependencies{Client: client, Metrics: source, Runtime: fakeRuntime{}, Ports: fakePorts{}})
	if err != nil {
		t.Fatal(err)
	}
	if engine.metrics != source {
		t.Fatal("injected metrics source was not adopted")
	}
}

func TestDockerStatsCPUCounterStaysMonotonicWhenRateFalls(t *testing.T) {
	engine, _ := statsTestEngine(t)
	start := time.Now().Add(-10 * time.Second).UTC()
	first := ContainerMetricSample{
		Timestamp: start.Add(10 * time.Second), CPUUsageNanoCores: 1_000_000_000, MemoryUsageBytes: 1 << 20,
	}
	second := ContainerMetricSample{
		Timestamp: start.Add(11 * time.Second), CPUUsageNanoCores: 100_000_000, MemoryUsageBytes: 1 << 20,
	}
	record := ContainerRecord{ID: "container-stats", Name: "stats-app", StartGeneration: 1}
	one := engine.dockerStats(record, first, start, 0, "stats-monotonic")["cpu_stats"].(statsCPU)
	two := engine.dockerStats(record, second, start, 0, "stats-monotonic")["cpu_stats"].(statsCPU)
	if two.CPUUsage.TotalUsage < one.CPUUsage.TotalUsage {
		t.Fatalf("total_usage regressed when the rate fell: %d -> %d", one.CPUUsage.TotalUsage, two.CPUUsage.TotalUsage)
	}
	cpuDelta := two.CPUUsage.TotalUsage - one.CPUUsage.TotalUsage
	systemDelta := two.SystemCPUUsage - one.SystemCPUUsage
	if systemDelta == 0 {
		t.Fatal("synthetic system counter did not advance across samples")
	}
	if ratio := float64(cpuDelta) / float64(systemDelta); ratio < 0.09 || ratio > 0.11 {
		t.Fatalf("expected the interval to reflect 10%% of one core, got %.4f", ratio)
	}
}

func TestContainerStatsStreamEndsWhenPodUIDChanges(t *testing.T) {
	engine, pod := statsTestEngine(t)
	source := &fakeMetricsSource{samples: []ContainerMetricSample{
		{CPUUsageNanoCores: 100_000_000, MemoryUsageBytes: 1 << 20},
		{CPUUsageNanoCores: 200_000_000, MemoryUsageBytes: 1 << 20},
	}}
	engine.metrics = source
	engine.statsInterval = 200 * time.Millisecond
	engine.routes()
	server := httptest.NewServer(engine)
	defer server.Close()
	response, err := http.Get(server.URL + "/containers/stats-app/stats?stream=1")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	decoder := json.NewDecoder(response.Body)
	var first object
	if err := decoder.Decode(&first); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	pods := engine.client.CoreV1().Pods(engine.namespace)
	if err := pods.Delete(ctx, pod.Name, meta.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	replacement := pod.DeepCopy()
	replacement.UID = types.UID("replacement-pod-uid")
	replacement.ResourceVersion = ""
	if _, err := pods.Create(ctx, replacement, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() {
		var extra object
		err := decoder.Decode(&extra)
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil && !errors.Is(err, io.EOF) {
			t.Fatalf("expected the stats stream to end after Pod replacement, got %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("stats stream kept running after the backing Pod UID changed")
	}
	if calls := source.callCount(); calls != 1 {
		t.Fatalf("stream read %d metric samples; it must stop before querying the replacement Pod", calls)
	}
}

func TestContainerStatsWaitsForColdPodMetrics(t *testing.T) {
	engine, pod := statsTestEngine(t)
	source := &fakeMetricsSource{
		errs: []error{
			&metricsTransientError{err: errors.New("PodMetrics not published")},
			&metricsTransientError{err: errors.New("container not listed yet")},
		},
		samples: []ContainerMetricSample{{CPUUsageNanoCores: 100_000_000, MemoryUsageBytes: 1 << 20}},
	}
	engine.metrics = source
	sample, err := engine.initialContainerMetrics(context.Background(), pod, ContainerRecord{ID: "container-stats", Name: "stats-app"})
	if err != nil {
		t.Fatalf("initial metrics did not survive a cold scrape: %v", err)
	}
	if source.callCount() != 3 {
		t.Fatalf("metrics fetch calls = %d, want 3", source.callCount())
	}
	if sample.MemoryUsageBytes != 1<<20 {
		t.Fatalf("unexpected sample after retry: %#v", sample)
	}
}

func TestContainerStatsDoesNotRetryPermanentMetricsErrors(t *testing.T) {
	engine, pod := statsTestEngine(t)
	source := &fakeMetricsSource{
		errs:    []error{apierrors.NewForbidden(schema.GroupResource{Group: "metrics.k8s.io", Resource: "pods"}, pod.Name, errors.New("denied"))},
		samples: []ContainerMetricSample{{CPUUsageNanoCores: 1, MemoryUsageBytes: 1}},
	}
	engine.metrics = source
	if _, err := engine.initialContainerMetrics(context.Background(), pod, ContainerRecord{ID: "container-stats", Name: "stats-app"}); err == nil {
		t.Fatal("permanent metrics error was accepted")
	}
	if source.callCount() != 1 {
		t.Fatalf("permanent metrics error was retried %d times", source.callCount())
	}
}

func TestContainerStatsInitialMetricsWaitIsBoundedByRequest(t *testing.T) {
	engine, pod := statsTestEngine(t)
	source := &fakeMetricsSource{
		errs: []error{&metricsTransientError{err: errors.New("PodMetrics not published")}},
	}
	engine.metrics = source
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	started := time.Now()
	if _, err := engine.initialContainerMetrics(ctx, pod, ContainerRecord{ID: "container-stats", Name: "stats-app"}); err == nil {
		t.Fatal("timed-out initial metrics wait returned success")
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("initial metrics wait ignored request cancellation for %s", elapsed)
	}
}

func TestMetricsErrorTransientClassification(t *testing.T) {
	resource := schema.GroupResource{Group: "metrics.k8s.io", Resource: "pods"}
	if err := apierrors.NewNotFound(resource, "pod-1"); !metricsErrorMayBeTransient(err, "pod-1") {
		t.Fatal("a missing PodMetrics object must be transient")
	}
	if err := apierrors.NewNotFound(resource, "pod-1"); metricsErrorMayBeTransient(err, "other-pod") {
		t.Fatal("a not-found error for another Pod must not be retried")
	}
	if err := apierrors.NewForbidden(resource, "pod-1", errors.New("denied")); metricsErrorMayBeTransient(err, "pod-1") {
		t.Fatal("a forbidden metrics response must not be retried")
	}
	if err := apierrors.NewServiceUnavailable("metrics backend restarting"); !metricsErrorMayBeTransient(err, "pod-1") {
		t.Fatal("a service-unavailable metrics response should be retried")
	}
}

func TestContainerStatsColdStartTimeoutAdvertisesRetry(t *testing.T) {
	engine, _ := statsTestEngine(t)
	engine.metrics = &fakeMetricsSource{
		errs: []error{&metricsTransientError{err: errors.New("PodMetrics is not published yet")}},
	}
	engine.statsInitialWait = 50 * time.Millisecond
	engine.routes()
	server := httptest.NewServer(engine)
	defer server.Close()
	response, err := http.Get(server.URL + "/containers/stats-app/stats?stream=0")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("cold-start timeout status = %d, want 503", response.StatusCode)
	}
	if retry := response.Header.Get("Retry-After"); retry != "2" {
		t.Fatalf("cold-start timeout Retry-After = %q, want 2", retry)
	}
	var body object
	if err := json.NewDecoder(response.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if message, _ := body["message"].(string); !strings.Contains(message, "did not become available") {
		t.Fatalf("cold-start diagnostic = %q, want a bounded-wait message", message)
	}
}
