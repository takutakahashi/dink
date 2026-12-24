package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
)

// ContainerMetricSample is one observation of the resources used by a single
// container. CPUUsageNanoCores is the gauge reported by the Kubernetes
// metrics API (nanocores), not a cumulative counter.
type ContainerMetricSample struct {
	Timestamp         time.Time
	CPUUsageNanoCores int64
	MemoryUsageBytes  int64
}

// MetricsSource supplies resource usage for one container of an owned Pod.
type MetricsSource interface {
	ContainerMetrics(ctx context.Context, namespace, pod, container string) (ContainerMetricSample, error)
}

// kubernetesMetricsSource reads metrics.k8s.io/v1beta1 PodMetrics through the
// same API server connection as the rest of the daemon. It is opt-in so a
// deployment without metrics-server keeps an explicit, honest 501 for
// container statistics instead of fabricated zeroes.
type kubernetesMetricsSource struct {
	client rest.Interface
}

// metricsTransientError marks a missing or not-yet-published metrics sample.
// The first scrape after a Pod starts can lag behind the Pod itself; callers
// may retry this condition, but must not retry authorization or API-discovery
// failures.
type metricsTransientError struct {
	err error
}

func (e *metricsTransientError) Error() string { return e.err.Error() }
func (e *metricsTransientError) Unwrap() error { return e.err }

func isTransientMetricsError(err error) bool {
	var target *metricsTransientError
	return errors.As(err, &target)
}

func metricsErrorMayBeTransient(err error, pod string) bool {
	if apierrors.IsTooManyRequests(err) || apierrors.IsTimeout(err) || apierrors.IsServerTimeout(err) || apierrors.IsServiceUnavailable(err) {
		return true
	}
	if !apierrors.IsNotFound(err) {
		return false
	}
	status, ok := err.(apierrors.APIStatus)
	if !ok {
		return false
	}
	details := status.Status().Details
	return details != nil && details.Name == pod
}

func newKubernetesMetricsSource(config *rest.Config) (*kubernetesMetricsSource, error) {
	if config == nil {
		return nil, errors.New("metrics source \"kubernetes\" requires a Kubernetes REST config")
	}
	cfg := rest.CopyConfig(config)
	cfg.APIPath = "/apis"
	cfg.GroupVersion = &schema.GroupVersion{Group: "metrics.k8s.io", Version: "v1beta1"}
	cfg.NegotiatedSerializer = scheme.Codecs.WithoutConversion()
	cfg.ContentType = "application/json"
	cfg.AcceptContentTypes = "application/json"
	client, err := rest.RESTClientFor(cfg)
	if err != nil {
		return nil, fmt.Errorf("create Kubernetes metrics client: %w", err)
	}
	return &kubernetesMetricsSource{client: client}, nil
}

type podMetricsResponse struct {
	Timestamp  meta.Time `json:"timestamp"`
	Containers []struct {
		Name  string            `json:"name"`
		Usage core.ResourceList `json:"usage"`
	} `json:"containers"`
}

func (s *kubernetesMetricsSource) ContainerMetrics(ctx context.Context, namespace, pod, container string) (ContainerMetricSample, error) {
	if s == nil || s.client == nil {
		return ContainerMetricSample{}, errors.New("Kubernetes metrics client is not configured")
	}
	if namespace == "" || pod == "" || container == "" {
		return ContainerMetricSample{}, errors.New("namespace, pod, and container are required for Kubernetes Pod metrics")
	}
	raw, err := s.client.Get().Namespace(namespace).Resource("pods").Name(pod).DoRaw(ctx)
	if err != nil {
		wrapped := fmt.Errorf("read Kubernetes Pod metrics for %s/%s: %w", namespace, pod, err)
		if metricsErrorMayBeTransient(err, pod) {
			return ContainerMetricSample{}, &metricsTransientError{err: wrapped}
		}
		return ContainerMetricSample{}, wrapped
	}
	var response podMetricsResponse
	if err := json.Unmarshal(raw, &response); err != nil {
		return ContainerMetricSample{}, fmt.Errorf("decode Kubernetes Pod metrics for %s/%s: %w", namespace, pod, err)
	}
	for _, entry := range response.Containers {
		if entry.Name != container {
			continue
		}
		cpu := entry.Usage[core.ResourceCPU]
		memory := entry.Usage[core.ResourceMemory]
		sample := ContainerMetricSample{
			Timestamp:         response.Timestamp.Time,
			CPUUsageNanoCores: cpu.ScaledValue(resource.Nano),
			MemoryUsageBytes:  memory.Value(),
		}
		if sample.Timestamp.IsZero() {
			sample.Timestamp = time.Now().UTC()
		}
		return sample, nil
	}
	return ContainerMetricSample{}, &metricsTransientError{err: fmt.Errorf("Kubernetes Pod metrics for %s/%s do not include container %q", namespace, pod, container)}
}

type statsCPU struct {
	CPUUsage struct {
		TotalUsage        uint64   `json:"total_usage"`
		PercpuUsage       []uint64 `json:"percpu_usage,omitempty"`
		UsageInKernelmode uint64   `json:"usage_in_kernelmode"`
		UsageInUsermode   uint64   `json:"usage_in_usermode"`
	} `json:"cpu_usage"`
	SystemCPUUsage uint64 `json:"system_cpu_usage"`
	OnlineCPUs     uint32 `json:"online_cpus"`
	ThrottlingData struct {
		Periods          uint64 `json:"periods"`
		ThrottledPeriods uint64 `json:"throttled_periods"`
		ThrottledTime    uint64 `json:"throttled_time"`
	} `json:"throttling_data"`
}

const (
	statsInitialSampleTimeout = 30 * time.Second
	statsInitialRetryInterval = time.Second
)

type statsCursor struct {
	read   time.Time
	total  uint64
	system uint64
}

// initialContainerMetrics waits for the first metrics sample for a newly
// started Pod. metrics.k8s.io publishes PodMetrics asynchronously, so the
// object can be absent for one or more scrape intervals after the container is
// running. Only explicitly transient errors are retried; authorization and
// API-discovery failures are returned immediately.
func (e *Engine) initialContainerMetrics(ctx context.Context, pod *core.Pod, c ContainerRecord) (ContainerMetricSample, error) {
	wait := e.statsInitialWait
	if wait <= 0 {
		wait = statsInitialSampleTimeout
	}
	waitCtx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	var last error
	for {
		sample, err := e.metrics.ContainerMetrics(waitCtx, e.namespace, pod.Name, c.kubeContainer())
		if err == nil {
			return sample, nil
		}
		if ctx.Err() != nil {
			return ContainerMetricSample{}, ctx.Err()
		}
		if !isTransientMetricsError(err) {
			return ContainerMetricSample{}, err
		}
		last = err
		timer := time.NewTimer(statsInitialRetryInterval)
		select {
		case <-waitCtx.Done():
			timer.Stop()
			if ctx.Err() != nil {
				return ContainerMetricSample{}, ctx.Err()
			}
			return ContainerMetricSample{}, fmt.Errorf("metrics did not become available within %s: %w", wait, last)
		case <-timer.C:
		}
	}
}

// containerStats implements GET /containers/{id}/stats. Docker clients expect
// newline-delimited JSON objects. metrics.k8s.io exposes CPU and memory only,
// so network, block-I/O, and PID counters stay zero rather than being
// estimated from unrelated node data.
func (e *Engine) containerStats(w http.ResponseWriter, r *http.Request) error {
	if e.metrics == nil {
		return fail(501, "container statistics require an explicit metrics source; start dink with --metrics-source=kubernetes so CPU and memory come from metrics.k8s.io")
	}
	_, c, err := e.findContainer(r.Context(), r.PathValue("id"))
	if err != nil {
		return err
	}
	pod, err := e.podFor(r.Context(), c)
	if err != nil {
		return err
	}
	if pod == nil || !e.stateFor(r.Context(), c, pod).Running {
		return fail(409, "container %s is not running", c.Name)
	}
	stream := true
	if raw := r.URL.Query().Get("stream"); raw != "" {
		stream = raw == "1" || strings.EqualFold(raw, "true") || raw == "yes"
	}
	if queryTrue(r, "one-shot") {
		stream = false
	}
	interval := e.statsInterval
	if interval <= 0 {
		interval = time.Second
	}
	cursor := fmt.Sprintf("%s\x00%d", c.ID, c.StartGeneration)
	start := podContainerStartedAt(pod, c.kubeContainer())
	limit := podContainerMemoryLimit(pod, c.kubeContainer())

	sample, err := e.initialContainerMetrics(r.Context(), pod, c)
	if err != nil {
		if r.Context().Err() != nil {
			return nil
		}
		if isTransientMetricsError(err) {
			w.Header().Set("Retry-After", "2")
		}
		return fail(503, "container statistics source is unavailable: %v", err)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	encoder := json.NewEncoder(w)
	controller := http.NewResponseController(w)
	if err := encoder.Encode(e.dockerStats(c, sample, start, limit, cursor)); err != nil {
		return nil
	}
	_ = controller.Flush()
	if !stream {
		return nil
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-r.Context().Done():
			return nil
		case <-ticker.C:
		}
		// A replacement Pod with the same name still has a different UID; the
		// stream must not attribute the new generation's metrics to the original
		// container record.
		current, err := e.pod(r.Context(), c.groupOwner())
		if err != nil {
			if r.Context().Err() != nil {
				return nil
			}
			e.logf("container stats %s: %v", c.Name, err)
			return nil
		}
		if current == nil || current.UID != pod.UID || !e.stateFor(r.Context(), c, current).Running {
			return nil
		}
		sample, err := e.metrics.ContainerMetrics(r.Context(), e.namespace, pod.Name, c.kubeContainer())
		if err != nil {
			if r.Context().Err() != nil {
				return nil
			}
			e.logf("container stats %s: %v", c.Name, err)
			return nil
		}
		if err := encoder.Encode(e.dockerStats(c, sample, start, limit, cursor)); err != nil {
			return nil
		}
		_ = controller.Flush()
	}
}

// dockerStats converts one gauge sample into the cumulative counters Docker's
// stats consumers expect. The nanocore rate is accumulated into a monotonic
// CPU counter and the previous accepted sample is returned as precpu_stats so
// `docker stats` can compute a percentage delta.
func (e *Engine) dockerStats(c ContainerRecord, sample ContainerMetricSample, start time.Time, memoryLimit uint64, cursor string) object {
	read := sample.Timestamp.UTC()
	if read.IsZero() {
		read = time.Now().UTC()
	}
	// metrics.k8s.io exposes a rate in nanocores, not a host-wide
	// cumulative counter. Normalize the synthetic system counter to one CPU
	// so clients computing a delta still get the true fraction of one core.
	onlineCPUs := uint32(1)
	cpu, precpu := e.advanceStatsCPU(cursor, read, start, sample.CPUUsageNanoCores, onlineCPUs)
	return object{
		"read":    read.Format(time.RFC3339Nano),
		"preread": precpu.read.Format(time.RFC3339Nano),
		"pids_stats": object{
			"current": 0,
		},
		"blkio_stats": object{
			"io_service_bytes_recursive": []any{},
			"io_serviced_recursive":      []any{},
			"io_queue_recursive":         []any{},
			"io_service_time_recursive":  []any{},
			"io_wait_time_recursive":     []any{},
			"io_merged_recursive":        []any{},
			"io_time_recursive":          []any{},
			"sectors_recursive":          []any{},
		},
		"networks": object{},
		"memory_stats": object{
			"usage": uint64(maxInt64(sample.MemoryUsageBytes, 0)),
			"stats": object{"cache": 0},
			"limit": memoryLimit,
		},
		"cpu_stats":    cpu.stats,
		"precpu_stats": precpu.stats,
		"name":         "/" + c.Name,
		"id":           c.ID,
	}
}

type statsSample struct {
	read  time.Time
	stats statsCPU
}

func (e *Engine) advanceStatsCPU(cursor string, read, start time.Time, rateNanoCores int64, onlineCPUs uint32) (statsSample, statsSample) {
	elapsed := read.Sub(start)
	if elapsed < 0 {
		elapsed = 0
	}
	system := uint64(elapsed.Seconds() * float64(onlineCPUs) * 1e9)
	rate := float64(maxInt64(rateNanoCores, 0))
	// The first sample anchors the synthetic counter at the rate observed
	// since the container started. Later samples advance the counter by the
	// current rate over the interval, so a falling rate can never make
	// total_usage regress (Docker clients treat it as a monotonic counter).
	total := uint64(rate * elapsed.Seconds())
	e.statsMu.Lock()
	defer e.statsMu.Unlock()
	if e.statsCursors == nil {
		e.statsCursors = map[string]statsCursor{}
	}
	previous, ok := e.statsCursors[cursor]
	if ok {
		if delta := read.Sub(previous.read).Seconds(); delta > 0 {
			total = previous.total + uint64(rate*delta)
		} else {
			total = previous.total
		}
		if total < previous.total {
			total = previous.total
		}
	}
	e.statsCursors[cursor] = statsCursor{read: read, total: total, system: system}
	e.pruneStatsCursors(read)
	prior := statsSample{read: previous.read}
	if ok {
		prior.stats.CPUUsage.TotalUsage = previous.total
		prior.stats.SystemCPUUsage = previous.system
	}
	prior.stats.OnlineCPUs = onlineCPUs
	current := statsSample{read: read}
	current.stats.CPUUsage.TotalUsage = total
	current.stats.SystemCPUUsage = system
	current.stats.OnlineCPUs = onlineCPUs
	return current, prior
}

// pruneStatsCursors bounds per-generation CPU history without touching
// samples that an active stats stream may still reference.
func (e *Engine) pruneStatsCursors(now time.Time) {
	if len(e.statsCursors) <= 1024 {
		return
	}
	for key, cursor := range e.statsCursors {
		if now.Sub(cursor.read) > 10*time.Minute {
			delete(e.statsCursors, key)
		}
	}
}

func podContainerStartedAt(pod *core.Pod, container string) time.Time {
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name != container || status.State.Running == nil {
			continue
		}
		return status.State.Running.StartedAt.Time
	}
	if pod.Status.StartTime != nil {
		return pod.Status.StartTime.Time
	}
	return time.Now().UTC()
}

func podContainerMemoryLimit(pod *core.Pod, container string) uint64 {
	for _, spec := range pod.Spec.Containers {
		if spec.Name != container {
			continue
		}
		if quantity, ok := spec.Resources.Limits[core.ResourceMemory]; ok {
			if value := quantity.Value(); value > 0 {
				return uint64(value)
			}
		}
	}
	return 0
}

func maxInt64(value, minimum int64) int64 {
	if value < minimum {
		return minimum
	}
	return value
}
