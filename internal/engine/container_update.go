package engine

import (
	"context"
	"encoding/json"
	"net/http"
	"sort"
	"strings"

	core "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const containerCPUUnit int64 = 1_000_000

// containerUpdateBody mirrors the mutable Docker Resources fields plus
// RestartPolicy. Docker CLI marshals the whole struct, so zero values mean
// "unchanged" for scalar fields and nil means "unchanged" for pointer fields.
type containerUpdateBody struct {
	CpuShares            int64             `json:"CpuShares"`
	Memory               int64             `json:"Memory"`
	NanoCPUs             int64             `json:"NanoCpus"`
	CgroupParent         string            `json:"CgroupParent"`
	BlkioWeight          uint16            `json:"BlkioWeight"`
	BlkioWeightDevice    []json.RawMessage `json:"BlkioWeightDevice"`
	BlkioDeviceReadBps   []json.RawMessage `json:"BlkioDeviceReadBps"`
	BlkioDeviceWriteBps  []json.RawMessage `json:"BlkioDeviceWriteBps"`
	BlkioDeviceReadIOps  []json.RawMessage `json:"BlkioDeviceReadIOps"`
	BlkioDeviceWriteIOps []json.RawMessage `json:"BlkioDeviceWriteIOps"`
	CpuPeriod            int64             `json:"CpuPeriod"`
	CpuQuota             int64             `json:"CpuQuota"`
	CpuRealtimePeriod    int64             `json:"CpuRealtimePeriod"`
	CpuRealtimeRuntime   int64             `json:"CpuRealtimeRuntime"`
	CpusetCpus           string            `json:"CpusetCpus"`
	CpusetMems           string            `json:"CpusetMems"`
	Devices              []json.RawMessage `json:"Devices"`
	DeviceCgroupRules    []string          `json:"DeviceCgroupRules"`
	DeviceRequests       []json.RawMessage `json:"DeviceRequests"`
	KernelMemory         int64             `json:"KernelMemory"`
	KernelMemoryTCP      int64             `json:"KernelMemoryTCP"`
	MemoryReservation    int64             `json:"MemoryReservation"`
	MemorySwap           int64             `json:"MemorySwap"`
	MemorySwappiness     *int64            `json:"MemorySwappiness"`
	OomKillDisable       *bool             `json:"OomKillDisable"`
	PidsLimit            *int64            `json:"PidsLimit"`
	Ulimits              []json.RawMessage `json:"Ulimits"`
	CpuCount             int64             `json:"CpuCount"`
	CpuPercent           int64             `json:"CpuPercent"`
	IOMaximumIOps        uint64            `json:"IOMaximumIOps"`
	IOMaximumBandwidth   uint64            `json:"IOMaximumBandwidth"`
	RestartPolicy        RestartPolicy     `json:"RestartPolicy"`
}

type containerResourceUpdate struct {
	cpuNano int64
	memory  int64
}

func (u containerResourceUpdate) empty() bool { return u.cpuNano == 0 && u.memory == 0 }

func decodeContainerUpdate(w http.ResponseWriter, r *http.Request) (containerUpdateBody, error) {
	var body containerUpdateBody
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8<<20))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&body); err != nil {
		return body, fail(400, "invalid request: %v", err)
	}
	return body, nil
}

func parseContainerUpdate(req containerUpdateBody) (containerResourceUpdate, error) {
	unsupported := []string{}
	add := func(set bool, name string) {
		if set {
			unsupported = append(unsupported, name)
		}
	}
	add(req.CpuShares != 0, "CpuShares")
	add(req.CgroupParent != "", "CgroupParent")
	add(req.BlkioWeight != 0, "BlkioWeight")
	add(len(req.BlkioWeightDevice) != 0, "BlkioWeightDevice")
	add(len(req.BlkioDeviceReadBps) != 0, "BlkioDeviceReadBps")
	add(len(req.BlkioDeviceWriteBps) != 0, "BlkioDeviceWriteBps")
	add(len(req.BlkioDeviceReadIOps) != 0, "BlkioDeviceReadIOps")
	add(len(req.BlkioDeviceWriteIOps) != 0, "BlkioDeviceWriteIOps")
	add(req.CpuPeriod != 0, "CpuPeriod")
	add(req.CpuQuota != 0, "CpuQuota")
	add(req.CpuRealtimePeriod != 0, "CpuRealtimePeriod")
	add(req.CpuRealtimeRuntime != 0, "CpuRealtimeRuntime")
	add(req.CpusetCpus != "", "CpusetCpus")
	add(req.CpusetMems != "", "CpusetMems")
	add(len(req.Devices) != 0, "Devices")
	add(len(req.DeviceCgroupRules) != 0, "DeviceCgroupRules")
	add(len(req.DeviceRequests) != 0, "DeviceRequests")
	add(req.KernelMemory != 0, "KernelMemory")
	add(req.KernelMemoryTCP != 0, "KernelMemoryTCP")
	add(req.MemoryReservation != 0, "MemoryReservation")
	add(req.MemorySwap != 0, "MemorySwap")
	add(req.MemorySwappiness != nil, "MemorySwappiness")
	add(req.OomKillDisable != nil, "OomKillDisable")
	add(req.PidsLimit != nil, "PidsLimit")
	add(len(req.Ulimits) != 0, "Ulimits")
	add(req.CpuCount != 0, "CpuCount")
	add(req.CpuPercent != 0, "CpuPercent")
	add(req.IOMaximumIOps != 0, "IOMaximumIOps")
	add(req.IOMaximumBandwidth != 0, "IOMaximumBandwidth")
	add(req.RestartPolicy.Name != "" || req.RestartPolicy.MaximumRetryCount != 0, "RestartPolicy")
	if len(unsupported) != 0 {
		sort.Strings(unsupported)
		return containerResourceUpdate{}, fail(501, "container update fields are not supported by dink: %s; only NanoCpus and Memory can be changed in place", strings.Join(unsupported, ", "))
	}
	return normalizeContainerResources(req.NanoCPUs, req.Memory)
}

func normalizeContainerResources(cpuNano, memory int64) (containerResourceUpdate, error) {
	var update containerResourceUpdate
	if cpuNano != 0 {
		if cpuNano < 0 {
			return containerResourceUpdate{}, fail(400, "CPU limit must be positive")
		}
		if cpuNano%containerCPUUnit != 0 {
			return containerResourceUpdate{}, fail(400, "CPU limit must be an exact multiple of 1 milli-CPU; NanoCpus=%d is finer than Kubernetes CPU precision", cpuNano)
		}
		update.cpuNano = cpuNano
	}
	if memory != 0 {
		if memory < 0 {
			return containerResourceUpdate{}, fail(400, "memory limit must be positive")
		}
		update.memory = memory
	}
	return update, nil
}

func containerResourcesFromHostConfig(h HostConfig) (core.ResourceRequirements, error) {
	if fields := unsupportedCreateResourceFields(h); len(fields) != 0 {
		return core.ResourceRequirements{}, fail(501, "container resource fields are not supported by dink: %s; only NanoCpus and Memory can be applied", strings.Join(fields, ", "))
	}
	update, err := normalizeContainerResources(h.NanoCPUs, h.Memory)
	if err != nil {
		return core.ResourceRequirements{}, err
	}
	resources := core.ResourceRequirements{}
	applyContainerResourceUpdate(&resources, update)
	return resources, nil
}

// unsupportedCreateResourceFields names Docker resource knobs that have no
// safe Kubernetes mapping in dink. They must be rejected rather than silently
// ignored, matching the in-place update behavior. Zero, empty, and nil values
// mean the caller did not request the field; Docker CLI always sends
// PidsLimit=&0, MemorySwap=0, and MemorySwappiness=&-1 as defaults, where a
// zero or negative PidsLimit means unlimited and -1 swappiness means unset.
func unsupportedCreateResourceFields(h HostConfig) []string {
	var fields []string
	add := func(set bool, name string) {
		if set {
			fields = append(fields, name)
		}
	}
	add(h.MemoryReservation != 0, "MemoryReservation")
	add(h.MemorySwap != 0, "MemorySwap")
	add(h.MemorySwappiness != nil && *h.MemorySwappiness != -1, "MemorySwappiness")
	add(h.KernelMemory != 0, "KernelMemory")
	add(h.KernelMemoryTCP != 0, "KernelMemoryTCP")
	add(h.CpuShares != 0, "CpuShares")
	add(h.CpuQuota != 0, "CpuQuota")
	add(h.CpuPeriod != 0, "CpuPeriod")
	add(h.CpuRealtimePeriod != 0, "CpuRealtimePeriod")
	add(h.CpuRealtimeRuntime != 0, "CpuRealtimeRuntime")
	add(h.CpuCount != 0, "CpuCount")
	add(h.CpuPercent != 0, "CpuPercent")
	add(h.CpusetCpus != "", "CpusetCpus")
	add(h.CpusetMems != "", "CpusetMems")
	add(h.CgroupParent != "", "CgroupParent")
	add(h.PidsLimit != nil && *h.PidsLimit > 0, "PidsLimit")
	add(h.BlkioWeight != 0, "BlkioWeight")
	add(len(h.BlkioWeightDevice) != 0, "BlkioWeightDevice")
	add(len(h.BlkioDeviceReadBps) != 0, "BlkioDeviceReadBps")
	add(len(h.BlkioDeviceWriteBps) != 0, "BlkioDeviceWriteBps")
	add(len(h.BlkioDeviceReadIOps) != 0, "BlkioDeviceReadIOps")
	add(len(h.BlkioDeviceWriteIOps) != 0, "BlkioDeviceWriteIOps")
	add(h.IOMaximumIOps != 0, "IOMaximumIOps")
	add(h.IOMaximumBandwidth != 0, "IOMaximumBandwidth")
	sort.Strings(fields)
	return fields
}

func applyContainerResourceUpdate(resources *core.ResourceRequirements, update containerResourceUpdate) {
	if update.empty() {
		return
	}
	if resources.Requests == nil {
		resources.Requests = core.ResourceList{}
	}
	if resources.Limits == nil {
		resources.Limits = core.ResourceList{}
	}
	if update.cpuNano != 0 {
		cpu := resource.NewMilliQuantity(update.cpuNano/containerCPUUnit, resource.DecimalSI)
		resources.Requests[core.ResourceCPU] = cpu.DeepCopy()
		resources.Limits[core.ResourceCPU] = cpu.DeepCopy()
	}
	if update.memory != 0 {
		memory := resource.NewQuantity(update.memory, resource.BinarySI)
		resources.Requests[core.ResourceMemory] = memory.DeepCopy()
		resources.Limits[core.ResourceMemory] = memory.DeepCopy()
	}
}

func (e *Engine) containerUpdate(w http.ResponseWriter, r *http.Request) error {
	record, c, err := e.findContainer(r.Context(), r.PathValue("id"))
	if err != nil {
		return err
	}
	body, err := decodeContainerUpdate(w, r)
	if err != nil {
		return err
	}
	update, err := parseContainerUpdate(body)
	if err != nil {
		return err
	}
	if err := e.applyContainerUpdate(r.Context(), record, &c, update); err != nil {
		return err
	}
	jsonResponse(w, 200, object{"Warnings": []string{}})
	return nil
}

func (e *Engine) applyContainerUpdate(ctx context.Context, record *core.ConfigMap, c *ContainerRecord, update containerResourceUpdate) error {
	if update.empty() {
		return nil
	}
	updated := *c
	if update.cpuNano != 0 {
		updated.Config.HostConfig.NanoCPUs = update.cpuNano
	}
	if update.memory != 0 {
		updated.Config.HostConfig.Memory = update.memory
	}
	pod, err := e.podFor(ctx, *c)
	if err != nil {
		return err
	}
	resized := false
	if pod != nil && !podContainerTerminated(pod, c.kubeContainer()) {
		if _, err := e.resizePodContainer(ctx, pod, c.kubeContainer(), update); err != nil {
			return err
		}
		resized = true
	}
	if err := e.updateRecord(ctx, record, updated); err != nil {
		if resized {
			old := podContainerResources(pod, c.kubeContainer())
			if rollbackErr := e.rollbackPodContainerResources(context.WithoutCancel(ctx), pod.Name, c.kubeContainer(), old); rollbackErr != nil {
				e.logf("rollback resize for %s after record update failed: %v", c.Name, rollbackErr)
			}
		}
		return err
	}
	*c = updated
	e.emitContainer("update", updated, nil)
	return nil
}

func podContainerTerminated(pod *core.Pod, name string) bool {
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name == name {
			return status.State.Terminated != nil
		}
	}
	return false
}

func podContainerResources(pod *core.Pod, name string) core.ResourceRequirements {
	for i := range pod.Spec.Containers {
		if pod.Spec.Containers[i].Name == name {
			return *pod.Spec.Containers[i].Resources.DeepCopy()
		}
	}
	return core.ResourceRequirements{}
}

func (e *Engine) resizePodContainer(ctx context.Context, pod *core.Pod, container string, update containerResourceUpdate) (*core.Pod, error) {
	next := pod.DeepCopy()
	var target *core.Container
	for i := range next.Spec.Containers {
		if next.Spec.Containers[i].Name == container {
			target = &next.Spec.Containers[i]
			break
		}
	}
	if target == nil {
		return nil, fail(409, "Pod %s does not contain container %q", pod.Name, container)
	}
	applyContainerResourceUpdate(&target.Resources, update)
	// ValidatePodResize compares qos.GetPodQOS(oldPod) with
	// qos.ComputePodQOS(newPod); GetPodQOS prefers the persisted status class
	// and falls back to the spec. Mirror that choice so a local rejection and
	// the API server agree.
	oldQOS := pod.Status.QOSClass
	if oldQOS == "" {
		oldQOS = computePodQOS(pod)
	}
	if newQOS := computePodQOS(next); newQOS != oldQOS {
		return nil, fail(409, "cannot resize container %s: Kubernetes does not allow the Pod QoS class to change from %s to %s during an in-place resize; recreate the container with CPU and memory limits that preserve its QoS class", container, oldQOS, newQOS)
	}
	return e.client.CoreV1().Pods(e.namespace).UpdateResize(ctx, pod.Name, next, meta.UpdateOptions{})
}

func (e *Engine) rollbackPodContainerResources(ctx context.Context, podName, container string, resources core.ResourceRequirements) error {
	pod, err := e.client.CoreV1().Pods(e.namespace).Get(ctx, podName, meta.GetOptions{})
	if err != nil {
		return err
	}
	if !e.owns(pod, "pod") {
		return fail(409, "refusing to roll back an unowned Kubernetes pod")
	}
	var target *core.Container
	for i := range pod.Spec.Containers {
		if pod.Spec.Containers[i].Name == container {
			target = &pod.Spec.Containers[i]
			break
		}
	}
	if target == nil {
		return fail(409, "Pod %s does not contain container %q", pod.Name, container)
	}
	target.Resources = resources
	_, err = e.client.CoreV1().Pods(e.namespace).UpdateResize(ctx, pod.Name, pod, meta.UpdateOptions{})
	return err
}

func computePodQOS(pod *core.Pod) core.PodQOSClass {
	requests := core.ResourceList{}
	limits := core.ResourceList{}
	zero := resource.MustParse("0")
	isGuaranteed := true
	allContainers := append([]core.Container{}, pod.Spec.Containers...)
	allContainers = append(allContainers, pod.Spec.InitContainers...)
	for _, container := range allContainers {
		for name, quantity := range container.Resources.Requests {
			if !qosComputeResource(name) || quantity.Cmp(zero) != 1 {
				continue
			}
			addResourceQuantity(requests, name, quantity)
		}
		found := map[core.ResourceName]bool{}
		for name, quantity := range container.Resources.Limits {
			if !qosComputeResource(name) || quantity.Cmp(zero) != 1 {
				continue
			}
			found[name] = true
			addResourceQuantity(limits, name, quantity)
		}
		if !found[core.ResourceCPU] || !found[core.ResourceMemory] {
			isGuaranteed = false
		}
	}
	if len(requests) == 0 && len(limits) == 0 {
		return core.PodQOSBestEffort
	}
	if isGuaranteed {
		for name, request := range requests {
			limit, exists := limits[name]
			if !exists || limit.Cmp(request) != 0 {
				isGuaranteed = false
				break
			}
		}
	}
	if isGuaranteed && len(requests) == len(limits) {
		return core.PodQOSGuaranteed
	}
	return core.PodQOSBurstable
}

func qosComputeResource(name core.ResourceName) bool {
	return name == core.ResourceCPU || name == core.ResourceMemory
}

func addResourceQuantity(list core.ResourceList, name core.ResourceName, quantity resource.Quantity) {
	if existing, ok := list[name]; ok {
		quantity.Add(existing)
	}
	list[name] = quantity
}
