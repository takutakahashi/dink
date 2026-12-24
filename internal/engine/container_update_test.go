package engine

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
)

func updateTestRecord(t *testing.T, engine *Engine, id, name string, host HostConfig) (ContainerRecord, *core.ConfigMap) {
	t.Helper()
	record := ContainerRecord{
		ID: id, Name: name, Created: time.Now().UTC(),
		ImageRef: "docker.io/library/busybox:1.37", Command: []string{"sleep"}, Args: []string{"infinity"},
		Config: ContainerConfig{Image: "busybox:1.37", HostConfig: host},
	}
	stored, err := engine.store(context.Background(), "container", name, record)
	if err != nil {
		t.Fatal(err)
	}
	return record, stored
}

func updateTestPod(t *testing.T, engine *Engine, client *fake.Clientset, record ContainerRecord) *core.Pod {
	t.Helper()
	pod, err := engine.podSpec(context.Background(), record, false)
	if err != nil {
		t.Fatal(err)
	}
	pod.UID = types.UID("pod-" + record.ID)
	pod.Status.PodIP = "10.0.0.42"
	pod.Status.Phase = core.PodRunning
	pod.Status.QOSClass = computePodQOS(pod)
	pod.Status.ContainerStatuses = []core.ContainerStatus{{
		Name: workloadContainer, Resources: &core.ResourceRequirements{},
		State: core.ContainerState{Running: &core.ContainerStateRunning{StartedAt: meta.Now()}},
	}}
	created, err := client.CoreV1().Pods(engine.namespace).Create(context.Background(), pod, meta.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return created
}

func updateTestContainer(t *testing.T, pod *core.Pod, name string) *core.Container {
	t.Helper()
	for i := range pod.Spec.Containers {
		if pod.Spec.Containers[i].Name == name {
			return &pod.Spec.Containers[i]
		}
	}
	t.Fatalf("pod %s has no container %q", pod.Name, name)
	return nil
}

func updateTestQuantity(t *testing.T, resources core.ResourceList, name core.ResourceName, wanted string) {
	t.Helper()
	value, ok := resources[name]
	if !ok {
		t.Fatalf("resource %s is missing from %v", name, resources)
	}
	want := resource.MustParse(wanted)
	if value.Cmp(want) != 0 {
		t.Fatalf("resource %s = %s, want %s", name, value.String(), wanted)
	}
}

func hasResizeAction(client *fake.Clientset) bool {
	for _, action := range client.Actions() {
		if action.GetVerb() == "update" && action.GetResource().Resource == "pods" && action.GetSubresource() == "resize" {
			return true
		}
	}
	return false
}

func TestContainerUpdateResizesRunningPodWithoutReplacingIt(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	record, stored := updateTestRecord(t, engine, "update-running", "update-running", HostConfig{
		NanoCPUs: 500_000_000, Memory: 96 << 20,
	})
	pod := updateTestPod(t, engine, client, record)

	update, err := parseContainerUpdate(containerUpdateBody{NanoCPUs: 250_000_000, Memory: 64 << 20})
	if err != nil {
		t.Fatal(err)
	}
	current := record
	if err := engine.applyContainerUpdate(context.Background(), stored, &current, update); err != nil {
		t.Fatal(err)
	}

	resized, err := client.CoreV1().Pods(engine.namespace).Get(context.Background(), pod.Name, meta.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if resized.UID != pod.UID || resized.Name != pod.Name {
		t.Fatalf("Pod identity changed from %s/%s to %s/%s", pod.Name, pod.UID, resized.Name, resized.UID)
	}
	workload := updateTestContainer(t, resized, workloadContainer)
	updateTestQuantity(t, workload.Resources.Requests, core.ResourceCPU, "250m")
	updateTestQuantity(t, workload.Resources.Limits, core.ResourceCPU, "250m")
	updateTestQuantity(t, workload.Resources.Requests, core.ResourceMemory, "64Mi")
	updateTestQuantity(t, workload.Resources.Limits, core.ResourceMemory, "64Mi")
	if !hasResizeAction(client) {
		t.Fatal("expected the Pod resize subresource to be used")
	}
	if current.Config.HostConfig.NanoCPUs != 250_000_000 || current.Config.HostConfig.Memory != 64<<20 {
		t.Fatalf("updated record HostConfig = %+v", current.Config.HostConfig)
	}

	persisted, err := engine.getRecord(context.Background(), "container", record.Name)
	if err != nil {
		t.Fatal(err)
	}
	var decoded ContainerRecord
	if err := json.Unmarshal([]byte(persisted.Data["record"]), &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.Config.HostConfig.NanoCPUs != 250_000_000 || decoded.Config.HostConfig.Memory != 64<<20 {
		t.Fatalf("persisted HostConfig = %+v", decoded.Config.HostConfig)
	}
}

func TestContainerUpdatePreservesUnchangedResource(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	record, stored := updateTestRecord(t, engine, "update-cpu-only", "update-cpu-only", HostConfig{
		NanoCPUs: 500_000_000, Memory: 96 << 20,
	})
	updateTestPod(t, engine, client, record)

	update, err := parseContainerUpdate(containerUpdateBody{NanoCPUs: 400_000_000})
	if err != nil {
		t.Fatal(err)
	}
	current := record
	if err := engine.applyContainerUpdate(context.Background(), stored, &current, update); err != nil {
		t.Fatal(err)
	}
	pod, err := client.CoreV1().Pods(engine.namespace).Get(context.Background(), engine.metadata("pod", record.ID).Name, meta.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	workload := updateTestContainer(t, pod, workloadContainer)
	updateTestQuantity(t, workload.Resources.Limits, core.ResourceCPU, "400m")
	updateTestQuantity(t, workload.Resources.Limits, core.ResourceMemory, "96Mi")
	if pod.Status.QOSClass != core.PodQOSGuaranteed {
		t.Fatalf("QoS class = %s, want Guaranteed", pod.Status.QOSClass)
	}
}

func TestContainerUpdateRejectsQoSClassChangeAtomically(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	record, stored := updateTestRecord(t, engine, "update-besteffort", "update-besteffort", HostConfig{})
	pod := updateTestPod(t, engine, client, record)
	if pod.Status.QOSClass != core.PodQOSBestEffort {
		t.Fatalf("test Pod QoS = %s, want BestEffort", pod.Status.QOSClass)
	}

	update, err := parseContainerUpdate(containerUpdateBody{NanoCPUs: 250_000_000})
	if err != nil {
		t.Fatal(err)
	}
	current := record
	err = engine.applyContainerUpdate(context.Background(), stored, &current, update)
	if err == nil || statusOf(err) != 409 || !strings.Contains(err.Error(), "QoS class") {
		t.Fatalf("update error = %v, want a 409 QoS explanation", err)
	}
	if hasResizeAction(client) {
		t.Fatal("a rejected update must not call the Pod resize subresource")
	}
	if current.Config.HostConfig.NanoCPUs != 0 {
		t.Fatalf("rejected update changed the record: %+v", current.Config.HostConfig)
	}
	resized, err := client.CoreV1().Pods(engine.namespace).Get(context.Background(), pod.Name, meta.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(updateTestContainer(t, resized, workloadContainer).Resources.Limits) != 0 {
		t.Fatal("rejected update changed Pod resources")
	}
}

func TestContainerUpdateRejectsUnsupportedFields(t *testing.T) {
	cases := []struct {
		name  string
		body  containerUpdateBody
		field string
	}{
		{name: "cpu shares", body: containerUpdateBody{CpuShares: 512}, field: "CpuShares"},
		{name: "cpu quota", body: containerUpdateBody{CpuQuota: 25_000}, field: "CpuQuota"},
		{name: "pids limit", body: containerUpdateBody{PidsLimit: int64Ptr(100)}, field: "PidsLimit"},
		{name: "restart policy", body: containerUpdateBody{RestartPolicy: RestartPolicy{Name: "always"}}, field: "RestartPolicy"},
		{name: "memory swap", body: containerUpdateBody{MemorySwap: 128 << 20}, field: "MemorySwap"},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			_, err := parseContainerUpdate(test.body)
			if err == nil || statusOf(err) != 501 || !strings.Contains(err.Error(), test.field) {
				t.Fatalf("parse error = %v, want 501 naming %s", err, test.field)
			}
		})
	}
}

func TestContainerUpdateRejectsInvalidSupportedValues(t *testing.T) {
	if _, err := parseContainerUpdate(containerUpdateBody{NanoCPUs: 1_234}); err == nil || statusOf(err) != 400 {
		t.Fatalf("sub-milli CPU error = %v, want 400", err)
	}
	if _, err := parseContainerUpdate(containerUpdateBody{Memory: -1}); err == nil || statusOf(err) != 400 {
		t.Fatalf("negative memory error = %v, want 400", err)
	}
	if _, err := parseContainerUpdate(containerUpdateBody{NanoCPUs: -1}); err == nil || statusOf(err) != 400 {
		t.Fatalf("negative CPU error = %v, want 400", err)
	}
}

func TestContainerUpdatePersistsWithoutPodForNextStart(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	record, stored := updateTestRecord(t, engine, "update-stopped", "update-stopped", HostConfig{})

	update, err := parseContainerUpdate(containerUpdateBody{NanoCPUs: 250_000_000, Memory: 64 << 20})
	if err != nil {
		t.Fatal(err)
	}
	current := record
	if err := engine.applyContainerUpdate(context.Background(), stored, &current, update); err != nil {
		t.Fatal(err)
	}
	if hasResizeAction(client) {
		t.Fatal("a stopped container has no Pod to resize")
	}
	if current.Config.HostConfig.NanoCPUs != 250_000_000 || current.Config.HostConfig.Memory != 64<<20 {
		t.Fatalf("updated record HostConfig = %+v", current.Config.HostConfig)
	}
	pod, err := engine.podSpec(context.Background(), current, false)
	if err != nil {
		t.Fatal(err)
	}
	workload := updateTestContainer(t, pod, workloadContainer)
	updateTestQuantity(t, workload.Resources.Limits, core.ResourceCPU, "250m")
	updateTestQuantity(t, workload.Resources.Limits, core.ResourceMemory, "64Mi")
}

func TestContainerUpdateSharedNetworkMemberOnly(t *testing.T) {
	engine, client, _ := newTestEngine(t, func(cfg *Config) { cfg.ShimImage = "busybox:1.37-musl" })
	owner, storedOwner := updateTestRecord(t, engine, "group-owner", "group-owner", HostConfig{
		NanoCPUs: 500_000_000, Memory: 128 << 20,
	})
	member := ContainerRecord{
		ID: "group-member", Name: "group-member", Created: time.Now().UTC().Add(time.Second),
		ImageRef: "docker.io/library/busybox:1.37", Command: []string{"sleep"}, Args: []string{"infinity"},
		Config: ContainerConfig{Image: "busybox:1.37"}, PodGroupOwnerID: owner.ID, MemberContainer: "member-group",
	}
	_ = storedOwner
	storedMember, err := engine.store(context.Background(), "container", member.Name, member)
	if err != nil {
		t.Fatal(err)
	}
	pod, err := engine.podSpecGroup(context.Background(), owner, []ContainerRecord{member}, false)
	if err != nil {
		t.Fatal(err)
	}
	pod.UID = types.UID("pod-" + owner.ID)
	pod.Status.PodIP = "10.0.0.42"
	pod.Status.Phase = core.PodRunning
	pod.Status.QOSClass = computePodQOS(pod)
	pod.Status.ContainerStatuses = []core.ContainerStatus{
		{Name: workloadContainer, State: core.ContainerState{Running: &core.ContainerStateRunning{StartedAt: meta.Now()}}},
		{Name: member.MemberContainer, State: core.ContainerState{Running: &core.ContainerStateRunning{StartedAt: meta.Now()}}},
		{Name: gateContainer, State: core.ContainerState{Running: &core.ContainerStateRunning{StartedAt: meta.Now()}}},
	}
	created, err := client.CoreV1().Pods(engine.namespace).Create(context.Background(), pod, meta.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	ownerWorkload := *updateTestContainer(t, created, workloadContainer)
	gate := *updateTestContainer(t, created, gateContainer)

	update, err := parseContainerUpdate(containerUpdateBody{NanoCPUs: 250_000_000, Memory: 64 << 20})
	if err != nil {
		t.Fatal(err)
	}
	current := member
	if err := engine.applyContainerUpdate(context.Background(), storedMember, &current, update); err != nil {
		t.Fatal(err)
	}
	resized, err := client.CoreV1().Pods(engine.namespace).Get(context.Background(), pod.Name, meta.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if resized.UID != pod.UID {
		t.Fatalf("resize replaced the Pod UID %s with %s", pod.UID, resized.UID)
	}
	memberContainer := updateTestContainer(t, resized, member.MemberContainer)
	updateTestQuantity(t, memberContainer.Resources.Limits, core.ResourceCPU, "250m")
	updateTestQuantity(t, memberContainer.Resources.Limits, core.ResourceMemory, "64Mi")
	if resizedOwner := updateTestContainer(t, resized, workloadContainer); resizedOwner.Resources.Limits.Cpu().Cmp(*ownerWorkload.Resources.Limits.Cpu()) != 0 {
		t.Fatal("member update changed the owner workload resources")
	}
	if resizedGate := updateTestContainer(t, resized, gateContainer); resizedGate.Resources.Limits.Memory().Cmp(*gate.Resources.Limits.Memory()) != 0 {
		t.Fatal("member update changed the gate helper resources")
	}
	if current.Config.HostConfig.NanoCPUs != 250_000_000 || current.Config.HostConfig.Memory != 64<<20 {
		t.Fatalf("member record HostConfig = %+v", current.Config.HostConfig)
	}
	persistedOwner, err := engine.getRecord(context.Background(), "container", owner.Name)
	if err != nil {
		t.Fatal(err)
	}
	var decodedOwner ContainerRecord
	if err := json.Unmarshal([]byte(persistedOwner.Data["record"]), &decodedOwner); err != nil {
		t.Fatal(err)
	}
	if decodedOwner.Config.HostConfig.NanoCPUs != 500_000_000 {
		t.Fatal("member update changed the owner record")
	}
}

func TestContainerUpdateRouteRejectsUnsupportedFieldWithoutChangingState(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	record, _ := updateTestRecord(t, engine, "update-route", "update-route", HostConfig{
		NanoCPUs: 500_000_000, Memory: 96 << 20,
	})
	pod := updateTestPod(t, engine, client, record)
	engine.systemRoutes()

	request := httptest.NewRequest(http.MethodPost, "/containers/"+record.Name+"/update", strings.NewReader(`{"NanoCpus":250000000,"CpuShares":512}`))
	response := httptest.NewRecorder()
	engine.mux.ServeHTTP(response, request)
	if response.Code != http.StatusNotImplemented {
		t.Fatalf("status = %d, want 501", response.Code)
	}
	if !strings.Contains(response.Body.String(), "CpuShares") {
		t.Fatalf("response does not name the unsupported field: %s", response.Body.String())
	}
	if hasResizeAction(client) {
		t.Fatal("unsupported field caused a partial resize")
	}
	resized, err := client.CoreV1().Pods(engine.namespace).Get(context.Background(), pod.Name, meta.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	updateTestQuantity(t, updateTestContainer(t, resized, workloadContainer).Resources.Limits, core.ResourceCPU, "500m")
}

func TestPodSpecAppliesSupportedResourcesAtCreation(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	record := ContainerRecord{
		ID: "create-resources", Name: "create-resources", Created: time.Now().UTC(),
		ImageRef: "docker.io/library/busybox:1.37", Command: []string{"true"},
		Config: ContainerConfig{Image: "busybox:1.37", HostConfig: HostConfig{NanoCPUs: 250_000_000, Memory: 64 << 20}},
	}
	pod, err := engine.podSpec(context.Background(), record, false)
	if err != nil {
		t.Fatal(err)
	}
	workload := updateTestContainer(t, pod, workloadContainer)
	updateTestQuantity(t, workload.Resources.Requests, core.ResourceCPU, "250m")
	updateTestQuantity(t, workload.Resources.Limits, core.ResourceCPU, "250m")
	updateTestQuantity(t, workload.Resources.Requests, core.ResourceMemory, "64Mi")
	updateTestQuantity(t, workload.Resources.Limits, core.ResourceMemory, "64Mi")
	if qos := computePodQOS(pod); qos != core.PodQOSGuaranteed {
		t.Fatalf("QoS = %s, want Guaranteed", qos)
	}
}

func TestComputePodQOS(t *testing.T) {
	cpu := resource.MustParse("250m")
	memory := resource.MustParse("64Mi")
	besteffort := &core.Pod{}
	if got := computePodQOS(besteffort); got != core.PodQOSBestEffort {
		t.Fatalf("empty Pod QoS = %s", got)
	}
	burstable := &core.Pod{Spec: core.PodSpec{Containers: []core.Container{{
		Name: "c",
		Resources: core.ResourceRequirements{
			Requests: core.ResourceList{core.ResourceCPU: cpu},
		},
	}}}}
	if got := computePodQOS(burstable); got != core.PodQOSBurstable {
		t.Fatalf("request-only Pod QoS = %s", got)
	}
	guaranteed := &core.Pod{Spec: core.PodSpec{Containers: []core.Container{{
		Name: "c",
		Resources: core.ResourceRequirements{
			Requests: core.ResourceList{core.ResourceCPU: cpu, core.ResourceMemory: memory},
			Limits:   core.ResourceList{core.ResourceCPU: cpu, core.ResourceMemory: memory},
		},
	}}}}
	if got := computePodQOS(guaranteed); got != core.PodQOSGuaranteed {
		t.Fatalf("matching requests/limits Pod QoS = %s", got)
	}
}
