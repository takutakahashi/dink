package engine

import (
	"context"
	"encoding/json"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
)

// groupGateRuntime models the gate helper and the member-side state machine.
// The real helper writes files in the gate volume; these tests only need the
// externally visible transitions and to record the UID used for every exec.
type groupGateRuntime struct {
	mu        sync.Mutex
	state     string
	exitCode  int
	autoReady bool
	requests  []ExecRequest
}

func (r *groupGateRuntime) Logs(context.Context, string, types.UID, string, LogOptions) (io.ReadCloser, error) {
	return io.NopCloser(strings.NewReader("")), nil
}

func (r *groupGateRuntime) Attach(context.Context, AttachRequest) error { return nil }

func (r *groupGateRuntime) Exec(_ context.Context, request ExecRequest) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.requests = append(r.requests, request)
	if request.Container != gateContainer {
		return 0, nil
	}
	script := strings.Join(request.Command, " ")
	switch {
	case strings.Contains(script, "printf 'exit '"):
		if r.state == "starting" && r.autoReady {
			r.state = "ready"
			r.autoReady = false
		}
		if r.state == "exit" {
			_, _ = io.WriteString(request.Stdout, "exit "+strconvItoa(r.exitCode)+"\n")
			return 0, nil
		}
		_, _ = io.WriteString(request.Stdout, r.state+"\n")
		return 0, nil
	case strings.Contains(script, ": > ") && strings.Contains(script, ".marker"):
		r.state = "starting"
		r.autoReady = true
		return 0, nil
	case strings.Contains(script, "rm -f ") && strings.Contains(script, ".marker"):
		r.state = "exit"
		r.exitCode = 10
		return 0, nil
	default:
		return 0, nil
	}
}

func (r *groupGateRuntime) setState(state string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.state = state
}

func strconvItoa(value int) string {
	if value == 0 {
		return "0"
	}
	negative := value < 0
	if negative {
		value = -value
	}
	var digits [20]byte
	i := len(digits)
	for value > 0 {
		i--
		digits[i] = byte('0' + value%10)
		value /= 10
	}
	if negative {
		i--
		digits[i] = '-'
	}
	return string(digits[i:])
}

func TestGroupShimUsesConsistentMarkerBase(t *testing.T) {
	for _, required := range []string{
		`base="$1"`,
		`marker="$base.marker"`,
		`"$base.ready"`,
		`"$base.exit"`,
		`"$base.pid"`,
		`"$base.kill"`,
	} {
		if !strings.Contains(groupShimScript, required) {
			t.Fatalf("shim is missing marker-base contract %q:\n%s", required, groupShimScript)
		}
	}
	if strings.Contains(groupShimScript, `marker="$1"`) {
		t.Fatal("shim waits on the member base path instead of <base>.marker")
	}
}

func TestGroupPodSplitsReadOnlyToolsFromWritableMemberState(t *testing.T) {
	engine, _, _ := newTestEngine(t, func(cfg *Config) { cfg.ShimImage = "busybox:1.37-musl" })
	owner := ContainerRecord{
		ID: "owner-group-mounts", Name: "owner", Created: time.Now().UTC(),
		ImageRef: "docker.io/library/busybox:1.37-musl", Command: []string{"true"},
		Config: ContainerConfig{Image: "busybox:1.37-musl"},
	}
	member := ContainerRecord{
		ID: "member-group-mounts", Name: "peer", Created: time.Now().UTC(),
		ImageRef: "docker.io/library/busybox:1.37-musl", Command: []string{"sleep"}, Args: []string{"infinity"},
		Config:          ContainerConfig{Image: "busybox:1.37-musl"},
		PodGroupOwnerID: owner.ID, MemberContainer: "member-peer",
	}
	pod, err := engine.podSpecGroup(context.Background(), owner, []ContainerRecord{member}, false)
	if err != nil {
		t.Fatal(err)
	}
	var workload *core.Container
	for i := range pod.Spec.Containers {
		if pod.Spec.Containers[i].Name == member.MemberContainer {
			workload = &pod.Spec.Containers[i]
		}
	}
	if workload == nil {
		t.Fatal("group member container was not added to the owner Pod")
	}
	if len(workload.Command) < 3 || workload.Command[0] != gateToolsPath+"/busybox" || workload.Command[1] != "sh" {
		t.Fatalf("member must invoke the bundled static BusyBox explicitly, got %v", workload.Command)
	}
	var tools, state *core.VolumeMount
	for i := range workload.VolumeMounts {
		switch workload.VolumeMounts[i].MountPath {
		case gateToolsPath:
			tools = &workload.VolumeMounts[i]
		case gateMemberStatePath:
			state = &workload.VolumeMounts[i]
		}
	}
	if tools == nil || !tools.ReadOnly || tools.SubPath != "tools" {
		t.Fatalf("staged tools must be a read-only subPath mount: %#v", tools)
	}
	if state == nil || state.ReadOnly || state.SubPath != "state/"+member.MemberContainer {
		t.Fatalf("member state must be a writable per-member subPath mount: %#v", state)
	}
	var stage, gate *core.Container
	for i := range pod.Spec.InitContainers {
		if pod.Spec.InitContainers[i].Name == gateStageContainer {
			stage = &pod.Spec.InitContainers[i]
		}
	}
	for i := range pod.Spec.Containers {
		if pod.Spec.Containers[i].Name == gateContainer {
			gate = &pod.Spec.Containers[i]
		}
	}
	if stage == nil || len(stage.Args) == 0 || !strings.Contains(stage.Args[0], "state/"+member.MemberContainer) {
		t.Fatalf("stage init container did not create member state: %#v", stage)
	}
	if gate == nil || len(gate.VolumeMounts) != 1 || gate.VolumeMounts[0].ReadOnly {
		t.Fatalf("gate helper must have a writable admin mount: %#v", gate)
	}
}

func TestGroupMemberRunningRequiresReadyAcknowledgement(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	_, member, pod := groupTestRecords(t, engine, client)
	runtime := &groupGateRuntime{state: "starting"}
	engine.runtime = runtime
	state := engine.stateFor(context.Background(), member, pod)
	if state.Running || state.Status == "running" {
		t.Fatalf("starting gate was exposed as running: %#v", state)
	}
	runtime.setState("ready")
	state = engine.stateFor(context.Background(), member, pod)
	if !state.Running || state.Status != "running" {
		t.Fatalf("ready gate was not exposed as running: %#v", state)
	}
}

func TestGroupRejectsDynamicJoinAfterOwnerPodExists(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	_, _, _ = groupTestRecords(t, engine, client)
	cfg := ContainerConfig{HostConfig: HostConfig{NetworkMode: "container:owner"}}
	if _, err := engine.resolveSharedNetworkOwner(context.Background(), &cfg); err == nil || statusOf(err) != 409 {
		t.Fatalf("dynamic join after Pod creation returned %v, want 409", err)
	} else if !strings.Contains(err.Error(), "dynamic joins are not supported") {
		t.Fatalf("dynamic-join rejection was not explicit: %v", err)
	}
}

func TestGroupMemberLifecycleUsesCurrentOwnerPodUID(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	owner, member, pod := groupTestRecords(t, engine, client)
	runtime := &groupGateRuntime{state: "stopped"}
	engine.runtime = runtime
	memberRecord, err := engine.getRecord(context.Background(), "container", member.Name)
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.startGroupMember(context.Background(), memberRecord, member); err != nil {
		t.Fatal(err)
	}
	runtime.mu.Lock()
	requests := append([]ExecRequest{}, runtime.requests...)
	runtime.mu.Unlock()
	if len(requests) == 0 {
		t.Fatal("member lifecycle did not execute a gate operation")
	}
	for _, request := range requests {
		if request.PodUID != pod.UID {
			t.Fatalf("gate operation used pod UID %q, want %q", request.PodUID, pod.UID)
		}
		if request.Container != gateContainer {
			t.Fatalf("gate operation targeted container %q", request.Container)
		}
	}
	updated, err := engine.getRecord(context.Background(), "container", member.Name)
	if err != nil {
		t.Fatal(err)
	}
	var started ContainerRecord
	if err := json.Unmarshal([]byte(updated.Data["record"]), &started); err != nil {
		t.Fatal(err)
	}
	if !started.GateStarted {
		t.Fatal("member start was not recorded after the gate acknowledged readiness")
	}
	if state := engine.stateFor(context.Background(), started, pod); !state.Running {
		t.Fatalf("member did not report running after start: %#v", state)
	}
	if err := engine.stopGroupMember(context.Background(), updated, started, int64Ptr(10)); err != nil {
		t.Fatal(err)
	}
	if _, err := client.CoreV1().Pods(engine.namespace).Get(context.Background(), pod.Name, meta.GetOptions{}); err != nil {
		t.Fatalf("stopping a peer removed the owner Pod: %v", err)
	}
	if err := client.CoreV1().Pods(engine.namespace).Delete(context.Background(), pod.Name, meta.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := engine.startGroupMember(context.Background(), updated, started); err == nil || statusOf(err) != 409 {
		t.Fatalf("member restart without a live owner Pod generation returned %v, want 409", err)
	}
	_ = owner
}

func groupTestRecords(t *testing.T, engine *Engine, client *fake.Clientset) (ContainerRecord, ContainerRecord, *core.Pod) {
	t.Helper()
	owner := ContainerRecord{
		ID: "owner-network-mode", Name: "owner", Created: time.Now().UTC(),
		ImageRef: "docker.io/library/busybox:1.37", Command: []string{"sleep"}, Args: []string{"infinity"},
		Config: ContainerConfig{Image: "busybox:1.37"}, Networks: []networkAttachment{{Name: "bridge", ID: engine.defaultNetworkID()}},
	}
	member := ContainerRecord{
		ID: "member-network-mode", Name: "peer", Created: time.Now().UTC().Add(time.Second),
		ImageRef: "docker.io/library/busybox:1.37", Command: []string{"sleep"}, Args: []string{"infinity"},
		Config: ContainerConfig{Image: "busybox:1.37"}, Networks: append([]networkAttachment{}, owner.Networks...),
		PodGroupOwnerID: owner.ID, MemberContainer: "member-peer",
	}
	if _, err := engine.store(context.Background(), "container", owner.Name, owner); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.store(context.Background(), "container", member.Name, member); err != nil {
		t.Fatal(err)
	}
	pod := &core.Pod{ObjectMeta: engine.metadata("pod", owner.ID)}
	pod.UID = types.UID("owner-pod-uid")
	pod.Labels[containerLabel] = shortID(owner.ID)
	pod.Spec.Containers = []core.Container{{Name: workloadContainer}, {Name: member.MemberContainer}}
	pod.Status.PodIP = "10.0.0.42"
	pod.Status.Phase = core.PodRunning
	pod.Status.ContainerStatuses = []core.ContainerStatus{
		{Name: workloadContainer, State: core.ContainerState{Running: &core.ContainerStateRunning{StartedAt: meta.Now()}}},
		{Name: member.MemberContainer, State: core.ContainerState{Running: &core.ContainerStateRunning{StartedAt: meta.Now()}}},
	}
	if _, err := client.CoreV1().Pods(engine.namespace).Create(context.Background(), pod, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	return owner, member, pod
}
