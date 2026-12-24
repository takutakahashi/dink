package engine

import (
	"context"
	"errors"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	k8stesting "k8s.io/client-go/testing"
)

func autoRemovePod(engine *Engine, c ContainerRecord, uid types.UID, terminated bool) *core.Pod {
	pod := &core.Pod{ObjectMeta: engine.metadata("pod", c.ID)}
	pod.UID = uid
	pod.Labels[containerLabel] = shortID(c.ID)
	if terminated {
		pod.Status.Phase = core.PodSucceeded
		pod.Status.ContainerStatuses = []core.ContainerStatus{
			{Name: workloadContainer, State: core.ContainerState{Terminated: &core.ContainerStateTerminated{ExitCode: 0}}},
		}
	}
	return pod
}

func TestFinishAutoRemoveDeletesOwnedTerminatedPodAndRecord(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	c := ContainerRecord{
		ID: "auto-remove-id", Name: "auto-remove", Created: time.Now().UTC(),
		Config: ContainerConfig{Image: "busybox:1.37"}, AutoRemove: true, StartGeneration: 1,
	}
	if _, err := engine.store(context.Background(), "container", c.Name, c); err != nil {
		t.Fatal(err)
	}
	pod := autoRemovePod(engine, c, types.UID("pod-uid-1"), true)
	if _, err := client.CoreV1().Pods(engine.namespace).Create(context.Background(), pod, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	if err := engine.finishAutoRemove(context.Background(), pod, c.ID, 1); err != nil {
		t.Fatalf("finishAutoRemove: %v", err)
	}
	if _, err := client.CoreV1().Pods(engine.namespace).Get(context.Background(), pod.Name, meta.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("terminated Pod still exists after auto-remove: %v", err)
	}
	if _, _, err := engine.findContainer(context.Background(), c.ID); statusOf(err) != 404 {
		t.Fatalf("container record still exists after auto-remove: %v", err)
	}
}

func TestFinishAutoRemoveStaleGenerationLeavesRestartAlone(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	c := ContainerRecord{
		ID: "restarted-id", Name: "restarted", Created: time.Now().UTC(),
		Config: ContainerConfig{Image: "busybox:1.37"}, AutoRemove: true, StartGeneration: 2,
	}
	if _, err := engine.store(context.Background(), "container", c.Name, c); err != nil {
		t.Fatal(err)
	}
	oldPod := autoRemovePod(engine, c, types.UID("old-pod-uid"), true)
	// The restart replaced the Pod under the same deterministic name with a new UID.
	currentPod := autoRemovePod(engine, c, types.UID("new-pod-uid"), false)
	if _, err := client.CoreV1().Pods(engine.namespace).Create(context.Background(), currentPod, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	if err := engine.finishAutoRemove(context.Background(), oldPod, c.ID, 1); err != nil {
		t.Fatalf("finishAutoRemove stale generation: %v", err)
	}
	if _, err := client.CoreV1().Pods(engine.namespace).Get(context.Background(), currentPod.Name, meta.GetOptions{}); err != nil {
		t.Fatalf("restart Pod was removed by a stale auto-remove watcher: %v", err)
	}
	if _, _, err := engine.findContainer(context.Background(), c.ID); err != nil {
		t.Fatalf("restarted container record was removed by a stale watcher: %v", err)
	}
}

func TestFinishAutoRemoveRetriesRecordConflict(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	c := ContainerRecord{
		ID: "conflict-id", Name: "conflict", Created: time.Now().UTC(),
		Config: ContainerConfig{Image: "busybox:1.37"}, AutoRemove: true, StartGeneration: 1,
	}
	if _, err := engine.store(context.Background(), "container", c.Name, c); err != nil {
		t.Fatal(err)
	}
	pod := autoRemovePod(engine, c, types.UID("conflict-pod-uid"), true)
	if _, err := client.CoreV1().Pods(engine.namespace).Create(context.Background(), pod, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	fired := false
	client.PrependReactor("delete", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if fired {
			return false, nil, nil
		}
		fired = true
		return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "configmaps"}, action.(k8stesting.DeleteAction).GetName(), errors.New("resourceVersion changed"))
	})

	if err := engine.finishAutoRemove(context.Background(), pod, c.ID, 1); err != nil {
		t.Fatalf("finishAutoRemove after conflict: %v", err)
	}
	if !fired {
		t.Fatal("test did not force a ConfigMap conflict")
	}
	if _, _, err := engine.findContainer(context.Background(), c.ID); statusOf(err) != 404 {
		t.Fatalf("container record still exists after conflict retry: %v", err)
	}
}

func TestWaitForWorkloadExitRetriesGetErrors(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	gets := 0
	client.PrependReactor("get", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		gets++
		return true, nil, errors.New("apiserver temporarily unavailable")
	})
	pod := &core.Pod{ObjectMeta: engine.metadata("pod", "unreachable-id")}
	pod.UID = types.UID("unreachable-uid")
	ctx, cancel := context.WithTimeout(context.Background(), 700*time.Millisecond)
	defer cancel()
	if err := engine.waitForWorkloadExit(ctx, pod, workloadContainer); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waitForWorkloadExit returned %v, want context deadline after retrying", err)
	}
	if gets < 2 {
		t.Fatalf("waitForWorkloadExit made %d Get calls, want at least 2 retries", gets)
	}
}

func TestReconcileResumesAutoRemoveForTerminatedPod(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	c := ContainerRecord{
		ID: "resume-id", Name: "resume", Created: time.Now().UTC(),
		Config: ContainerConfig{Image: "busybox:1.37"}, AutoRemove: true, StartGeneration: 1,
	}
	if _, err := engine.store(context.Background(), "container", c.Name, c); err != nil {
		t.Fatal(err)
	}
	pod := autoRemovePod(engine, c, types.UID("resume-pod-uid"), true)
	if _, err := client.CoreV1().Pods(engine.namespace).Create(context.Background(), pod, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := engine.reconcile(context.Background()); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		_, podErr := client.CoreV1().Pods(engine.namespace).Get(context.Background(), pod.Name, meta.GetOptions{})
		_, _, recordErr := engine.findContainer(context.Background(), c.ID)
		if apierrors.IsNotFound(podErr) && statusOf(recordErr) == 404 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("reconcile did not resume auto-remove for a terminated Pod")
}

func TestReconcileCleansAutoRemoveRecordWithoutPod(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	c := ContainerRecord{
		ID: "orphan-id", Name: "orphan", Created: time.Now().UTC(),
		Config: ContainerConfig{Image: "busybox:1.37"}, AutoRemove: true, StartGeneration: 1,
	}
	if _, err := engine.store(context.Background(), "container", c.Name, c); err != nil {
		t.Fatal(err)
	}
	if err := engine.reconcile(context.Background()); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if _, _, err := engine.findContainer(context.Background(), c.ID); statusOf(err) != 404 {
		t.Fatalf("auto-remove record without a Pod was not cleaned up: %v", err)
	}
}
