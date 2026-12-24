package engine

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	k8stesting "k8s.io/client-go/testing"
)

func TestWaitFlushesHeadersBeforeContainerExits(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "container-wait", "wait-me", nil, "")
	pod := &core.Pod{ObjectMeta: engine.metadata("pod", container.ID)}
	pod.Labels[containerLabel] = shortID(container.ID)
	pod.Status.Phase = core.PodRunning
	pod.Status.ContainerStatuses = []core.ContainerStatus{{Name: workloadContainer}}
	pod.Status.ContainerStatuses[0].State.Running = &core.ContainerStateRunning{StartedAt: meta.Now()}
	if _, err := client.CoreV1().Pods(engine.namespace).Create(context.Background(), pod, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	engine.routes()
	server := httptest.NewServer(engine)
	defer server.Close()

	type waitResult struct {
		response *http.Response
		err      error
	}
	accepted := make(chan waitResult, 1)
	go func() {
		response, err := http.Post(server.URL+"/containers/wait-me/wait?condition=next-exit", "application/json", nil)
		accepted <- waitResult{response: response, err: err}
	}()

	var response *http.Response
	select {
	case result := <-accepted:
		if result.err != nil {
			t.Fatal(result.err)
		}
		response = result.response
	case <-time.After(2 * time.Second):
		t.Fatal("wait did not flush response headers while the container was running")
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("wait returned status %d", response.StatusCode)
	}
	if contentType := response.Header.Get("Content-Type"); contentType != "application/json" {
		t.Fatalf("wait returned content type %q", contentType)
	}

	body := make(chan string, 1)
	go func() {
		content, _ := io.ReadAll(response.Body)
		body <- string(content)
	}()
	select {
	case content := <-body:
		t.Fatalf("wait returned a body before the container exited: %q", content)
	case <-time.After(150 * time.Millisecond):
	}

	pod.Status.ContainerStatuses[0].State.Running = nil
	pod.Status.ContainerStatuses[0].State.Terminated = &core.ContainerStateTerminated{ExitCode: 7}
	if _, err := client.CoreV1().Pods(engine.namespace).UpdateStatus(context.Background(), pod, meta.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}

	select {
	case content := <-body:
		if !strings.Contains(content, `"StatusCode":7`) {
			t.Fatalf("wait returned an unexpected result: %q", content)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("wait did not complete after the container exited")
	}
}

func TestWaitPollingUsesDirectRecordGet(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "container-wait-poll", "wait-poll", nil, "")
	pod := &core.Pod{ObjectMeta: engine.metadata("pod", container.ID)}
	pod.Labels[containerLabel] = shortID(container.ID)
	pod.Status.Phase = core.PodRunning
	pod.Status.ContainerStatuses = []core.ContainerStatus{{Name: workloadContainer}}
	pod.Status.ContainerStatuses[0].State.Running = &core.ContainerStateRunning{StartedAt: meta.Now()}
	if _, err := client.CoreV1().Pods(engine.namespace).Create(context.Background(), pod, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	var lists, recordGets atomic.Int64
	client.PrependReactor("list", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		lists.Add(1)
		return false, nil, nil
	})
	client.PrependReactor("get", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		recordGets.Add(1)
		return false, nil, nil
	})

	engine.routes()
	server := httptest.NewServer(engine)
	defer server.Close()

	response, err := http.Post(server.URL+"/containers/wait-poll/wait?condition=next-exit", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("wait returned status %d", response.StatusCode)
	}

	// findContainer performs the one accepted-wait List. While the wait is
	// blocked, polling must use the stable ConfigMap name rather than rescan
	// every container record under client-go's rate limiter.
	acceptedLists := lists.Load()
	time.Sleep(650 * time.Millisecond)
	if got := lists.Load(); got != acceptedLists {
		t.Fatalf("wait polling issued %d ConfigMap List calls after acceptance", got-acceptedLists)
	}
	if got := recordGets.Load(); got < 2 {
		t.Fatalf("wait polling issued %d direct ConfigMap Get calls, want at least 2", got)
	}

	pod.Status.Phase = core.PodSucceeded
	pod.Status.ContainerStatuses[0].State = core.ContainerState{Terminated: &core.ContainerStateTerminated{ExitCode: 11}}
	if _, err := client.CoreV1().Pods(engine.namespace).UpdateStatus(context.Background(), pod, meta.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	content, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(content), `"StatusCode":11`) {
		t.Fatalf("wait returned an unexpected result: %q", content)
	}
}

func TestFindContainerRecordByObjectNameRejectsReplacement(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "container-record-reuse", "record-reuse", nil, "")
	record, _, err := engine.findContainer(context.Background(), container.ID)
	if err != nil {
		t.Fatal(err)
	}
	replacement := container
	replacement.ID = "replacement-container-id"
	if err := engine.updateRecord(context.Background(), record, replacement); err != nil {
		t.Fatal(err)
	}
	if _, _, err := engine.findContainerRecordByObjectName(context.Background(), record.Name, container.ID); statusOf(err) != 404 {
		t.Fatalf("replaced record lookup returned %v, want 404", err)
	}
}

func TestRetainedExitKeyedByIDAndGeneration(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	engine.rememberExit("retained-id", 2, 23)
	if code, ok := engine.retainedExit("retained-id", 2); !ok || code != 23 {
		t.Fatalf("retainedExit returned (%d,%v), want (23,true)", code, ok)
	}
	if _, ok := engine.retainedExit("retained-id", 1); ok {
		t.Fatal("retainedExit matched a different start generation")
	}
	if _, ok := engine.retainedExit("retained-id-other", 2); ok {
		t.Fatal("retainedExit matched a different container ID")
	}
	engine.rememberExit("retained-id", 3, 31)
	if code, ok := engine.retainedExitForID("retained-id"); !ok || code != 31 {
		t.Fatalf("retainedExitForID returned (%d,%v), want latest (31,true)", code, ok)
	}
}

func TestWaitReturnsRetainedExitWhenAutoRemoveDeletesRecord(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	c := ContainerRecord{
		ID: "auto-wait-id", Name: "wait-rm", Created: time.Now().UTC(),
		Config: ContainerConfig{Image: "busybox:1.37"}, AutoRemove: true, StartGeneration: 3,
	}
	if _, err := engine.store(context.Background(), "container", c.Name, c); err != nil {
		t.Fatal(err)
	}
	pod := &core.Pod{ObjectMeta: engine.metadata("pod", c.ID)}
	pod.UID = types.UID("auto-wait-pod-uid")
	pod.Labels[containerLabel] = shortID(c.ID)
	pod.Status.Phase = core.PodRunning
	pod.Status.ContainerStatuses = []core.ContainerStatus{{Name: workloadContainer, State: core.ContainerState{Running: &core.ContainerStateRunning{StartedAt: meta.Now()}}}}
	if _, err := client.CoreV1().Pods(engine.namespace).Create(context.Background(), pod, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	engine.routes()
	server := httptest.NewServer(engine)
	defer server.Close()

	type waitResult struct {
		response *http.Response
		err      error
	}
	accepted := make(chan waitResult, 1)
	go func() {
		response, err := http.Post(server.URL+"/containers/wait-rm/wait?condition=next-exit", "application/json", nil)
		accepted <- waitResult{response: response, err: err}
	}()
	var response *http.Response
	select {
	case result := <-accepted:
		if result.err != nil {
			t.Fatal(result.err)
		}
		response = result.response
	case <-time.After(2 * time.Second):
		t.Fatal("wait did not flush response headers while the container was running")
	}
	defer response.Body.Close()

	pod.Status.Phase = core.PodSucceeded
	pod.Status.ContainerStatuses[0].State = core.ContainerState{Terminated: &core.ContainerStateTerminated{ExitCode: 23}}
	if _, err := client.CoreV1().Pods(engine.namespace).UpdateStatus(context.Background(), pod, meta.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	updated, err := client.CoreV1().Pods(engine.namespace).Get(context.Background(), pod.Name, meta.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	// finishAutoRemove retains the exit status before deleting the record and
	// Pod, which is the race that previously made wait report zero.
	if err := engine.finishAutoRemove(context.Background(), updated, c.ID, c.StartGeneration); err != nil {
		t.Fatalf("finishAutoRemove: %v", err)
	}
	if _, _, err := engine.findContainer(context.Background(), c.ID); statusOf(err) != 404 {
		t.Fatalf("auto-remove did not delete the record: %v", err)
	}

	body := make(chan string, 1)
	go func() {
		content, _ := io.ReadAll(response.Body)
		body <- string(content)
	}()
	select {
	case content := <-body:
		if !strings.Contains(content, `"StatusCode":23`) {
			t.Fatalf("wait after auto-remove returned %q, want StatusCode 23", content)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("wait did not complete after auto-remove deleted the record")
	}
}

func TestRemovedWaitRegisteredOnCreatedGetsLaterGenerationExit(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	c := ContainerRecord{
		ID: "removed-created-id", Name: "wait-removed-created", Created: time.Now().UTC(),
		Config: ContainerConfig{Image: "busybox:1.37"}, AutoRemove: true,
	}
	if _, err := engine.store(context.Background(), "container", c.Name, c); err != nil {
		t.Fatal(err)
	}
	engine.routes()
	server := httptest.NewServer(engine)
	defer server.Close()

	response, err := http.Post(server.URL+"/containers/wait-removed-created/wait?condition=removed", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("removed wait returned status %d", response.StatusCode)
	}
	body := make(chan string, 1)
	go func() {
		content, _ := io.ReadAll(response.Body)
		body <- string(content)
	}()
	select {
	case content := <-body:
		t.Fatalf("removed wait returned before start/removal: %q", content)
	case <-time.After(200 * time.Millisecond):
	}

	record, current, err := engine.findContainer(context.Background(), c.ID)
	if err != nil {
		t.Fatal(err)
	}
	current.StartGeneration = 1
	if err := engine.updateRecord(context.Background(), record, current); err != nil {
		t.Fatal(err)
	}
	pod := &core.Pod{ObjectMeta: engine.metadata("pod", c.ID)}
	pod.UID = types.UID("removed-created-pod-uid")
	pod.Labels[containerLabel] = shortID(c.ID)
	pod.Status.Phase = core.PodSucceeded
	pod.Status.ContainerStatuses = []core.ContainerStatus{{Name: workloadContainer, State: core.ContainerState{Terminated: &core.ContainerStateTerminated{ExitCode: 23}}}}
	if _, err := client.CoreV1().Pods(engine.namespace).Create(context.Background(), pod, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := engine.finishAutoRemove(context.Background(), pod, c.ID, current.StartGeneration); err != nil {
		t.Fatalf("finishAutoRemove: %v", err)
	}

	select {
	case content := <-body:
		if !strings.Contains(content, `"StatusCode":23`) {
			t.Fatalf("removed wait returned %q, want StatusCode 23", content)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("removed wait did not complete after auto-remove")
	}
}

func TestRemovedWaitPrefersLatestRetainedGeneration(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	c := ContainerRecord{
		ID: "removed-latest-id", Name: "wait-removed-latest", Created: time.Now().UTC(),
		Config: ContainerConfig{Image: "busybox:1.37"}, AutoRemove: true, StartGeneration: 1,
	}
	record, err := engine.store(context.Background(), "container", c.Name, c)
	if err != nil {
		t.Fatal(err)
	}
	engine.routes()
	server := httptest.NewServer(engine)
	defer server.Close()

	response, err := http.Post(server.URL+"/containers/wait-removed-latest/wait?condition=removed", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body := make(chan string, 1)
	go func() {
		content, _ := io.ReadAll(response.Body)
		body <- string(content)
	}()
	select {
	case content := <-body:
		t.Fatalf("removed wait returned before removal: %q", content)
	case <-time.After(200 * time.Millisecond):
	}
	// Two retained generations for one ID: a stale baseline tombstone and the
	// latest terminal result. The removed condition must report the latest.
	engine.rememberExit(c.ID, 1, 11)
	engine.rememberExit(c.ID, 2, 22)
	if err := engine.removeRecord(context.Background(), record); err != nil {
		t.Fatal(err)
	}
	select {
	case content := <-body:
		if !strings.Contains(content, `"StatusCode":22`) {
			t.Fatalf("removed wait returned %q, want latest StatusCode 22", content)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("removed wait did not complete after removal")
	}
}

func TestWaitOnAlreadyRemovedContainerStillReturnsNotFound(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	c := ContainerRecord{
		ID: "removed-wait-id", Name: "wait-removed", Created: time.Now().UTC(),
		Config: ContainerConfig{Image: "busybox:1.37"}, AutoRemove: true, StartGeneration: 1,
	}
	if _, err := engine.store(context.Background(), "container", c.Name, c); err != nil {
		t.Fatal(err)
	}
	pod := &core.Pod{ObjectMeta: engine.metadata("pod", c.ID)}
	pod.UID = types.UID("removed-wait-pod-uid")
	pod.Labels[containerLabel] = shortID(c.ID)
	pod.Status.Phase = core.PodSucceeded
	pod.Status.ContainerStatuses = []core.ContainerStatus{{Name: workloadContainer, State: core.ContainerState{Terminated: &core.ContainerStateTerminated{ExitCode: 23}}}}
	if _, err := client.CoreV1().Pods(engine.namespace).Create(context.Background(), pod, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := engine.finishAutoRemove(context.Background(), pod, c.ID, c.StartGeneration); err != nil {
		t.Fatalf("finishAutoRemove: %v", err)
	}

	engine.routes()
	server := httptest.NewServer(engine)
	defer server.Close()
	response, err := http.Post(server.URL+"/containers/wait-removed/wait?condition=next-exit", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusNotFound {
		t.Fatalf("fresh wait on a removed container returned %d, want 404", response.StatusCode)
	}
}

func TestWaitErrorsWhenRecordVanishesWithoutRetainedExit(t *testing.T) {
	for _, condition := range []string{"next-exit", "removed"} {
		t.Run(condition, func(t *testing.T) {
			engine, client, _ := newTestEngine(t, nil)
			containerID := "vanish-" + condition
			name := "wait-vanish-" + condition
			c := ContainerRecord{ID: containerID, Name: name, Created: time.Now().UTC(), Config: ContainerConfig{Image: "busybox:1.37"}}
			if _, err := engine.store(context.Background(), "container", c.Name, c); err != nil {
				t.Fatal(err)
			}
			pod := &core.Pod{ObjectMeta: engine.metadata("pod", c.ID)}
			pod.UID = types.UID("vanish-pod-uid-" + condition)
			pod.Labels[containerLabel] = shortID(c.ID)
			pod.Status.Phase = core.PodRunning
			pod.Status.ContainerStatuses = []core.ContainerStatus{{Name: workloadContainer, State: core.ContainerState{Running: &core.ContainerStateRunning{StartedAt: meta.Now()}}}}
			if _, err := client.CoreV1().Pods(engine.namespace).Create(context.Background(), pod, meta.CreateOptions{}); err != nil {
				t.Fatal(err)
			}

			engine.routes()
			server := httptest.NewServer(engine)
			defer server.Close()
			response, err := http.Post(server.URL+"/containers/"+name+"/wait?condition="+condition, "application/json", nil)
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()

			record, _, err := engine.findContainer(context.Background(), c.ID)
			if err != nil {
				t.Fatal(err)
			}
			if err := engine.removeRecord(context.Background(), record); err != nil {
				t.Fatal(err)
			}

			body := make(chan string, 1)
			go func() {
				content, _ := io.ReadAll(response.Body)
				body <- string(content)
			}()
			select {
			case content := <-body:
				if !strings.Contains(content, `"Error"`) || !strings.Contains(content, `"Message"`) {
					t.Fatalf("wait on vanished record returned %q, want an error instead of a zero exit", content)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("wait did not complete after the record vanished")
			}
		})
	}
}

func TestWaitNotRunningReturnsImmediatelyForCreatedContainer(t *testing.T) {
	for _, query := range []string{"", "?condition=not-running"} {
		t.Run(query, func(t *testing.T) {
			engine, _, _ := newTestEngine(t, nil)
			c := engine.testContainer(t, "created-wait-id", "wait-created", nil, "")
			engine.routes()
			server := httptest.NewServer(engine)
			defer server.Close()

			client := &http.Client{Timeout: 3 * time.Second}
			response, err := client.Post(server.URL+"/containers/"+c.Name+"/wait"+query, "application/json", nil)
			if err != nil {
				t.Fatalf("wait on a created container did not return: %v", err)
			}
			defer response.Body.Close()
			if response.StatusCode != http.StatusOK {
				t.Fatalf("wait on a created container returned %d, want 200", response.StatusCode)
			}
			content, err := io.ReadAll(response.Body)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(string(content), `"StatusCode":0`) {
				t.Fatalf("wait on a created container returned %q, want StatusCode 0", content)
			}
		})
	}
}

func TestWaitNotRunningBlocksWhileRunningAndReturnsExitCode(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	c := engine.testContainer(t, "running-wait-id", "wait-running", nil, "")
	pod := &core.Pod{ObjectMeta: engine.metadata("pod", c.ID)}
	pod.UID = types.UID("running-wait-pod-uid")
	pod.Labels[containerLabel] = shortID(c.ID)
	pod.Status.Phase = core.PodRunning
	pod.Status.ContainerStatuses = []core.ContainerStatus{{Name: workloadContainer, State: core.ContainerState{Running: &core.ContainerStateRunning{StartedAt: meta.Now()}}}}
	if _, err := client.CoreV1().Pods(engine.namespace).Create(context.Background(), pod, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	engine.routes()
	server := httptest.NewServer(engine)
	defer server.Close()

	response, err := http.Post(server.URL+"/containers/"+c.Name+"/wait", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("wait returned status %d", response.StatusCode)
	}

	body := make(chan string, 1)
	go func() {
		content, _ := io.ReadAll(response.Body)
		body <- string(content)
	}()
	select {
	case content := <-body:
		t.Fatalf("not-running wait returned before the container exited: %q", content)
	case <-time.After(150 * time.Millisecond):
	}

	pod.Status.ContainerStatuses[0].State = core.ContainerState{Terminated: &core.ContainerStateTerminated{ExitCode: 5}}
	if _, err := client.CoreV1().Pods(engine.namespace).UpdateStatus(context.Background(), pod, meta.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	select {
	case content := <-body:
		if !strings.Contains(content, `"StatusCode":5`) {
			t.Fatalf("wait returned %q, want StatusCode 5", content)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("wait did not return after the container exited")
	}
}

func TestWaitNextExitDoesNotReturnAlreadyExitedStatus(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	c := engine.testContainer(t, "already-exited-id", "wait-next-exit", nil, "")
	record, current, err := engine.findContainer(context.Background(), c.ID)
	if err != nil {
		t.Fatal(err)
	}
	current.StartGeneration = 1
	current.Stopped = &ContainerState{Status: "exited", ExitCode: 7, Running: false}
	if err := engine.updateRecord(context.Background(), record, current); err != nil {
		t.Fatal(err)
	}

	engine.routes()
	server := httptest.NewServer(engine)
	defer server.Close()

	type waitResult struct {
		response *http.Response
		err      error
	}
	accepted := make(chan waitResult, 1)
	go func() {
		response, err := http.Post(server.URL+"/containers/wait-next-exit/wait?condition=next-exit", "application/json", nil)
		accepted <- waitResult{response: response, err: err}
	}()

	var response *http.Response
	select {
	case result := <-accepted:
		if result.err != nil {
			t.Fatal(result.err)
		}
		response = result.response
	case <-time.After(2 * time.Second):
		t.Fatal("wait did not accept the request")
	}
	defer response.Body.Close()

	body := make(chan string, 1)
	go func() {
		content, _ := io.ReadAll(response.Body)
		body <- string(content)
	}()
	select {
	case content := <-body:
		t.Fatalf("next-exit returned the previous exit status immediately: %q", content)
	case <-time.After(350 * time.Millisecond):
	}

	record, current, err = engine.findContainer(context.Background(), c.ID)
	if err != nil {
		t.Fatal(err)
	}
	current.StartGeneration = 2
	current.Stopped = nil
	if err := engine.updateRecord(context.Background(), record, current); err != nil {
		t.Fatal(err)
	}
	pod := &core.Pod{ObjectMeta: engine.metadata("pod", c.ID)}
	pod.UID = types.UID("next-exit-new-pod-uid")
	pod.Labels[containerLabel] = shortID(c.ID)
	pod.Status.Phase = core.PodRunning
	pod.Status.ContainerStatuses = []core.ContainerStatus{{Name: workloadContainer, State: core.ContainerState{Running: &core.ContainerStateRunning{StartedAt: meta.Now()}}}}
	if _, err := client.CoreV1().Pods(engine.namespace).Create(context.Background(), pod, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	select {
	case content := <-body:
		t.Fatalf("next-exit returned while the new execution was still running: %q", content)
	case <-time.After(300 * time.Millisecond):
	}
	pod.Status.Phase = core.PodSucceeded
	pod.Status.ContainerStatuses[0].State = core.ContainerState{Terminated: &core.ContainerStateTerminated{ExitCode: 9}}
	if _, err := client.CoreV1().Pods(engine.namespace).UpdateStatus(context.Background(), pod, meta.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	select {
	case content := <-body:
		if !strings.Contains(content, `"StatusCode":9`) {
			t.Fatalf("next-exit returned %q, want the new StatusCode 9", content)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("next-exit did not return after the new execution exited")
	}
}

func TestAcceptedWaitReceivesExplicitRemovalExitStatus(t *testing.T) {
	for _, condition := range []string{"next-exit", "removed"} {
		t.Run(condition, func(t *testing.T) {
			engine, _, _ := newTestEngine(t, nil)
			c := engine.testContainer(t, "explicit-remove-id", "wait-explicit-remove", nil, "")
			record, current, err := engine.findContainer(context.Background(), c.ID)
			if err != nil {
				t.Fatal(err)
			}
			current.StartGeneration = 1
			current.Stopped = &ContainerState{Status: "exited", ExitCode: 17, Running: false}
			if err := engine.updateRecord(context.Background(), record, current); err != nil {
				t.Fatal(err)
			}

			engine.routes()
			server := httptest.NewServer(engine)
			defer server.Close()

			response, err := http.Post(server.URL+"/containers/wait-explicit-remove/wait?condition="+condition, "application/json", nil)
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			if response.StatusCode != http.StatusOK {
				t.Fatalf("wait returned status %d", response.StatusCode)
			}
			body := make(chan string, 1)
			go func() {
				content, _ := io.ReadAll(response.Body)
				body <- string(content)
			}()
			select {
			case content := <-body:
				t.Fatalf("wait returned before explicit removal: %q", content)
			case <-time.After(200 * time.Millisecond):
			}

			request, err := http.NewRequest(http.MethodDelete, server.URL+"/containers/wait-explicit-remove?force=1", nil)
			if err != nil {
				t.Fatal(err)
			}
			removeResponse, err := http.DefaultClient.Do(request)
			if err != nil {
				t.Fatal(err)
			}
			removeResponse.Body.Close()
			if removeResponse.StatusCode != http.StatusNoContent {
				t.Fatalf("remove returned status %d", removeResponse.StatusCode)
			}

			select {
			case content := <-body:
				if !strings.Contains(content, `"StatusCode":17`) {
					t.Fatalf("wait returned %q, want retained StatusCode 17", content)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("wait did not complete after explicit removal")
			}
		})
	}
}
