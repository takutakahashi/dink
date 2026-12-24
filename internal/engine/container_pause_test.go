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

	"k8s.io/apimachinery/pkg/types"
)

func pauseRequest(t *testing.T, engine *Engine, method, path string) *httptest.ResponseRecorder {
	t.Helper()
	response := httptest.NewRecorder()
	engine.ServeHTTP(response, httptest.NewRequest(method, path, nil))
	return response
}

func assertPauseSignal(t *testing.T, request ExecRequest, podUID string, signal string) {
	t.Helper()
	if request.PodUID != types.UID(podUID) {
		t.Fatalf("signal used Pod UID %q, want %q", request.PodUID, podUID)
	}
	if request.Container != workloadContainer {
		t.Fatalf("signal used container %q, want %q", request.Container, workloadContainer)
	}
	if len(request.Command) != 3 || request.Command[0] != "sh" || request.Command[1] != "-c" {
		t.Fatalf("signal command = %#v", request.Command)
	}
	if !strings.Contains(request.Command[2], "kill -"+signal) {
		t.Fatalf("signal command does not send SIG%s: %q", signal, request.Command[2])
	}
	if strings.Contains(request.Command[2], "kill -STOP") && signal != "STOP" {
		t.Fatalf("signal command mixes STOP into SIG%s: %q", signal, request.Command[2])
	}
}

func TestContainerPauseSignalsWorkloadAndReportsPausedState(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "container-pause-ok", "pause-ok", nil, "")
	pod := addArchiveTestPod(t, engine, container)
	runtime := &archiveTestRuntime{}
	engine.runtime = runtime
	engine.routes()

	if response := pauseRequest(t, engine, http.MethodPost, "/containers/pause-ok/pause"); response.Code != http.StatusNoContent {
		t.Fatalf("pause status = %d, body = %s", response.Code, response.Body.String())
	}
	if len(runtime.requests) != 1 {
		t.Fatalf("pause exec calls = %d", len(runtime.requests))
	}
	assertPauseSignal(t, runtime.requests[0], string(pod.UID), "STOP")

	_, record, err := engine.findContainer(context.Background(), "pause-ok")
	if err != nil {
		t.Fatal(err)
	}
	if !record.Paused {
		t.Fatal("pause did not persist Paused")
	}
	state := engine.stateFor(context.Background(), record, pod)
	if !state.Running || !state.Paused {
		t.Fatalf("state after pause = %+v, want running+paused", state)
	}
	if state.Status != "paused" {
		t.Fatalf("status after pause = %q, want paused", state.Status)
	}

	if response := pauseRequest(t, engine, http.MethodPost, "/containers/pause-ok/pause"); response.Code != http.StatusConflict {
		t.Fatalf("second pause status = %d, want 409", response.Code)
	}

	if response := pauseRequest(t, engine, http.MethodPost, "/containers/pause-ok/unpause"); response.Code != http.StatusNoContent {
		t.Fatalf("unpause status = %d, body = %s", response.Code, response.Body.String())
	}
	if len(runtime.requests) != 2 {
		t.Fatalf("exec calls after unpause = %d", len(runtime.requests))
	}
	assertPauseSignal(t, runtime.requests[1], string(pod.UID), "CONT")
	_, record, err = engine.findContainer(context.Background(), "pause-ok")
	if err != nil {
		t.Fatal(err)
	}
	if record.Paused {
		t.Fatal("unpause did not clear Paused")
	}
	if state := engine.stateFor(context.Background(), record, pod); state.Paused || !state.Running || state.Status != "running" {
		t.Fatalf("state after unpause = %+v, want running and not paused", state)
	}

	if response := pauseRequest(t, engine, http.MethodPost, "/containers/pause-ok/unpause"); response.Code != http.StatusConflict {
		t.Fatalf("unpause of running container status = %d, want 409", response.Code)
	}
}

func TestContainerPauseReportsDockerStatusInInspectAndList(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "container-pause-status", "pause-status", nil, "")
	addArchiveTestPod(t, engine, container)
	engine.runtime = &archiveTestRuntime{}
	engine.routes()

	if response := pauseRequest(t, engine, http.MethodPost, "/containers/pause-status/pause"); response.Code != http.StatusNoContent {
		t.Fatalf("pause status = %d, body = %s", response.Code, response.Body.String())
	}

	inspect := pauseRequest(t, engine, http.MethodGet, "/containers/pause-status/json")
	if inspect.Code != http.StatusOK {
		t.Fatalf("inspect status = %d, body = %s", inspect.Code, inspect.Body.String())
	}
	var inspected struct {
		State ContainerState `json:"State"`
	}
	if err := json.Unmarshal(inspect.Body.Bytes(), &inspected); err != nil {
		t.Fatal(err)
	}
	if inspected.State.Status != "paused" || !inspected.State.Running || !inspected.State.Paused {
		t.Fatalf("inspect paused state = %+v, want Status=paused Running=true Paused=true", inspected.State)
	}

	list := func(filters string) []map[string]any {
		t.Helper()
		target := "/containers/json?all=1"
		if filters != "" {
			target += "&filters=" + url.QueryEscape(filters)
		}
		response := pauseRequest(t, engine, http.MethodGet, target)
		if response.Code != http.StatusOK {
			t.Fatalf("list status = %d, body = %s", response.Code, response.Body.String())
		}
		var entries []map[string]any
		if err := json.Unmarshal(response.Body.Bytes(), &entries); err != nil {
			t.Fatal(err)
		}
		return entries
	}

	entries := list("")
	if len(entries) != 1 {
		t.Fatalf("list entries = %d, want 1", len(entries))
	}
	if entries[0]["State"] != "paused" || entries[0]["Status"] != "Paused" {
		t.Fatalf("list paused state/status = %v/%v, want paused/Paused", entries[0]["State"], entries[0]["Status"])
	}

	dfResponse := httptest.NewRecorder()
	if err := engine.systemDF(dfResponse, httptest.NewRequest(http.MethodGet, "/system/df?type=container&verbose=1", nil)); err != nil {
		t.Fatal(err)
	}
	var df struct {
		ContainerUsage *diskUsageObject `json:"ContainerUsage"`
	}
	if err := json.Unmarshal(dfResponse.Body.Bytes(), &df); err != nil {
		t.Fatal(err)
	}
	if df.ContainerUsage == nil || df.ContainerUsage.ActiveCount != 1 || len(df.ContainerUsage.Items) != 1 {
		t.Fatalf("paused ContainerUsage = %#v, want one active verbose item", df.ContainerUsage)
	}
	if df.ContainerUsage.Items[0]["State"] != "paused" || df.ContainerUsage.Items[0]["Status"] != "Paused" {
		t.Fatalf("paused df state/status = %v/%v, want paused/Paused",
			df.ContainerUsage.Items[0]["State"], df.ContainerUsage.Items[0]["Status"])
	}

	if got := list(`{"status":["paused"]}`); len(got) != 1 {
		t.Fatalf("status=paused filter returned %d entries, want 1", len(got))
	}
	if got := list(`{"status":["running"]}`); len(got) != 0 {
		t.Fatalf("status=running filter returned %d entries for a paused container, want 0", len(got))
	}
}

func TestExecRejectsPausedContainerIncludingCreatedExec(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "container-pause-exec", "pause-exec", nil, "")
	addArchiveTestPod(t, engine, container)
	engine.runtime = &archiveTestRuntime{}
	engine.routes()

	request := func(method, path, body string) *httptest.ResponseRecorder {
		t.Helper()
		response := httptest.NewRecorder()
		engine.ServeHTTP(response, httptest.NewRequest(method, path, strings.NewReader(body)))
		return response
	}

	created := request(http.MethodPost, "/containers/pause-exec/exec", `{"Cmd":["true"],"AttachStdout":true}`)
	if created.Code != http.StatusCreated {
		t.Fatalf("exec create before pause = %d, body = %s", created.Code, created.Body.String())
	}
	var exec struct {
		ID string `json:"Id"`
	}
	if err := json.Unmarshal(created.Body.Bytes(), &exec); err != nil {
		t.Fatal(err)
	}

	if response := pauseRequest(t, engine, http.MethodPost, "/containers/pause-exec/pause"); response.Code != http.StatusNoContent {
		t.Fatalf("pause status = %d, body = %s", response.Code, response.Body.String())
	}

	for name, response := range map[string]*httptest.ResponseRecorder{
		"create": request(http.MethodPost, "/containers/pause-exec/exec", `{"Cmd":["true"]}`),
		"start":  request(http.MethodPost, "/exec/"+exec.ID+"/start", `{}`),
	} {
		if response.Code != http.StatusConflict {
			t.Fatalf("exec %s while paused = %d, body = %s", name, response.Code, response.Body.String())
		}
		if !strings.Contains(response.Body.String(), "is paused, unpause the container before exec") {
			t.Fatalf("exec %s error = %s", name, response.Body.String())
		}
	}

	if response := pauseRequest(t, engine, http.MethodPost, "/containers/pause-exec/unpause"); response.Code != http.StatusNoContent {
		t.Fatalf("unpause status = %d, body = %s", response.Code, response.Body.String())
	}
	if response := request(http.MethodPost, "/containers/pause-exec/exec", `{"Cmd":["true"]}`); response.Code != http.StatusCreated {
		t.Fatalf("exec create after unpause = %d, body = %s", response.Code, response.Body.String())
	}
}

func TestPauseSignalCommandVerifiesRequestedState(t *testing.T) {
	stop := pauseSignalCommand("STOP", true)[2]
	if !strings.Contains(stop, "kill -STOP") || strings.Contains(stop, "kill -CONT") {
		t.Fatalf("pause script signals the wrong direction: %q", stop)
	}
	if !strings.Contains(stop, "case \"$state\" in T|t|Z)") || !strings.Contains(stop, "exit 1") {
		t.Fatalf("pause script does not verify the stopped state: %q", stop)
	}
	if strings.Contains(stop, "|| true") {
		t.Fatalf("pause script swallows signal failures: %q", stop)
	}
	if !strings.Contains(stop, "init_active=1") || !strings.Contains(stop, "exit 2") {
		t.Fatalf("pause script does not distinguish the unsignalable namespace init: %q", stop)
	}
	resume := pauseSignalCommand("CONT", false)[2]
	if !strings.Contains(resume, "kill -CONT") || strings.Contains(resume, "kill -STOP") {
		t.Fatalf("unpause script signals the wrong direction: %q", resume)
	}
	if !strings.Contains(resume, "case \"$state\" in T|t)") {
		t.Fatalf("unpause script does not verify the resumed state: %q", resume)
	}
}

func TestContainerPauseRollsBackWhenNamespaceInitCannotStop(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "container-pause-init", "pause-init", nil, "")
	addArchiveTestPod(t, engine, container)
	runtime := &archiveTestRuntime{execFunc: func(request ExecRequest) (int, error) {
		if strings.Contains(request.Command[2], "kill -CONT") {
			return 0, nil
		}
		if request.Stderr != nil {
			_, _ = io.WriteString(request.Stderr, "pid 1 (container init) is still active after SIGSTOP")
		}
		return 2, nil
	}}
	engine.runtime = runtime
	engine.routes()

	response := pauseRequest(t, engine, http.MethodPost, "/containers/pause-init/pause")
	if response.Code != http.StatusNotImplemented {
		t.Fatalf("pause of unsignalable namespace init = %d, body = %s", response.Code, response.Body.String())
	}
	if !strings.Contains(response.Body.String(), "cgroup freezer or a workload supervisor") {
		t.Fatalf("pause error does not surface the limitation: %s", response.Body.String())
	}
	if len(runtime.requests) != 2 {
		t.Fatalf("pause exec calls = %d, want signal then rollback", len(runtime.requests))
	}
	assertPauseSignal(t, runtime.requests[0], mustPodUID(t, engine, container), "STOP")
	assertPauseSignal(t, runtime.requests[1], mustPodUID(t, engine, container), "CONT")
	_, record, err := engine.findContainer(context.Background(), "pause-init")
	if err != nil {
		t.Fatal(err)
	}
	if record.Paused {
		t.Fatal("failed pause must not mark the container paused")
	}
}

func TestContainerPauseRollsBackOnPartialSignalFailure(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "container-pause-partial", "pause-partial", nil, "")
	addArchiveTestPod(t, engine, container)
	runtime := &archiveTestRuntime{execFunc: func(request ExecRequest) (int, error) {
		if strings.Contains(request.Command[2], "kill -CONT") {
			return 0, nil
		}
		if request.Stderr != nil {
			_, _ = io.WriteString(request.Stderr, "cannot signal process 42")
		}
		return 1, nil
	}}
	engine.runtime = runtime
	engine.routes()

	response := pauseRequest(t, engine, http.MethodPost, "/containers/pause-partial/pause")
	if response.Code != http.StatusInternalServerError {
		t.Fatalf("pause with a partial signal failure = %d, body = %s", response.Code, response.Body.String())
	}
	if len(runtime.requests) != 2 {
		t.Fatalf("pause exec calls = %d, want signal then rollback", len(runtime.requests))
	}
	assertPauseSignal(t, runtime.requests[1], mustPodUID(t, engine, container), "CONT")
}

func TestContainerPauseReportsRollbackFailure(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "container-pause-rollback", "pause-rollback", nil, "")
	addArchiveTestPod(t, engine, container)
	runtime := &archiveTestRuntime{execFunc: func(request ExecRequest) (int, error) {
		if strings.Contains(request.Command[2], "kill -CONT") {
			if request.Stderr != nil {
				_, _ = io.WriteString(request.Stderr, "cannot signal process 7")
			}
			return 1, nil
		}
		if request.Stderr != nil {
			_, _ = io.WriteString(request.Stderr, "cannot signal process 42")
		}
		return 1, nil
	}}
	engine.runtime = runtime
	engine.routes()

	response := pauseRequest(t, engine, http.MethodPost, "/containers/pause-rollback/pause")
	if response.Code != http.StatusInternalServerError {
		t.Fatalf("pause with a failed rollback = %d, body = %s", response.Code, response.Body.String())
	}
	for _, want := range []string{"resuming the signalled processes failed", "cannot signal process 7", "partially stopped"} {
		if !strings.Contains(response.Body.String(), want) {
			t.Fatalf("rollback error = %s, want %q", response.Body.String(), want)
		}
	}
}

func mustPodUID(t *testing.T, engine *Engine, container ContainerRecord) string {
	t.Helper()
	pod, err := engine.pod(context.Background(), container.groupOwner())
	if err != nil || pod == nil {
		t.Fatalf("resolve pod for %s: %v", container.ID, err)
	}
	return string(pod.UID)
}

func TestContainerPauseRejectsNotRunningAndSharedMembers(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	engine.testContainer(t, "container-pause-stopped", "pause-stopped", nil, "")
	engine.routes()
	if response := pauseRequest(t, engine, http.MethodPost, "/containers/pause-stopped/pause"); response.Code != http.StatusConflict {
		t.Fatalf("pause without Pod status = %d, want 409", response.Code)
	}

	group := ContainerRecord{
		ID: "container-pause-member", Name: "pause-member", Created: time.Now().UTC(),
		Config: ContainerConfig{Image: "busybox:1.37"}, PodGroupOwnerID: "owner", MemberContainer: "member-x",
	}
	if _, err := engine.store(context.Background(), "container", group.Name, group); err != nil {
		t.Fatal(err)
	}
	addArchiveTestPod(t, engine, group)
	if response := pauseRequest(t, engine, http.MethodPost, "/containers/pause-member/pause"); response.Code != http.StatusNotImplemented {
		t.Fatalf("pause of shared member status = %d, want 501", response.Code)
	}
}

func TestContainerPauseReportsMissingSignalToolsAndKeepsRecord(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "container-pause-tools", "pause-tools", nil, "")
	addArchiveTestPod(t, engine, container)
	engine.runtime = &archiveTestRuntime{exitCode: 127, stderr: "sh: not found"}
	engine.routes()

	response := pauseRequest(t, engine, http.MethodPost, "/containers/pause-tools/pause")
	if response.Code != http.StatusBadRequest {
		t.Fatalf("pause without signal tools status = %d, body = %s", response.Code, response.Body.String())
	}
	if !strings.Contains(response.Body.String(), "requires sh and kill") {
		t.Fatalf("pause error = %s", response.Body.String())
	}
	_, record, err := engine.findContainer(context.Background(), "pause-tools")
	if err != nil {
		t.Fatal(err)
	}
	if record.Paused {
		t.Fatal("failed pause must not mark the container paused")
	}
}
