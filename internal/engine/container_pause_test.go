package engine

import (
	"context"
	"net/http"
	"net/http/httptest"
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
	if state := engine.stateFor(context.Background(), record, pod); state.Paused || !state.Running {
		t.Fatalf("state after unpause = %+v, want running and not paused", state)
	}

	if response := pauseRequest(t, engine, http.MethodPost, "/containers/pause-ok/unpause"); response.Code != http.StatusConflict {
		t.Fatalf("unpause of running container status = %d, want 409", response.Code)
	}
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
