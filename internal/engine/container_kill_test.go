package engine

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestParseKillSignal(t *testing.T) {
	cases := []struct {
		raw     string
		want    int
		kill    bool
		wantErr bool
	}{
		{"", 9, true, false},
		{"KILL", 9, true, false},
		{"SIGKILL", 9, true, false},
		{"9", 9, true, false},
		{"TERM", 15, false, false},
		{"sigterm", 15, false, false},
		{"15", 15, false, false},
		{"STOP", 19, false, false},
		{"0", 0, false, false},
		{"BOGUS", 0, false, true},
		{"65", 0, false, true},
		{"-1", 0, false, true},
	}
	for _, test := range cases {
		signal, kill, err := parseKillSignal(test.raw)
		if test.wantErr {
			if err == nil || statusOf(err) != http.StatusBadRequest {
				t.Fatalf("parseKillSignal(%q) error = %v, want 400", test.raw, err)
			}
			continue
		}
		if err != nil || signal != test.want || kill != test.kill {
			t.Fatalf("parseKillSignal(%q) = (%d, %v, %v), want (%d, %v, nil)", test.raw, signal, kill, err, test.want, test.kill)
		}
	}
}

func TestKillContainerSignalsInitProcess(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "container-kill-term", "kill-term", nil, "")
	pod := addArchiveTestPod(t, engine, container)
	runtime := &archiveTestRuntime{}
	engine.runtime = runtime
	engine.routes()

	response := httptest.NewRecorder()
	engine.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/containers/kill-term/kill?signal=TERM", nil))
	if response.Code != http.StatusNoContent {
		t.Fatalf("kill status = %d, body = %s", response.Code, response.Body.String())
	}
	if len(runtime.requests) != 1 {
		t.Fatalf("runtime exec calls = %d", len(runtime.requests))
	}
	seen := runtime.requests[0]
	if seen.Pod != pod.Name || seen.PodUID != pod.UID || seen.Container != workloadContainer {
		t.Fatalf("kill used the wrong owned workload identity: %+v", seen)
	}
	if !equalStrings(seen.Command, []string{"kill", "-15", "1"}) {
		t.Fatalf("kill command = %#v", seen.Command)
	}
}

func TestKillContainerRejectsUnsupportedSignal(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	engine.routes()

	response := httptest.NewRecorder()
	engine.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/containers/any/kill?signal=NOPE", nil))
	if response.Code != http.StatusBadRequest {
		t.Fatalf("kill status = %d, body = %s", response.Code, response.Body.String())
	}
}

func TestKillContainerRequiresKillExecutable(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "container-kill-missing", "kill-missing", nil, "")
	addArchiveTestPod(t, engine, container)
	engine.runtime = &archiveTestRuntime{exitCode: 127, stderr: "kill: not found"}
	engine.routes()

	response := httptest.NewRecorder()
	engine.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/containers/kill-missing/kill?signal=SIGINT", nil))
	if response.Code != http.StatusNotImplemented {
		t.Fatalf("kill status = %d, body = %s", response.Code, response.Body.String())
	}
	if !strings.Contains(response.Body.String(), "requires a kill executable") {
		t.Fatalf("kill body = %s", response.Body.String())
	}
}
