package engine

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestContainerTopUsesOwnedRunningPodAndReturnsDockerShape(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "container-top-ok", "top-ok", nil, "")
	pod := addArchiveTestPod(t, engine, container)
	runtime := &archiveTestRuntime{output: []byte(
		"UID   PID  PPID  C STIME TTY          TIME CMD\n" +
			"root    1     0  0 10:00 ?        00:00:00 /sbin/init\n" +
			"root    8     1  0 10:00 ?        00:00:00 sleep 600\n",
	)}
	engine.runtime = runtime
	engine.routes()

	response := httptest.NewRecorder()
	engine.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/containers/top-ok/top", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("top status = %d, body = %s", response.Code, response.Body.String())
	}
	var result struct {
		Titles    []string
		Processes [][]string
	}
	if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
		t.Fatalf("decode top response: %v", err)
	}
	if !equalStrings(result.Titles, []string{"UID", "PID", "PPID", "C", "STIME", "TTY", "TIME", "CMD"}) {
		t.Fatalf("titles = %#v", result.Titles)
	}
	if len(result.Processes) != 2 || len(result.Processes[1]) != len(result.Titles) || result.Processes[1][7] != "sleep 600" {
		t.Fatalf("processes = %#v", result.Processes)
	}
	if len(runtime.requests) != 1 {
		t.Fatalf("runtime exec calls = %d", len(runtime.requests))
	}
	seen := runtime.requests[0]
	if seen.Pod != pod.Name || seen.PodUID != pod.UID || seen.Container != workloadContainer {
		t.Fatalf("top used the wrong owned workload identity: %+v", seen)
	}
	if !equalStrings(seen.Command, []string{"ps", "-ef"}) {
		t.Fatalf("top command = %#v", seen.Command)
	}
}

func TestParseContainerTopJoinsCommandAndDropsProbeProcess(t *testing.T) {
	titles, processes, err := parseContainerTop(
		"PID   USER     TIME  COMMAND\n" +
			"    1 root      0:00 sleep 300\n" +
			"   12 root      0:00 ps -ef\n",
	)
	if err != nil {
		t.Fatal(err)
	}
	if !equalStrings(titles, []string{"PID", "USER", "TIME", "COMMAND"}) {
		t.Fatalf("titles = %#v", titles)
	}
	if len(processes) != 1 || !equalStrings(processes[0], []string{"1", "root", "0:00", "sleep 300"}) {
		t.Fatalf("processes = %#v", processes)
	}
}

func TestParseContainerTopPadsRowsToTitleWidth(t *testing.T) {
	titles, processes, err := parseContainerTop("PID USER COMMAND\n1 root\n2 root /bin/sleep 600\n")
	if err != nil {
		t.Fatal(err)
	}
	if len(titles) != 3 || len(processes) != 2 {
		t.Fatalf("titles = %#v processes = %#v", titles, processes)
	}
	if !equalStrings(processes[0], []string{"1", "root", ""}) || !equalStrings(processes[1], []string{"2", "root", "/bin/sleep 600"}) {
		t.Fatalf("processes = %#v", processes)
	}
}

func TestContainerTopHonorsBoundedPSArguments(t *testing.T) {
	command, err := containerTopCommand("  -eo pid,comm  ")
	if statusOf(err) != 0 {
		t.Fatalf("containerTopCommand returned %v", err)
	}
	if !equalStrings(command, []string{"ps", "-eo", "pid,comm"}) {
		t.Fatalf("command = %#v", command)
	}
	for _, raw := range []string{"-ef\n-cat /etc/passwd", "-ef\x00", strings.Repeat("-x ", 40)} {
		if _, err := containerTopCommand(raw); statusOf(err) != http.StatusBadRequest {
			t.Fatalf("containerTopCommand(%q) status = %d, want 400", raw, statusOf(err))
		}
	}
}

func TestContainerTopReportsMissingPSWithoutLeakingProcessOutput(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "container-top-missing-ps", "top-missing-ps", nil, "")
	addArchiveTestPod(t, engine, container)
	engine.runtime = &archiveTestRuntime{
		exitCode: 127,
		stderr:   "exec: \"ps\": executable file not found in $PATH",
	}
	engine.routes()

	response := httptest.NewRecorder()
	engine.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/containers/top-missing-ps/top", nil))
	if response.Code != http.StatusBadRequest {
		t.Fatalf("top status = %d, body = %s", response.Code, response.Body.String())
	}
	if !strings.Contains(response.Body.String(), "requires a ps executable") {
		t.Fatalf("missing-ps error = %s", response.Body.String())
	}
	if strings.Contains(response.Body.String(), "$PATH") {
		t.Fatalf("missing-ps error leaked raw process output: %s", response.Body.String())
	}
}

func TestContainerTopRejectsTruncatedOutput(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "container-top-large", "top-large", nil, "")
	addArchiveTestPod(t, engine, container)
	engine.runtime = &archiveTestRuntime{output: []byte(strings.Repeat("x", maxContainerTopOutputBytes+1))}
	engine.routes()

	response := httptest.NewRecorder()
	engine.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/containers/top-large/top", nil))
	if response.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized top status = %d, body = %s", response.Code, response.Body.String())
	}
}

func TestParseContainerTopRejectsEmptyOutput(t *testing.T) {
	for _, output := range []string{"", "\n \r\n"} {
		if _, _, err := parseContainerTop(output); statusOf(err) != http.StatusInternalServerError {
			t.Fatalf("parseContainerTop(%q) status = %d, want 500", output, statusOf(err))
		}
	}
}

func TestContainerTopRequiresRunningOwnedPod(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	engine.testContainer(t, "container-top-stopped", "top-stopped", nil, "")
	engine.routes()

	response := httptest.NewRecorder()
	engine.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/containers/top-stopped/top", nil))
	if response.Code != http.StatusConflict {
		t.Fatalf("stopped top status = %d, body = %s", response.Code, response.Body.String())
	}
}
