package engine

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

func TestFilterRetainedLogsAppliesTailSinceUntilAndTimestamps(t *testing.T) {
	data := []byte(
		"2026-01-01T00:00:01Z first\n" +
			"2026-01-01T00:00:02Z second\n" +
			"2026-01-01T00:00:03Z third\n",
	)
	since := time.Date(2026, 1, 1, 0, 0, 2, 0, time.UTC)
	until := time.Date(2026, 1, 1, 0, 0, 3, 0, time.UTC)

	body := filterRetainedLogs(data, LogOptions{Tail: -1, Since: since, Until: until})
	if string(body) != "second\nthird\n" {
		t.Fatalf("since/until filter = %q", body)
	}
	body = filterRetainedLogs(data, LogOptions{Tail: 1})
	if string(body) != "third\n" {
		t.Fatalf("tail filter = %q", body)
	}
	body = filterRetainedLogs(data, LogOptions{Timestamps: true, Tail: 2})
	if string(body) != "2026-01-01T00:00:02Z second\n2026-01-01T00:00:03Z third\n" {
		t.Fatalf("timestamp filter = %q", body)
	}
}

type captureLogsRuntime struct {
	fakeRuntime
	payload string
	calls   int
}

func (r *captureLogsRuntime) Logs(context.Context, string, types.UID, string, LogOptions) (io.ReadCloser, error) {
	r.calls++
	return io.NopCloser(strings.NewReader(r.payload)), nil
}

func TestCaptureRetainedLogTailReadsBoundedTail(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	runtime := &captureLogsRuntime{payload: "2026-01-01T00:00:01Z alpha\n2026-01-01T00:00:02Z beta\n"}
	engine.runtime = runtime
	pod := &core.Pod{ObjectMeta: meta.ObjectMeta{Name: "pod-x", UID: types.UID("uid-x")}}
	record := ContainerRecord{ID: "id", Name: "c", Config: ContainerConfig{Image: "busybox:1.37"}}

	data, truncated, ok := engine.captureRetainedLogTail(context.Background(), pod, record)
	if !ok {
		t.Fatal("capture did not report success")
	}
	if truncated {
		t.Fatal("small tail should not be truncated")
	}
	if !strings.Contains(string(data), "beta") || !strings.Contains(string(data), "alpha") {
		t.Fatalf("captured tail = %q", data)
	}
	if runtime.calls != 1 {
		t.Fatalf("runtime log calls = %d", runtime.calls)
	}
}

func TestCaptureRetainedLogTailMissingPodDiscardsTail(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	data, _, ok := engine.captureRetainedLogTail(context.Background(), nil, ContainerRecord{})
	if ok || data != nil {
		t.Fatalf("capture without a pod = %q ok=%v", data, ok)
	}
}

func TestContainerLogsServesRetainedTailAfterPodDeletion(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	record := ContainerRecord{
		ID: "retained", Name: "retained", Created: time.Now().UTC(),
		Config:      ContainerConfig{Image: "busybox:1.37"},
		Stopped:     &ContainerState{Status: "exited", ExitCode: 0},
		LogCaptured: true,
		LogTail:     []byte("2026-01-01T00:00:01Z retained-one\n2026-01-01T00:00:02Z retained-two\n"),
	}
	if _, err := engine.store(context.Background(), "container", record.Name, record); err != nil {
		t.Fatal(err)
	}
	engine.routes()
	server := httptest.NewServer(engine)
	defer server.Close()

	response, err := http.Get(server.URL + "/containers/retained/logs?stdout=1&tail=1")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("retained logs returned %s", response.Status)
	}
	stream, payload := readDockerFrame(t, response.Body)
	if stream != streamStdout || string(payload) != "retained-two\n" {
		t.Fatalf("unexpected retained log frame: stream=%d payload=%q", stream, payload)
	}
}

func TestContainerLogsWithoutRetainedTailStillFailsAfterPodDeletion(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	record := ContainerRecord{
		ID: "no-tail", Name: "no-tail", Created: time.Now().UTC(),
		Config:  ContainerConfig{Image: "busybox:1.37"},
		Stopped: &ContainerState{Status: "exited", ExitCode: 0},
	}
	if _, err := engine.store(context.Background(), "container", record.Name, record); err != nil {
		t.Fatal(err)
	}
	engine.routes()
	server := httptest.NewServer(engine)
	defer server.Close()

	response, err := http.Get(server.URL + "/containers/no-tail/logs?stdout=1")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusConflict {
		t.Fatalf("logs without a captured tail returned %s, want 409", response.Status)
	}
}
