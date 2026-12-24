package engine

import (
	"bytes"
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

func TestParseDockerTimeAcceptsDockerCLIEncodings(t *testing.T) {
	// The Docker CLI converts --since/--until to "seconds.nanoseconds" before
	// sending them, so dink must accept that form in addition to RFC3339.
	tests := []struct {
		value string
		want  time.Time
	}{
		{"2026-01-01T00:00:02Z", time.Date(2026, 1, 1, 0, 0, 2, 0, time.UTC)},
		{"2026-01-01T00:00:02.123456789Z", time.Date(2026, 1, 1, 0, 0, 2, 123456789, time.UTC)},
		{"1767225602", time.Unix(1767225602, 0)},
		{"1767225602.123456789", time.Unix(1767225602, 123456789)},
		{"1767225602.5", time.Unix(1767225602, 500000000)},
		{"1767225602.000000001", time.Unix(1767225602, 1)},
	}
	for _, test := range tests {
		got, err := parseDockerTime(test.value)
		if err != nil {
			t.Fatalf("parseDockerTime(%q) error = %v", test.value, err)
		}
		if !got.Equal(test.want) {
			t.Fatalf("parseDockerTime(%q) = %s, want %s", test.value, got.UTC().Format(time.RFC3339Nano), test.want.UTC().Format(time.RFC3339Nano))
		}
	}
	for _, invalid := range []string{"", "not-a-time", "1767225602.1234567890", "1767225602.", "1767225602.abc"} {
		if _, err := parseDockerTime(invalid); err == nil {
			t.Fatalf("parseDockerTime(%q) error = nil, want a parsing failure", invalid)
		}
	}
}

func TestRetainedLogsAcceptDockerCLIFractionalSinceUntil(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	record := ContainerRecord{
		ID: "retained-cli", Name: "retained-cli", Created: time.Now().UTC(),
		Config:      ContainerConfig{Image: "busybox:1.37"},
		Stopped:     &ContainerState{Status: "exited", ExitCode: 0},
		LogCaptured: true,
		LogTail: []byte("2026-01-01T00:00:02Z one\n" +
			"2026-01-01T00:00:03Z two\n" +
			"2026-01-01T00:00:04Z three\n"),
	}
	if _, err := engine.store(context.Background(), "container", record.Name, record); err != nil {
		t.Fatal(err)
	}
	engine.routes()
	server := httptest.NewServer(engine)
	defer server.Close()

	response, err := http.Get(server.URL + "/containers/retained-cli/logs?stdout=1&since=1767225602.500000000&until=1767225603.500000000")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("retained logs with fractional bounds returned %s", response.Status)
	}
	stream, payload := readDockerFrame(t, response.Body)
	if stream != streamStdout || string(payload) != "two\n" {
		t.Fatalf("fractional since/until frame: stream=%d payload=%q", stream, payload)
	}
}

func TestRetainedLogsRejectMalformedSince(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	record := ContainerRecord{
		ID: "retained-bad", Name: "retained-bad", Created: time.Now().UTC(),
		Config:      ContainerConfig{Image: "busybox:1.37"},
		Stopped:     &ContainerState{Status: "exited", ExitCode: 0},
		LogCaptured: true,
		LogTail:     []byte("2026-01-01T00:00:02Z one\n"),
	}
	if _, err := engine.store(context.Background(), "container", record.Name, record); err != nil {
		t.Fatal(err)
	}
	engine.routes()
	server := httptest.NewServer(engine)
	defer server.Close()

	response, err := http.Get(server.URL + "/containers/retained-bad/logs?stdout=1&since=not-a-time")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusBadRequest {
		t.Fatalf("malformed since returned %s, want 400", response.Status)
	}
}

func TestWriteFilteredLogsAppliesFractionalBoundsWithoutTimestamps(t *testing.T) {
	stream := strings.NewReader("2026-01-01T00:00:02.100000000Z one\n" +
		"2026-01-01T00:00:02.300000000Z two\n" +
		"2026-01-01T00:00:02.400000000Z three\n" +
		"2026-01-01T00:00:02.900000000Z four\n")
	since, err := parseDockerTime("1767225602.2")
	if err != nil {
		t.Fatal(err)
	}
	until, err := parseDockerTime("1767225602.5")
	if err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	out := streamPair{stdout: &output, stderr: &output}
	if err := writeFilteredLogs(stream, out, LogOptions{Since: since, Until: until}); err != nil {
		t.Fatal(err)
	}
	if got := output.String(); got != "two\nthree\n" {
		t.Fatalf("filtered stream = %q", got)
	}
}

func TestFilterLogLineKeepsRequestedTimestamps(t *testing.T) {
	line := []byte("2026-01-01T00:00:02.300000000Z two\n")
	payload, emit, stop := filterLogLine(line, LogOptions{Timestamps: true})
	if !emit || stop || string(payload) != string(line) {
		t.Fatalf("timestamped payload = %q emit=%v stop=%v", payload, emit, stop)
	}
	_, emit, stop = filterLogLine(line, LogOptions{Until: time.Date(2026, 1, 1, 0, 0, 2, 0, time.UTC)})
	if emit || !stop {
		t.Fatalf("past-until line emit=%v stop=%v", emit, stop)
	}
}

type timestampedLogsRuntime struct {
	payload string
	options LogOptions
}

func (r *timestampedLogsRuntime) Logs(_ context.Context, _ string, _ types.UID, _ string, options LogOptions) (io.ReadCloser, error) {
	r.options = options
	return io.NopCloser(strings.NewReader(r.payload)), nil
}

func (*timestampedLogsRuntime) Attach(context.Context, AttachRequest) error    { return nil }
func (*timestampedLogsRuntime) Exec(context.Context, ExecRequest) (int, error) { return 0, nil }

func TestContainerLogsLivePathFiltersFractionalSinceUntil(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	_, member, pod := groupTestRecords(t, engine, client)
	pod.Status.ContainerStatuses[1].State = core.ContainerState{Terminated: &core.ContainerStateTerminated{ExitCode: 23}}
	if _, err := client.CoreV1().Pods(engine.namespace).UpdateStatus(context.Background(), pod, meta.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	runtime := &timestampedLogsRuntime{payload: "2026-01-01T00:00:02.100000000Z one\n" +
		"2026-01-01T00:00:02.300000000Z two\n" +
		"2026-01-01T00:00:02.400000000Z three\n" +
		"2026-01-01T00:00:02.900000000Z four\n"}
	engine.runtime = runtime
	engine.routes()
	server := httptest.NewServer(engine)
	defer server.Close()

	response, err := http.Get(server.URL + "/containers/" + member.Name + "/logs?stdout=1&since=1767225602.2&until=1767225602.5")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("live logs returned %s", response.Status)
	}
	if !runtime.options.Timestamps {
		t.Fatal("live --since/--until did not request timestamps from kubelet")
	}
	firstStream, first := readDockerFrame(t, response.Body)
	secondStream, second := readDockerFrame(t, response.Body)
	if firstStream != streamStdout || string(first) != "two\n" {
		t.Fatalf("first frame stream=%d payload=%q", firstStream, first)
	}
	if secondStream != streamStdout || string(second) != "three\n" {
		t.Fatalf("second frame stream=%d payload=%q", secondStream, second)
	}
}
