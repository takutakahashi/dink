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

func TestParseResizeSize(t *testing.T) {
	tests := []struct {
		name       string
		query      string
		width      uint16
		height     uint16
		wantStatus int
	}{
		{name: "valid", query: "?h=37&w=91", width: 91, height: 37, wantStatus: 200},
		{name: "missing height", query: "?w=91", wantStatus: 400},
		{name: "missing width", query: "?h=37", wantStatus: 400},
		{name: "invalid", query: "?h=abc&w=91", wantStatus: 400},
		{name: "overflow", query: "?h=65536&w=91", wantStatus: 400},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodPost, "/resize"+test.query, nil)
			width, height, err := parseResizeSize(request)
			if test.wantStatus != 200 {
				if statusOf(err) != test.wantStatus {
					t.Fatalf("parseResizeSize error = %v, status %d, want %d", err, statusOf(err), test.wantStatus)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if width != test.width || height != test.height {
				t.Fatalf("parseResizeSize = %dx%d, want %dx%d", width, height, test.width, test.height)
			}
		})
	}
}

func TestResizeQueueKeepsNewestAndCloses(t *testing.T) {
	queue := newResizeQueue()
	for i := 1; i <= 20; i++ {
		queue.push(uint16(i), uint16(i+1))
	}
	queue.close()
	queue.push(99, 100)

	var last TerminalSize
	count := 0
	for size := range queue.channel() {
		last = size
		count++
	}
	if count == 0 {
		t.Fatal("resize queue closed without retaining any size")
	}
	if last.Width != 20 || last.Height != 21 {
		t.Fatalf("newest retained resize = %dx%d, want 20x21", last.Width, last.Height)
	}
	queue.push(1, 1)
}

func TestTerminalSizeQueueAdaptsAndTerminates(t *testing.T) {
	sizes := make(chan TerminalSize, 1)
	sizes <- TerminalSize{Width: 91, Height: 37}
	close(sizes)
	queue := terminalSizeQueue(sizes)
	got := queue.Next()
	if got == nil || got.Width != 91 || got.Height != 37 {
		t.Fatalf("Next() = %#v, want 91x37", got)
	}
	if got := queue.Next(); got != nil {
		t.Fatalf("Next() after close = %#v, want nil", got)
	}
}

func runningResizeContainer(t *testing.T, engine *Engine, id, name string) ContainerRecord {
	t.Helper()
	container := engine.testContainer(t, id, name, nil, "")
	container.Config.Tty = true
	record, current, err := engine.findContainer(context.Background(), container.ID)
	if err != nil {
		t.Fatal(err)
	}
	current.Config.Tty = true
	if err := engine.updateRecord(context.Background(), record, current); err != nil {
		t.Fatal(err)
	}
	pod := &core.Pod{ObjectMeta: engine.metadata("pod", container.ID)}
	pod.UID = types.UID("uid-" + container.ID)
	pod.Labels[containerLabel] = shortID(container.ID)
	pod.Status.Phase = core.PodRunning
	pod.Status.ContainerStatuses = []core.ContainerStatus{{Name: workloadContainer}}
	pod.Status.ContainerStatuses[0].State.Running = &core.ContainerStateRunning{StartedAt: meta.Now()}
	if _, err := engine.client.CoreV1().Pods(engine.namespace).Create(context.Background(), pod, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	return current
}

func TestContainerResizeRequiresRunningContainerAndPushesSize(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	created := engine.testContainer(t, "resize-created", "resize-created", nil, "")
	engine.routes()
	server := httptest.NewServer(engine)
	defer server.Close()

	response, err := http.Post(server.URL+"/containers/"+created.Name+"/resize?h=24&w=80", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusConflict {
		t.Fatalf("resize of created container returned %d, want 409", response.StatusCode)
	}

	running := runningResizeContainer(t, engine, "resize-running", "resize-running")
	queue := newResizeQueue()
	engine.registerResize(containerResizeKey(running.ID), queue)
	defer engine.unregisterResize(containerResizeKey(running.ID), queue)
	response, err = http.Post(server.URL+"/containers/"+running.Name+"/resize?h=37&w=91", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("resize of running container returned %d, want 200", response.StatusCode)
	}
	select {
	case size := <-queue.channel():
		if size.Width != 91 || size.Height != 37 {
			t.Fatalf("resize queued %#v, want 91x37", size)
		}
	case <-time.After(time.Second):
		t.Fatal("resize was not queued")
	}
}

func TestExecResizeRequiresTTYAndRunningExec(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	container := runningResizeContainer(t, engine, "exec-resize-container", "exec-resize-container")
	engine.routes()
	server := httptest.NewServer(engine)
	defer server.Close()

	store := func(id string, tty, running bool) ExecRecord {
		exec := ExecRecord{ID: id, ContainerID: container.ID, Created: time.Now().UTC(), Cmd: []string{"sh"}, Tty: tty, Running: running}
		if _, err := engine.store(context.Background(), "exec", id, exec); err != nil {
			t.Fatal(err)
		}
		return exec
	}
	notTTY := store("resize-no-tty", false, true)
	notRunning := store("resize-not-running", true, false)
	running := store("resize-running-exec", true, true)

	for _, test := range []struct {
		name   string
		id     string
		status int
	}{{"not tty", notTTY.ID, http.StatusBadRequest}, {"not running", notRunning.ID, http.StatusBadRequest}} {
		t.Run(test.name, func(t *testing.T) {
			response, err := http.Post(server.URL+"/exec/"+test.id+"/resize?h=24&w=80", "application/json", nil)
			if err != nil {
				t.Fatal(err)
			}
			response.Body.Close()
			if response.StatusCode != test.status {
				t.Fatalf("resize returned %d, want %d", response.StatusCode, test.status)
			}
		})
	}

	queue := newResizeQueue()
	engine.registerResize(execResizeKey(running.ID), queue)
	defer engine.unregisterResize(execResizeKey(running.ID), queue)
	response, err := http.Post(server.URL+"/exec/"+running.ID+"/resize?h=37&w=91", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("resize returned %d, want 200", response.StatusCode)
	}
	select {
	case size := <-queue.channel():
		if size.Width != 91 || size.Height != 37 {
			t.Fatalf("resize queued %#v, want 91x37", size)
		}
	case <-time.After(time.Second):
		t.Fatal("resize was not queued")
	}
}

type resizeAttachRuntime struct {
	request chan AttachRequest
	sizes   chan TerminalSize
}

func (r *resizeAttachRuntime) Logs(context.Context, string, types.UID, string, LogOptions) (io.ReadCloser, error) {
	return io.NopCloser(strings.NewReader("")), nil
}
func (r *resizeAttachRuntime) Attach(_ context.Context, request AttachRequest) error {
	r.request <- request
	if request.Resize == nil {
		return nil
	}
	if size, ok := <-request.Resize; ok {
		r.sizes <- size
	}
	return nil
}
func (*resizeAttachRuntime) Exec(context.Context, ExecRequest) (int, error) { return 0, nil }

func TestAttachAndExecWireResizeQueues(t *testing.T) {
	t.Run("attach", func(t *testing.T) {
		engine, _, _ := newTestEngine(t, nil)
		container := runningResizeContainer(t, engine, "attach-resize-id", "attach-resize")
		runtime := &resizeAttachRuntime{request: make(chan AttachRequest, 1), sizes: make(chan TerminalSize, 1)}
		engine.runtime = runtime
		engine.routes()
		server := httptest.NewServer(engine)
		defer server.Close()

		connection, _, response := hijackedPost(t, strings.TrimPrefix(server.URL, "http://"), "/containers/attach-resize/attach?stream=1&stdin=1&stdout=1")
		defer connection.Close()
		if !strings.Contains(response, "101") {
			t.Fatalf("attach did not upgrade: %q", response)
		}
		var request AttachRequest
		select {
		case request = <-runtime.request:
		case <-time.After(3 * time.Second):
			t.Fatal("attach runtime was not called")
		}
		if request.Resize == nil {
			t.Fatal("TTY attach did not receive a resize queue")
		}
		responseHTTP, err := http.Post(server.URL+"/containers/"+container.Name+"/resize?h=33&w=101", "application/json", nil)
		if err != nil {
			t.Fatal(err)
		}
		responseHTTP.Body.Close()
		if responseHTTP.StatusCode != http.StatusOK {
			t.Fatalf("container resize returned %d", responseHTTP.StatusCode)
		}
		select {
		case size := <-runtime.sizes:
			if size.Width != 101 || size.Height != 33 {
				t.Fatalf("attach received resize %#v, want 101x33", size)
			}
		case <-time.After(time.Second):
			t.Fatal("attach did not receive resize")
		}
	})

	t.Run("exec", func(t *testing.T) {
		engine, _, _ := newTestEngine(t, nil)
		container := runningResizeContainer(t, engine, "exec-wire-container", "exec-wire")
		exec := ExecRecord{
			ID: "exec-wire-id", ContainerID: container.ID, Created: time.Now().UTC(),
			Cmd: []string{"sh"}, Tty: true, AttachStdout: true, AttachStderr: true,
		}
		if _, err := engine.store(context.Background(), "exec", exec.ID, exec); err != nil {
			t.Fatal(err)
		}
		runtime := &resizeExecRuntime{request: make(chan ExecRequest, 1), sizes: make(chan TerminalSize, 1), done: make(chan struct{})}
		engine.runtime = runtime
		engine.routes()
		server := httptest.NewServer(engine)
		defer server.Close()

		connection, _, response := hijackedPost(t, strings.TrimPrefix(server.URL, "http://"), "/exec/"+exec.ID+"/start")
		defer connection.Close()
		if !strings.Contains(response, "101") {
			t.Fatalf("exec did not upgrade: %q", response)
		}
		var request ExecRequest
		select {
		case request = <-runtime.request:
		case <-time.After(3 * time.Second):
			t.Fatal("exec runtime was not called")
		}
		if request.Resize == nil {
			t.Fatal("TTY exec did not receive a resize queue")
		}
		responseHTTP, err := http.Post(server.URL+"/exec/"+exec.ID+"/resize?h=44&w=120", "application/json", nil)
		if err != nil {
			t.Fatal(err)
		}
		responseHTTP.Body.Close()
		if responseHTTP.StatusCode != http.StatusOK {
			t.Fatalf("exec resize returned %d", responseHTTP.StatusCode)
		}
		select {
		case size := <-runtime.sizes:
			if size.Width != 120 || size.Height != 44 {
				t.Fatalf("exec received resize %#v, want 120x44", size)
			}
		case <-time.After(time.Second):
			t.Fatal("exec did not receive resize")
		}
		select {
		case <-runtime.done:
		case <-time.After(3 * time.Second):
			t.Fatal("exec handler did not finish")
		}
	})
}

type resizeExecRuntime struct {
	request chan ExecRequest
	sizes   chan TerminalSize
	done    chan struct{}
}

func (r *resizeExecRuntime) Logs(context.Context, string, types.UID, string, LogOptions) (io.ReadCloser, error) {
	return io.NopCloser(strings.NewReader("")), nil
}
func (*resizeExecRuntime) Attach(context.Context, AttachRequest) error { return nil }
func (r *resizeExecRuntime) Exec(_ context.Context, request ExecRequest) (int, error) {
	defer close(r.done)
	r.request <- request
	if request.Resize != nil {
		if size, ok := <-request.Resize; ok {
			r.sizes <- size
		}
	}
	return 0, nil
}
