package engine

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

type websocketEchoRuntime struct {
	request AttachRequest
}

func (*websocketEchoRuntime) Logs(context.Context, string, types.UID, string, LogOptions) (io.ReadCloser, error) {
	return io.NopCloser(&emptyReader{}), nil
}

func (r *websocketEchoRuntime) Attach(_ context.Context, request AttachRequest) error {
	r.request = request
	payload := make([]byte, len("hello"))
	if _, err := io.ReadFull(request.In, payload); err != nil {
		return err
	}
	_, err := request.Out.Write(append([]byte("echo:"), payload...))
	return err
}

func (*websocketEchoRuntime) Exec(context.Context, ExecRequest) (int, error) { return 0, nil }

func websocketURL(server *httptest.Server, path string) string {
	return "ws" + strings.TrimPrefix(server.URL, "http") + path
}

func TestAttachWebSocketBeforeStartStreamsRawLogFrames(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "container-attach-ws", "attach-ws", nil, "")
	reader, writer := io.Pipe()
	engine.runtime = attachLogsRuntime{logs: reader}
	engine.routes()
	server := httptest.NewServer(engine)
	defer server.Close()

	connection, response, err := websocket.DefaultDialer.Dial(
		websocketURL(server, "/containers/attach-ws/attach/ws?stream=1&stdout=1&stderr=1"),
		nil,
	)
	if err != nil {
		if response != nil {
			t.Fatalf("attach/ws handshake failed with HTTP %d: %v", response.StatusCode, err)
		}
		t.Fatal(err)
	}
	defer connection.Close()
	_ = connection.SetReadDeadline(time.Now().Add(3 * time.Second))

	pod := &core.Pod{ObjectMeta: engine.metadata("pod", container.ID)}
	pod.UID = types.UID("pod-attach-ws-uid")
	pod.Labels[containerLabel] = shortID(container.ID)
	pod.Status.PodIP = "10.0.0.8"
	pod.Status.Phase = core.PodRunning
	pod.Status.ContainerStatuses = []core.ContainerStatus{{Name: workloadContainer}}
	pod.Status.ContainerStatuses[0].State.Running = &core.ContainerStateRunning{StartedAt: meta.Now()}
	if _, err := client.CoreV1().Pods(engine.namespace).Create(context.Background(), pod, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(writer, "hello over websocket\n"); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	messageType, payload, err := connection.ReadMessage()
	if err != nil {
		t.Fatal(err)
	}
	if messageType != websocket.BinaryMessage {
		t.Fatalf("attach/ws message type = %d, want binary", messageType)
	}
	if string(payload) != "hello over websocket\n" {
		t.Fatalf("attach/ws payload = %q", payload)
	}
}

func TestAttachWebSocketBridgesStdinAndStdout(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "container-attach-ws-input", "attach-ws-input", nil, "")
	pod := addArchiveTestPod(t, engine, container)
	runtime := &websocketEchoRuntime{}
	engine.runtime = runtime
	engine.routes()
	server := httptest.NewServer(engine)
	defer server.Close()

	connection, response, err := websocket.DefaultDialer.Dial(
		websocketURL(server, "/containers/attach-ws-input/attach/ws?stream=1&stdin=1&stdout=1&stderr=1"),
		nil,
	)
	if err != nil {
		if response != nil {
			t.Fatalf("attach/ws handshake failed with HTTP %d: %v", response.StatusCode, err)
		}
		t.Fatal(err)
	}
	defer connection.Close()
	_ = connection.SetReadDeadline(time.Now().Add(3 * time.Second))
	if err := connection.WriteMessage(websocket.BinaryMessage, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	messageType, payload, err := connection.ReadMessage()
	if err != nil {
		t.Fatal(err)
	}
	if messageType != websocket.BinaryMessage || string(payload) != "echo:hello" {
		t.Fatalf("attach/ws response = type %d payload %q", messageType, payload)
	}
	if !runtime.request.Stdin || !runtime.request.Stdout || !runtime.request.Stderr {
		t.Fatalf("attach/ws request flags = %+v", runtime.request)
	}
	if runtime.request.Pod != pod.Name || runtime.request.PodUID != pod.UID || runtime.request.Container != workloadContainer {
		t.Fatalf("attach/ws used the wrong owned workload identity: %+v", runtime.request)
	}
}

func TestAttachWebSocketMissingContainerDoesNotUpgrade(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	engine.routes()
	server := httptest.NewServer(engine)
	defer server.Close()

	connection, response, err := websocket.DefaultDialer.Dial(
		websocketURL(server, "/containers/missing/attach/ws?stream=1&stdout=1"),
		nil,
	)
	if err == nil {
		connection.Close()
		t.Fatal("attach/ws unexpectedly upgraded a missing container")
	}
	if response == nil {
		t.Fatalf("attach/ws missing container returned no HTTP response: %v", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusNotFound {
		t.Fatalf("attach/ws missing container status = %d, want 404", response.StatusCode)
	}
}
