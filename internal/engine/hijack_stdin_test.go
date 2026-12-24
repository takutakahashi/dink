package engine

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// stdinEOFProbeRuntime reads the exec stdin to EOF, records whether the
// request context survived that EOF, and only then writes stdout. It mirrors
// a command such as `cat /etc/resolv.conf` that ignores stdin but whose
// output must still be delivered after the Docker client half-closes.
type stdinEOFProbeRuntime struct {
	got      string
	ctxErr   error
	execDone chan struct{}
}

func (r *stdinEOFProbeRuntime) Attach(context.Context, AttachRequest) error { return nil }
func (r *stdinEOFProbeRuntime) Logs(context.Context, string, types.UID, string, LogOptions) (io.ReadCloser, error) {
	return io.NopCloser(strings.NewReader("")), nil
}
func (r *stdinEOFProbeRuntime) Exec(ctx context.Context, request ExecRequest) (int, error) {
	defer close(r.execDone)
	if request.Stdin == nil {
		return -1, errors.New("stdin was not attached")
	}
	payload, readErr := io.ReadAll(request.Stdin)
	r.got = string(payload)
	if readErr != nil && !errors.Is(readErr, io.EOF) {
		return -1, readErr
	}
	r.ctxErr = ctx.Err()
	if _, err := io.WriteString(request.Stdout, "probe\n"); err != nil {
		return -1, err
	}
	return 0, nil
}

// TestExecStdinHalfCloseDoesNotCancelStream is the regression for `docker
// exec -i` producing no stdout against Kubernetes. Reading a hijacked
// connection through net/http's connReader to EOF cancels the request
// context; dink must read the raw connection instead.
func TestExecStdinHalfCloseDoesNotCancelStream(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "container-stdin", "stdin-target", nil, "")
	pod := &core.Pod{ObjectMeta: engine.metadata("pod", container.ID)}
	pod.UID = types.UID("pod-stdin-uid")
	pod.Labels[containerLabel] = shortID(container.ID)
	pod.Status.PodIP = "10.0.0.21"
	pod.Status.Phase = core.PodRunning
	pod.Status.ContainerStatuses = []core.ContainerStatus{{Name: workloadContainer}}
	pod.Status.ContainerStatuses[0].State.Running = &core.ContainerStateRunning{StartedAt: meta.Now()}
	if _, err := client.CoreV1().Pods(engine.namespace).Create(context.Background(), pod, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	execID := "exec-stdin-regression"
	exec := ExecRecord{
		ID: execID, ContainerID: container.ID, Created: time.Now().UTC(),
		Cmd: []string{"cat", "/etc/resolv.conf"}, AttachStdin: true, AttachStdout: true, AttachStderr: true,
	}
	if _, err := engine.store(context.Background(), "exec", execID, exec); err != nil {
		t.Fatal(err)
	}
	runtime := &stdinEOFProbeRuntime{execDone: make(chan struct{})}
	engine.runtime = runtime
	engine.routes()
	server := httptest.NewServer(engine)
	defer server.Close()

	connection, buffered, response := hijackedPost(t, strings.TrimPrefix(server.URL, "http://"), "/exec/"+execID+"/start")
	defer connection.Close()
	if !strings.Contains(response, "101") {
		t.Fatalf("exec did not upgrade: %q", response)
	}
	if _, err := io.WriteString(connection, "hello stdin"); err != nil {
		t.Fatal(err)
	}
	if tcp, ok := connection.(*net.TCPConn); ok {
		if err := tcp.CloseWrite(); err != nil {
			t.Fatal(err)
		}
	} else {
		t.Fatalf("hijacked connection is %T, want *net.TCPConn", connection)
	}

	stream, payload := readDockerFrame(t, buffered)
	if stream != streamStdout || string(payload) != "probe\n" {
		t.Fatalf("unexpected exec frame: stream=%d payload=%q", stream, payload)
	}
	select {
	case <-runtime.execDone:
	case <-time.After(5 * time.Second):
		t.Fatal("exec did not finish")
	}
	if runtime.got != "hello stdin" {
		t.Fatalf("exec stdin = %q, want %q", runtime.got, "hello stdin")
	}
	if runtime.ctxErr != nil {
		t.Fatalf("stdin EOF canceled the stream context: %v", runtime.ctxErr)
	}
}

// TestHijackedInputHalfCloseKeepsRequestContext verifies the low-level
// helper: bytes already buffered by net/http are preserved, later bytes come
// from the raw connection, and a client half-close does not cancel the
// handler's request context.
func TestHijackedInputHalfCloseKeepsRequestContext(t *testing.T) {
	type result struct {
		payload string
		ctxErr  error
	}
	results := make(chan result, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		connection, buffered, err := hijackConnection(w)
		if err != nil {
			t.Errorf("hijack: %v", err)
			return
		}
		defer connection.Close()
		if err := writeUpgrade(buffered, false); err != nil {
			t.Errorf("upgrade: %v", err)
			return
		}
		payload, _ := io.ReadAll(hijackedInput(connection, buffered))
		results <- result{payload: string(payload), ctxErr: r.Context().Err()}
	}))
	defer server.Close()

	connection, err := net.Dial("tcp", strings.TrimPrefix(server.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	// "early" is coalesced with the request so net/http buffers it; "late" is
	// written after the upgrade.
	if _, err := io.WriteString(connection, "POST / HTTP/1.1\r\nHost: dink\r\nConnection: Upgrade\r\nUpgrade: tcp\r\nContent-Length: 0\r\n\r\nearly"); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(connection)
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		if line == "\r\n" {
			break
		}
	}
	if _, err := io.WriteString(connection, "late"); err != nil {
		t.Fatal(err)
	}
	if tcp, ok := connection.(*net.TCPConn); ok {
		if err := tcp.CloseWrite(); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case got := <-results:
		if got.payload != "earlylate" {
			t.Fatalf("input = %q, want earlylate", got.payload)
		}
		if got.ctxErr != nil {
			t.Fatalf("half-close canceled the request context: %v", got.ctxErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not finish")
	}
}
