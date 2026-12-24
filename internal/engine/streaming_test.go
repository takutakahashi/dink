package engine

import (
	"bufio"
	"context"
	"encoding/binary"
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

type attachLogsRuntime struct {
	logs io.ReadCloser
}

func (r attachLogsRuntime) Logs(context.Context, string, types.UID, string, LogOptions) (io.ReadCloser, error) {
	return r.logs, nil
}
func (attachLogsRuntime) Attach(context.Context, AttachRequest) error    { return nil }
func (attachLogsRuntime) Exec(context.Context, ExecRequest) (int, error) { return 0, nil }

type retainedLogsRuntime struct {
	pod       string
	podUID    types.UID
	container string
}

func (r *retainedLogsRuntime) Logs(_ context.Context, pod string, podUID types.UID, container string, _ LogOptions) (io.ReadCloser, error) {
	r.pod, r.podUID, r.container = pod, podUID, container
	return io.NopCloser(strings.NewReader("peer natural exit\n")), nil
}
func (*retainedLogsRuntime) Attach(context.Context, AttachRequest) error    { return nil }
func (*retainedLogsRuntime) Exec(context.Context, ExecRequest) (int, error) { return 0, nil }

type drainingAttachRuntime struct {
	logs io.ReadCloser
}

func (r *drainingAttachRuntime) Logs(context.Context, string, types.UID, string, LogOptions) (io.ReadCloser, error) {
	return r.logs, nil
}
func (*drainingAttachRuntime) Attach(context.Context, AttachRequest) error    { return nil }
func (*drainingAttachRuntime) Exec(context.Context, ExecRequest) (int, error) { return 0, nil }

type blockingAttachLogsRuntime struct {
	started chan struct{}
}

func (r *blockingAttachLogsRuntime) Logs(ctx context.Context, _ string, _ types.UID, _ string, _ LogOptions) (io.ReadCloser, error) {
	close(r.started)
	<-ctx.Done()
	return nil, ctx.Err()
}
func (*blockingAttachLogsRuntime) Attach(context.Context, AttachRequest) error    { return nil }
func (*blockingAttachLogsRuntime) Exec(context.Context, ExecRequest) (int, error) { return 0, nil }

func hijackedPost(t *testing.T, address, path string) (net.Conn, *bufio.Reader, string) {
	t.Helper()
	connection, err := net.Dial("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	request := "POST " + path + " HTTP/1.1\r\nHost: dink\r\nConnection: Upgrade\r\nUpgrade: tcp\r\nContent-Length: 0\r\n\r\n"
	if _, err := io.WriteString(connection, request); err != nil {
		connection.Close()
		t.Fatal(err)
	}
	reader := bufio.NewReader(connection)
	status, err := reader.ReadString('\n')
	if err != nil {
		connection.Close()
		t.Fatal(err)
	}
	headers := ""
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			connection.Close()
			t.Fatal(err)
		}
		if line == "\r\n" {
			break
		}
		headers += line
	}
	return connection, reader, status + headers
}

func readDockerFrame(t *testing.T, reader io.Reader) (byte, []byte) {
	t.Helper()
	header := make([]byte, 8)
	if _, err := io.ReadFull(reader, header); err != nil {
		t.Fatal(err)
	}
	size := binary.BigEndian.Uint32(header[4:])
	payload := make([]byte, size)
	if _, err := io.ReadFull(reader, payload); err != nil {
		t.Fatal(err)
	}
	return header[0], payload
}

func TestAttachBeforeStartUpgradesWithoutMutationLockAndStreamsLogs(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "container-attach", "attach-me", nil, "")
	reader, writer := io.Pipe()
	engine.runtime = attachLogsRuntime{logs: reader}
	engine.routes()
	server := httptest.NewServer(engine)
	defer server.Close()

	// docker run/start attaches before starting. The attach handler must not
	// hold the mutation lock while it waits for the Pod, otherwise the
	// concurrent start request cannot create it.
	engine.mutate.Lock()
	connection, buffered, response := hijackedPost(t, strings.TrimPrefix(server.URL, "http://"), "/containers/attach-me/attach?stream=1&stdout=1&stderr=1")
	defer connection.Close()
	if !strings.Contains(response, "101") {
		engine.mutate.Unlock()
		t.Fatalf("attach did not upgrade for a created container: %q", response)
	}
	if !strings.Contains(response, "application/vnd.docker.multiplexed-stream") {
		t.Errorf("attach returned the wrong content type: %q", response)
	}
	engine.mutate.Unlock()

	pod := &core.Pod{ObjectMeta: engine.metadata("pod", container.ID)}
	pod.UID = types.UID("pod-attach-uid")
	pod.Labels[containerLabel] = shortID(container.ID)
	pod.Status.PodIP = "10.0.0.7"
	pod.Status.Phase = core.PodRunning
	pod.Status.ContainerStatuses = []core.ContainerStatus{{Name: workloadContainer}}
	pod.Status.ContainerStatuses[0].State.Running = &core.ContainerStateRunning{StartedAt: meta.Now()}
	if _, err := client.CoreV1().Pods(engine.namespace).Create(context.Background(), pod, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(writer, "hello from a compose run\n"); err != nil {
		t.Fatal(err)
	}
	writer.Close()

	stream, payload := readDockerFrame(t, buffered)
	if stream != streamStdout || string(payload) != "hello from a compose run\n" {
		t.Fatalf("unexpected attach frame: stream=%d payload=%q", stream, payload)
	}
}

func TestWaitForAttachReturnsOwnedPodOnly(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "container-owned", "owned", nil, "")
	pod := &core.Pod{ObjectMeta: engine.metadata("pod", container.ID)}
	pod.UID = types.UID("uid-owned")
	pod.Labels[containerLabel] = shortID(container.ID)
	if _, err := client.CoreV1().Pods(engine.namespace).Create(context.Background(), pod, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	pendingCtx, pendingCancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer pendingCancel()
	if _, err := engine.waitForAttach(pendingCtx, container.ID); err == nil {
		t.Fatal("attach accepted a Pod that had not started")
	}
	pod.Status.Phase = core.PodFailed
	pod.Status.ContainerStatuses = []core.ContainerStatus{{Name: workloadContainer}}
	pod.Status.ContainerStatuses[0].State.Terminated = &core.ContainerStateTerminated{ExitCode: 1}
	if _, err := client.CoreV1().Pods(engine.namespace).UpdateStatus(context.Background(), pod, meta.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	got, err := engine.waitForAttach(ctx, container.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.UID != types.UID("uid-owned") {
		t.Fatalf("waitForAttach returned the wrong pod: %s", got.UID)
	}
}

func TestWaitForAttachAbortsWhenContainerRecordRemoved(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "container-removed-during-attach", "removed-during-attach", nil, "")
	record, _, err := engine.findContainer(context.Background(), container.ID)
	if err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() {
		_, err := engine.waitForAttach(context.Background(), container.ID)
		result <- err
	}()
	time.Sleep(100 * time.Millisecond)
	if err := engine.removeRecord(context.Background(), record); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("waitForAttach succeeded after its container record was removed")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("waitForAttach kept polling after its container record was removed")
	}
}

func TestAutoRemoveWaitsForAcceptedAttachToDrain(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "container-attach-drain", "attach-drain", nil, "")
	record, current, err := engine.findContainer(context.Background(), container.ID)
	if err != nil {
		t.Fatal(err)
	}
	current.AutoRemove = true
	current.StartGeneration = 1
	if err := engine.updateRecord(context.Background(), record, current); err != nil {
		t.Fatal(err)
	}
	pod := &core.Pod{ObjectMeta: engine.metadata("pod", container.ID)}
	pod.UID = types.UID("attach-drain-pod-uid")
	pod.Labels[containerLabel] = shortID(container.ID)
	pod.Status.Phase = core.PodSucceeded
	pod.Status.ContainerStatuses = []core.ContainerStatus{{Name: workloadContainer, State: core.ContainerState{Terminated: &core.ContainerStateTerminated{ExitCode: 0}}}}
	if _, err := client.CoreV1().Pods(engine.namespace).Create(context.Background(), pod, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	reader, writer := io.Pipe()
	engine.runtime = &drainingAttachRuntime{logs: reader}
	engine.routes()
	server := httptest.NewServer(engine)
	defer server.Close()

	connection, buffered, response := hijackedPost(t, strings.TrimPrefix(server.URL, "http://"), "/containers/attach-drain/attach?stream=1&stdout=1&stderr=1&logs=1")
	defer connection.Close()
	if !strings.Contains(response, "101") {
		t.Fatalf("attach did not upgrade: %q", response)
	}
	if _, err := io.WriteString(writer, "drain-proof\n"); err != nil {
		t.Fatal(err)
	}
	stream, payload := readDockerFrame(t, buffered)
	if stream != streamStdout || string(payload) != "drain-proof\n" {
		t.Fatalf("unexpected attach frame: stream=%d payload=%q", stream, payload)
	}

	removed := make(chan error, 1)
	go func() {
		removed <- engine.finishAutoRemove(context.Background(), pod, current.ID, current.StartGeneration)
	}()
	select {
	case err := <-removed:
		t.Fatalf("auto-remove deleted resources while an attach was still draining: %v", err)
	case <-time.After(300 * time.Millisecond):
	}

	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-removed:
		if err != nil {
			t.Fatalf("finishAutoRemove: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("auto-remove did not resume after the attach drained")
	}
	if _, _, err := engine.findContainer(context.Background(), current.ID); statusOf(err) != 404 {
		t.Fatalf("container record still exists after auto-remove: %v", err)
	}
}

func TestAttachStopsWhenBackingPodIsDeleted(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "container-attach-pod-gone", "attach-pod-gone", nil, "")
	pod := &core.Pod{ObjectMeta: engine.metadata("pod", container.ID)}
	pod.UID = types.UID("attach-pod-gone-uid")
	pod.Labels[containerLabel] = shortID(container.ID)
	pod.Status.Phase = core.PodSucceeded
	pod.Status.ContainerStatuses = []core.ContainerStatus{{Name: workloadContainer, State: core.ContainerState{Terminated: &core.ContainerStateTerminated{ExitCode: 0}}}}
	if _, err := client.CoreV1().Pods(engine.namespace).Create(context.Background(), pod, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	runtime := &blockingAttachLogsRuntime{started: make(chan struct{})}
	engine.runtime = runtime
	engine.routes()
	server := httptest.NewServer(engine)
	defer server.Close()

	connection, _, response := hijackedPost(t, strings.TrimPrefix(server.URL, "http://"), "/containers/attach-pod-gone/attach?stream=1&stdout=1&stderr=1&logs=1")
	defer connection.Close()
	if !strings.Contains(response, "101") {
		t.Fatalf("attach did not upgrade: %q", response)
	}
	select {
	case <-runtime.started:
	case <-time.After(2 * time.Second):
		t.Fatal("attach did not start the log stream")
	}
	if err := client.CoreV1().Pods(engine.namespace).Delete(context.Background(), pod.Name, meta.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := connection.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	buffer := make([]byte, 1)
	if _, err := connection.Read(buffer); err != io.EOF {
		t.Fatalf("attach connection remained open after Pod deletion: %v", err)
	}
}

func TestContainerLogsAllowsNaturallyExitedGroupMemberWithRetainedPod(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	_, member, pod := groupTestRecords(t, engine, client)
	pod.Status.ContainerStatuses[1].State = core.ContainerState{Terminated: &core.ContainerStateTerminated{ExitCode: 23}}
	if _, err := client.CoreV1().Pods(engine.namespace).UpdateStatus(context.Background(), pod, meta.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if state := engine.stateFor(context.Background(), member, pod); state.Running || state.ExitCode != 23 {
		t.Fatalf("test member is not naturally exited: %#v", state)
	}
	runtime := &retainedLogsRuntime{}
	engine.runtime = runtime
	engine.routes()
	server := httptest.NewServer(engine)
	defer server.Close()

	response, err := http.Get(server.URL + "/containers/peer/logs?stdout=1")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("logs for an exited group member returned %s", response.Status)
	}
	stream, payload := readDockerFrame(t, response.Body)
	if stream != streamStdout || string(payload) != "peer natural exit\n" {
		t.Fatalf("unexpected log frame: stream=%d payload=%q", stream, payload)
	}
	if runtime.pod != pod.Name || runtime.podUID != pod.UID || runtime.container != member.MemberContainer {
		t.Fatalf("logs used pod=%q uid=%q container=%q", runtime.pod, runtime.podUID, runtime.container)
	}
}

func TestWaitForAttachSurvivesStoppedRecordForRestart(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "container-restart-attach", "restart-attach", nil, "")
	record, current, err := engine.findContainer(context.Background(), container.ID)
	if err != nil {
		t.Fatal(err)
	}
	current.StartGeneration = 1
	current.Stopped = &ContainerState{Status: "exited", ExitCode: 0}
	if err := engine.updateRecord(context.Background(), record, current); err != nil {
		t.Fatal(err)
	}
	type attachResult struct {
		pod *core.Pod
		err error
	}
	done := make(chan attachResult, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go func() {
		pod, err := engine.waitForAttach(ctx, container.ID)
		done <- attachResult{pod: pod, err: err}
	}()
	// Match docker restart -a ordering: the attach observes the stopped
	// record before start creates the replacement Pod.
	time.Sleep(400 * time.Millisecond)
	select {
	case got := <-done:
		t.Fatalf("waitForAttach rejected an attach racing a restart: %v", got.err)
	default:
	}
	pod := &core.Pod{ObjectMeta: engine.metadata("pod", container.ID)}
	pod.UID = types.UID("restart-attach-uid")
	pod.Labels[containerLabel] = shortID(container.ID)
	pod.Status.Phase = core.PodRunning
	pod.Status.ContainerStatuses = []core.ContainerStatus{{Name: workloadContainer}}
	pod.Status.ContainerStatuses[0].State.Running = &core.ContainerStateRunning{StartedAt: meta.Now()}
	if _, err := client.CoreV1().Pods(engine.namespace).Create(context.Background(), pod, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-done:
		if got.err != nil {
			t.Fatalf("waitForAttach: %v", got.err)
		}
		if got.pod.UID != pod.UID {
			t.Fatalf("waitForAttach returned the wrong Pod: %s", got.pod.UID)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("waitForAttach did not accept the replacement Pod")
	}
}
