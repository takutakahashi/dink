package engine

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// recordingExecRuntime writes fixed output and records whether stdin was
// attached. It deliberately never reads stdin, mirroring a container command
// such as `cat /etc/resolv.conf` that does not consume standard input.
type recordingExecRuntime struct {
	stdinAttached bool
	lastRequest   ExecRequest
}

func (recordingExecRuntime) Attach(context.Context, AttachRequest) error { return nil }
func (recordingExecRuntime) Logs(context.Context, string, types.UID, string, LogOptions) (io.ReadCloser, error) {
	return io.NopCloser(strings.NewReader("")), nil
}
func (r *recordingExecRuntime) Exec(_ context.Context, request ExecRequest) (int, error) {
	r.lastRequest = request
	if request.Stdin != nil {
		r.stdinAttached = true
	}
	if request.Stdout != nil {
		_, _ = io.WriteString(request.Stdout, "nameserver 10.53.0.10\n")
	}
	if request.Stderr != nil {
		_, _ = io.WriteString(request.Stderr, "")
	}
	return 0, nil
}

// TestComposeExecAgainstEngine drives the real `docker compose exec` client
// against the engine. This is the regression for the live finding that
// Compose exec -T (attached stdin, no TTY) produced no visible stdout.
func TestComposeExecAgainstEngine(t *testing.T) {
	if os.Getenv("DINK_SKIP_DOCKER_CLI_TESTS") == "1" {
		t.Skip("DINK_SKIP_DOCKER_CLI_TESTS=1")
	}
	docker, err := exec.LookPath("docker")
	if err != nil {
		t.Skip("docker CLI not available")
	}
	if err := exec.Command(docker, "compose", "version").Run(); err != nil {
		t.Skip("docker compose plugin not available")
	}

	engine, client, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "container-compose-exec", "dinkexec-client-1", nil, "")
	container.Config.Tty = false
	container.Config.Labels = map[string]string{
		"com.docker.compose.project":     "dinkexec",
		"com.docker.compose.service":     "client",
		"com.docker.compose.config-hash": "test",
	}
	if err := engine.updateRecord(context.Background(), mustRecord(t, engine, "container", container.Name), container); err != nil {
		t.Fatal(err)
	}
	pod := &core.Pod{ObjectMeta: engine.metadata("pod", container.ID)}
	pod.UID = types.UID("pod-compose-exec-uid")
	pod.Labels[containerLabel] = shortID(container.ID)
	pod.Status.PodIP = "10.0.0.9"
	pod.Status.Phase = core.PodRunning
	pod.Status.ContainerStatuses = []core.ContainerStatus{{Name: workloadContainer}}
	pod.Status.ContainerStatuses[0].State.Running = &core.ContainerStateRunning{StartedAt: meta.Now()}
	if _, err := client.CoreV1().Pods(engine.namespace).Create(context.Background(), pod, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	runtime := &recordingExecRuntime{}
	engine.runtime = runtime
	engine.routes()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Logf("%s %s", r.Method, r.URL.RequestURI())
		engine.ServeHTTP(w, r)
	}))
	defer server.Close()
	address := strings.TrimPrefix(server.URL, "http://")

	dir := t.TempDir()
	composeFile := filepath.Join(dir, "compose.yaml")
	if err := os.WriteFile(composeFile, []byte("services:\n  client:\n    image: busybox:1.37\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	command := exec.CommandContext(ctx, docker, "compose", "-p", "dinkexec", "-f", composeFile, "exec", "-T", "client", "cat", "/etc/resolv.conf")
	command.Env = append(os.Environ(), "DOCKER_HOST=tcp://"+address, "DOCKER_API_VERSION="+apiVersion)
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("docker compose exec failed: %v\n%s", err, output)
	}
	if !strings.Contains(string(output), "nameserver 10.53.0.10") {
		t.Fatalf("compose exec produced no stdout: %q (stdin attached=%v)", output, runtime.stdinAttached)
	}
	if !runtime.stdinAttached {
		t.Fatalf("compose did not attach stdin as expected; test may not exercise the failing path: %q", output)
	}
	req := runtime.lastRequest
	t.Logf("exec request: cmd=%#v env=%#v workdir=%q tty=%v stdout=%v stderr=%v",
		req.Command, req.Env, req.WorkingDir, req.Tty, req.Stdout != nil, req.Stderr != nil)
}

func mustRecord(t *testing.T, e *Engine, kind, name string) *core.ConfigMap {
	t.Helper()
	record, err := e.getRecord(context.Background(), kind, name)
	if err != nil {
		t.Fatalf("get record: %v", err)
	}
	return record
}
