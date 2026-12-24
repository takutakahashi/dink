package engine

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/httpstream"
	"k8s.io/apimachinery/pkg/util/httpstream/spdy"
	"k8s.io/client-go/kubernetes"
	restclient "k8s.io/client-go/rest"
)

// execTestServer emulates the kubelet SPDY exec endpoint closely enough to
// exercise client-go's real remotecommand executor, including its stdin
// handling. stdoutFirst controls whether stdout is written before or after
// the stdin stream reaches EOF.
type execTestServer struct {
	stdoutFirst bool
	pod         *core.Pod
}

func (s *execTestServer) handler(t *testing.T) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/exec") {
			s.serveExec(t, w, r)
			return
		}
		if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/pods/") {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(s.pod)
			return
		}
		http.NotFound(w, r)
	}
}

func (s *execTestServer) serveExec(t *testing.T, w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	wantStdin := query.Get("stdin") == "1" || query.Get("stdin") == "true"
	wantStdout := query.Get("stdout") == "1" || query.Get("stdout") == "true"
	wantStderr := query.Get("stderr") == "1" || query.Get("stderr") == "true"
	if _, err := httpstream.Handshake(r, w, []string{"v4.channel.k8s.io", "v3.channel.k8s.io", "v2.channel.k8s.io", "channel.k8s.io"}); err != nil {
		t.Logf("handshake: %v", err)
		return
	}
	upgrader := spdy.NewResponseUpgrader()
	var mu sync.Mutex
	var stdin, stdout, stderr, status httpstream.Stream
	created := make(chan struct{}, 8)
	conn := upgrader.UpgradeResponse(w, r, func(stream httpstream.Stream, _ <-chan struct{}) error {
		mu.Lock()
		switch stream.Headers().Get(core.StreamType) {
		case core.StreamTypeStdin:
			stdin = stream
		case core.StreamTypeStdout:
			stdout = stream
		case core.StreamTypeStderr:
			stderr = stream
		case core.StreamTypeError:
			status = stream
		}
		mu.Unlock()
		created <- struct{}{}
		return nil
	})
	if conn == nil {
		return
	}
	defer conn.Close()
	deadline := time.After(5 * time.Second)
	for {
		mu.Lock()
		ready := status != nil && (!wantStdout || stdout != nil) && (!wantStderr || stderr != nil) && (!wantStdin || stdin != nil)
		mu.Unlock()
		if ready {
			break
		}
		select {
		case <-created:
		case <-deadline:
			t.Logf("timed out waiting for streams stdin=%v stdout=%v stderr=%v status=%v", stdin != nil, stdout != nil, stderr != nil, status != nil)
			return
		}
	}
	mu.Lock()
	in, out, errStream, st := stdin, stdout, stderr, status
	mu.Unlock()
	if s.stdoutFirst && out != nil {
		_, _ = io.WriteString(out, "nameserver 10.53.0.10\n")
		_ = out.Close()
		out = nil
	}
	stdinDone := make(chan struct{})
	if in != nil {
		go func() {
			defer close(stdinDone)
			_, _ = io.Copy(io.Discard, in)
			_ = in.Close()
		}()
	} else {
		close(stdinDone)
	}
	if !s.stdoutFirst {
		<-stdinDone
	}
	if out != nil {
		_, _ = io.WriteString(out, "nameserver 10.53.0.10\n")
		_ = out.Close()
	}
	if errStream != nil {
		_ = errStream.Close()
	}
	if st != nil {
		payload, _ := json.Marshal(meta.Status{Status: meta.StatusSuccess})
		_, _ = st.Write(payload)
		_ = st.Close()
	}
}

// immediateEOFReader returns EOF on the first read, like a stdin pipe whose
// writer already closed (Compose -T with no interactive input).
type immediateEOFReader struct{}

func (immediateEOFReader) Read([]byte) (int, error) { return 0, io.EOF }

// openStdinReader never returns EOF until released, like a terminal.
type openStdinReader struct{ release chan struct{} }

func (r openStdinReader) Read([]byte) (int, error) {
	<-r.release
	return 0, io.EOF
}

func testExecWithStdin(t *testing.T, stdoutFirst bool, stdin io.Reader) (string, int, error) {
	t.Helper()
	e, _, _ := newTestEngine(t, nil)
	pod := &core.Pod{ObjectMeta: e.metadata("pod", "exec-pod")}
	pod.UID = types.UID("exec-pod-uid")
	pod.Labels[baseLabel] = "true"
	pod.Labels[ownerLabel] = string(e.instanceID())
	pod.Labels[scopeHashLabel] = digest(e.scope)[:16]
	pod.Labels[kindLabel] = "pod"
	pod.TypeMeta = meta.TypeMeta{Kind: "Pod", APIVersion: "v1"}

	host := &execTestServer{stdoutFirst: stdoutFirst, pod: pod}
	server := httptest.NewServer(host.handler(t))
	defer server.Close()
	config := &restclient.Config{Host: server.URL}
	client, err := kubernetes.NewForConfig(config)
	if err != nil {
		t.Fatal(err)
	}
	runtime, err := NewKubeRuntime(client, e.namespace, config, e.instanceID(), digest(e.scope)[:16])
	if err != nil {
		t.Fatal(err)
	}
	var stdout, stderr strings.Builder
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	code, execErr := runtime.Exec(ctx, ExecRequest{
		Namespace: e.namespace, Pod: pod.Name, PodUID: pod.UID, Container: workloadContainer,
		Command: []string{"cat", "/etc/resolv.conf"},
		Stdin:   stdin,
		Stdout:  &stdout, Stderr: &stderr,
	})
	return stdout.String(), code, execErr
}

func TestKubeRuntimeExecStdinVariants(t *testing.T) {
	t.Run("no-stdin/stdout-first", func(t *testing.T) {
		out, code, err := testExecWithStdin(t, true, nil)
		if err != nil || code != 0 || !strings.Contains(out, "nameserver") {
			t.Fatalf("out=%q code=%d err=%v", out, code, err)
		}
	})
	t.Run("open-stdin/stdout-first", func(t *testing.T) {
		release := make(chan struct{})
		defer close(release)
		out, code, err := testExecWithStdin(t, true, openStdinReader{release: release})
		if err != nil || code != 0 || !strings.Contains(out, "nameserver") {
			t.Fatalf("out=%q code=%d err=%v", out, code, err)
		}
	})
	t.Run("eof-stdin/stdout-first", func(t *testing.T) {
		out, code, err := testExecWithStdin(t, true, immediateEOFReader{})
		if err != nil || code != 0 || !strings.Contains(out, "nameserver") {
			t.Fatalf("out=%q code=%d err=%v", out, code, err)
		}
	})
	t.Run("eof-stdin/stdout-after-eof", func(t *testing.T) {
		out, code, err := testExecWithStdin(t, false, immediateEOFReader{})
		if err != nil || code != 0 || !strings.Contains(out, "nameserver") {
			t.Fatalf("out=%q code=%d err=%v", out, code, err)
		}
	})
}
