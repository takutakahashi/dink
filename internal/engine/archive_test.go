package engine

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ulikunitz/xz"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

type archiveTestRuntime struct {
	output   []byte
	exitCode int
	err      error
	stderr   string
	execFunc func(ExecRequest) (int, error)
	requests []ExecRequest
	inputs   [][]byte
}

func (r *archiveTestRuntime) Logs(context.Context, string, types.UID, string, LogOptions) (io.ReadCloser, error) {
	return io.NopCloser(&emptyReader{}), nil
}

func (*archiveTestRuntime) Attach(context.Context, AttachRequest) error { return nil }

func (r *archiveTestRuntime) Exec(ctx context.Context, request ExecRequest) (int, error) {
	r.requests = append(r.requests, request)
	if r.execFunc != nil {
		return r.execFunc(request)
	}
	if request.Stdin != nil {
		payload, err := io.ReadAll(request.Stdin)
		if err != nil {
			return -1, err
		}
		r.inputs = append(r.inputs, payload)
	}
	if request.Stderr != nil && r.stderr != "" {
		_, _ = io.WriteString(request.Stderr, r.stderr)
	}
	if request.Stdout != nil {
		for offset := 0; offset < len(r.output); {
			select {
			case <-ctx.Done():
				return -1, ctx.Err()
			default:
			}
			end := offset + 4096
			if end > len(r.output) {
				end = len(r.output)
			}
			if _, err := request.Stdout.Write(r.output[offset:end]); err != nil {
				return -1, err
			}
			offset = end
		}
	}
	return r.exitCode, r.err
}

func archiveTestPod(t *testing.T, engine *Engine, container ContainerRecord) *core.Pod {
	t.Helper()
	pod := &core.Pod{ObjectMeta: engine.metadata("pod", container.ID)}
	pod.UID = types.UID("pod-" + container.ID)
	pod.Labels[containerLabel] = shortID(container.ID)
	pod.Status.PodIP = "10.0.0.42"
	pod.Status.Phase = core.PodRunning
	pod.Status.ContainerStatuses = []core.ContainerStatus{{Name: workloadContainer}}
	pod.Status.ContainerStatuses[0].State = core.ContainerState{Running: &core.ContainerStateRunning{StartedAt: meta.Now()}}
	return pod
}

func addArchiveTestPod(t *testing.T, engine *Engine, container ContainerRecord) *core.Pod {
	t.Helper()
	pod := archiveTestPod(t, engine, container)
	if _, err := engine.client.CoreV1().Pods(engine.namespace).Create(context.Background(), pod, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	return pod
}

func archiveTestBytes(t *testing.T, header tar.Header, content string) []byte {
	t.Helper()
	var archive bytes.Buffer
	writer := tar.NewWriter(&archive)
	if header.Mode == 0 {
		header.Mode = 0o640
	}
	if header.ModTime.IsZero() {
		header.ModTime = time.Unix(1700000000, 0).UTC()
	}
	if err := writer.WriteHeader(&header); err != nil {
		t.Fatal(err)
	}
	if content != "" {
		if _, err := io.WriteString(writer, content); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return archive.Bytes()
}

type archiveTestEntry struct {
	header  tar.Header
	content string
}

func archiveTestEntries(t *testing.T, entries ...archiveTestEntry) []byte {
	t.Helper()
	var archive bytes.Buffer
	writer := tar.NewWriter(&archive)
	for _, entry := range entries {
		header := entry.header
		if header.Mode == 0 {
			header.Mode = 0o640
		}
		if header.ModTime.IsZero() {
			header.ModTime = time.Unix(1700000000, 0).UTC()
		}
		if err := writer.WriteHeader(&header); err != nil {
			t.Fatal(err)
		}
		if entry.content != "" {
			if _, err := io.WriteString(writer, entry.content); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return archive.Bytes()
}

func archiveTestHeaders(t *testing.T, archive []byte) []tar.Header {
	t.Helper()
	reader := tar.NewReader(bytes.NewReader(archive))
	headers := []tar.Header{}
	for {
		header, err := reader.Next()
		if err == io.EOF {
			return headers
		}
		if err != nil {
			t.Fatal(err)
		}
		headers = append(headers, *header)
	}
}

func runArchiveShell(t *testing.T, script string, args ...string) (string, int) {
	t.Helper()
	command := exec.Command("/bin/sh", append([]string{"-c", script, "dink-test"}, args...)...)
	var stdout, stderr bytes.Buffer
	command.Stdout = &stdout
	command.Stderr = &stderr
	err := command.Run()
	if err == nil {
		return stdout.String(), 0
	}
	if exitErr, ok := err.(*exec.ExitError); ok {
		return stderr.String(), exitErr.ExitCode()
	}
	t.Fatalf("run archive helper: %v", err)
	return "", -1
}

func gzipArchiveBytes(t *testing.T, archive []byte) []byte {
	t.Helper()
	var compressed bytes.Buffer
	writer := gzip.NewWriter(&compressed)
	if _, err := writer.Write(archive); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return compressed.Bytes()
}

func xzArchiveBytes(t *testing.T, archive []byte) []byte {
	t.Helper()
	var compressed bytes.Buffer
	writer, err := xz.NewWriter(&compressed)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write(archive); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return compressed.Bytes()
}

func bzip2ArchiveFixture(t *testing.T) []byte {
	t.Helper()
	const encoded = "QlpoNjFBWSZTWbUgrqgAADnbkMoQQAF3hBAAfyLeUAQAIAggAGoSQFVUH/lU/1Uf6qf+qof5VD/1VB/sGqeKVT/yaKoP9VP9+qVT/aqmf5VP9o1VLy0aRdAic07DKBDI9eefK46HlhXDgsQUAO8mv34U9ms+uKKuxGos5eEGGfNXHwpzqGln7vWEti7kinChIWpBXVA="
	decoded, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		t.Fatal(err)
	}
	return decoded
}

func decodeArchiveStat(t *testing.T, response *httptest.ResponseRecorder) archivePathStat {
	t.Helper()
	encoded := response.Header().Get(archiveStatHeader)
	if encoded == "" {
		t.Fatal("response did not contain X-Docker-Container-Path-Stat")
	}
	payload, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		t.Fatalf("decode path stat header: %v", err)
	}
	var stat archivePathStat
	if err := json.Unmarshal(payload, &stat); err != nil {
		t.Fatalf("unmarshal path stat: %v", err)
	}
	return stat
}

func TestContainerArchiveDownloadStreamsTarAndStatHeader(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "container-archive-download", "archive-download", nil, "")
	pod := addArchiveTestPod(t, engine, container)
	archive := archiveTestBytes(t, tar.Header{Name: "file with spaces.txt", Mode: 0o640, Size: int64(len("archive payload"))}, "archive payload")
	runtime := &archiveTestRuntime{output: archive}
	engine.runtime = runtime
	engine.routes()

	requestPath := "/tmp/folder name/file with spaces.txt"
	request := httptest.NewRequest(http.MethodGet, "/containers/archive-download/archive?path="+url.QueryEscape(requestPath), nil)
	response := httptest.NewRecorder()
	engine.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("GET archive status = %d, body = %s", response.Code, response.Body.String())
	}
	if got := response.Header().Get("Content-Type"); got != "application/x-tar" {
		t.Fatalf("content type = %q", got)
	}
	if !bytes.Equal(response.Body.Bytes(), archive) {
		t.Fatal("GET archive body differs from the tar stream produced by the container")
	}
	stat := decodeArchiveStat(t, response)
	if stat.Name != "file with spaces.txt" || stat.Size != int64(len("archive payload")) || stat.Mode.Perm() != 0o640 || !stat.Mode.IsRegular() {
		t.Fatalf("unexpected path stat: %+v", stat)
	}
	if got, want := stat.Mtime, time.Unix(1700000000, 0).UTC(); !got.Equal(want) {
		t.Fatalf("stat mtime = %s, want %s", got, want)
	}
	if len(runtime.requests) != 1 {
		t.Fatalf("runtime exec calls = %d", len(runtime.requests))
	}
	requestSeen := runtime.requests[0]
	if requestSeen.Pod != pod.Name || requestSeen.PodUID != pod.UID || requestSeen.Container != workloadContainer {
		t.Fatalf("archive exec used the wrong owned workload identity: %+v", requestSeen)
	}
	wantCommand := []string{"tar", "-C", "/tmp/folder name", "-cf", "-", "file with spaces.txt"}
	if !equalStrings(requestSeen.Command, wantCommand) {
		t.Fatalf("archive command = %#v, want %#v", requestSeen.Command, wantCommand)
	}
}

// A raw archive GET commits a 200 before the rest of the tar is streamed. If
// the tar process then fails, the handler must abort the connection rather than
// return and let net/http finish the chunked body as a clean response.
func TestContainerArchiveGetAbortsAfterProducerFailure(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "container-archive-abort", "archive-abort", nil, "")
	addArchiveTestPod(t, engine, container)
	payload := bytes.Repeat([]byte("y"), 64<<10)
	archive := archiveTestBytes(t, tar.Header{Name: "payload.txt", Mode: 0o600, Size: int64(len(payload))}, string(payload))
	engine.runtime = &archiveTestRuntime{output: archive, exitCode: 1, stderr: "tar: simulated failure"}
	engine.routes()

	server := httptest.NewServer(engine)
	defer server.Close()
	response, err := server.Client().Get(server.URL + "/containers/archive-abort/archive?path=" + url.QueryEscape("/work/payload.txt"))
	if err != nil {
		return
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("archive GET status = %d, want the already-committed 200", response.StatusCode)
	}
	if _, err := io.ReadAll(response.Body); err == nil {
		t.Fatal("aborted archive stream ended cleanly; a producer failure must not look like a complete tar")
	}
}

func TestContainerArchiveDownloadDirectoryContentsUsesRootRelativeMembers(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "container-archive-contents", "archive-contents", nil, "")
	pod := addArchiveTestPod(t, engine, container)
	archive := archiveTestBytes(t, tar.Header{Name: "file with spaces.txt", Mode: 0o640, Size: int64(len("contents payload"))}, "contents payload")
	runtime := &archiveTestRuntime{output: archive}
	engine.runtime = runtime
	engine.routes()

	request := httptest.NewRequest(http.MethodGet, "/containers/archive-contents/archive?path="+url.QueryEscape("/tmp/proof/."), nil)
	response := httptest.NewRecorder()
	engine.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("GET directory contents status = %d, body = %s", response.Code, response.Body.String())
	}
	if !bytes.Equal(response.Body.Bytes(), archive) {
		t.Fatal("directory-contents archive body differs from the container tar stream")
	}
	if len(runtime.requests) != 1 {
		t.Fatalf("runtime exec calls = %d", len(runtime.requests))
	}
	seen := runtime.requests[0]
	if seen.Pod != pod.Name || seen.PodUID != pod.UID || seen.Container != workloadContainer {
		t.Fatalf("directory-contents exec used the wrong owned workload identity: %+v", seen)
	}
	if want := []string{"tar", "-C", "/tmp/proof", "-cf", "-", "."}; !equalStrings(seen.Command, want) {
		t.Fatalf("directory-contents command = %#v, want %#v", seen.Command, want)
	}
	if stat := decodeArchiveStat(t, response); stat.Name != "proof" {
		t.Fatalf("directory-contents stat name = %q, want proof", stat.Name)
	}
}

func TestContainerArchiveHeadReturnsStatWithoutBody(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "container-archive-head", "archive-head", nil, "")
	addArchiveTestPod(t, engine, container)
	archive := archiveTestBytes(t, tar.Header{Name: "payload.txt", Mode: 0o600, Size: int64(len("head bytes"))}, "head bytes")
	engine.runtime = &archiveTestRuntime{output: archive}
	engine.routes()

	request := httptest.NewRequest(http.MethodHead, "/containers/archive-head/archive?path="+url.QueryEscape("/work/payload.txt"), nil)
	response := httptest.NewRecorder()
	engine.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("HEAD archive status = %d, body = %s", response.Code, response.Body.String())
	}
	if response.Body.Len() != 0 {
		t.Fatalf("HEAD archive returned a body of %d bytes", response.Body.Len())
	}
	stat := decodeArchiveStat(t, response)
	if stat.Name != "payload.txt" || stat.Size != int64(len("head bytes")) || stat.Mode.Perm() != 0o600 || !stat.Mode.IsRegular() {
		t.Fatalf("unexpected path stat: %+v", stat)
	}
}

func TestArchivePathContentsPreservesDockerDotSuffix(t *testing.T) {
	for _, value := range []string{"/tmp/proof/.", "/tmp/proof/./", "/tmp/proof/././", "/."} {
		if !archivePathContents(value) {
			t.Fatalf("archivePathContents(%q) = false", value)
		}
	}
	for _, value := range []string{"/tmp/proof", "/tmp/proof/", "/tmp/.hidden"} {
		if archivePathContents(value) {
			t.Fatalf("archivePathContents(%q) = true", value)
		}
	}
}

func TestContainerArchiveUploadValidatesThenExtractsThroughOwnedPod(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "container-archive-upload", "archive-upload", nil, "")
	pod := addArchiveTestPod(t, engine, container)
	archive := archiveTestBytes(t, tar.Header{Name: "file with spaces.txt", Mode: 0o640, Size: int64(len("uploaded bytes"))}, "uploaded bytes")
	runtime := &archiveTestRuntime{}
	engine.runtime = runtime
	engine.routes()

	request := httptest.NewRequest(http.MethodPut, "/containers/archive-upload/archive?path="+url.QueryEscape("/work dir"), bytes.NewReader(archive))
	response := httptest.NewRecorder()
	engine.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("PUT archive status = %d, body = %s", response.Code, response.Body.String())
	}
	if len(runtime.requests) != 1 || len(runtime.inputs) != 1 {
		t.Fatalf("runtime calls = %d, stdin captures = %d", len(runtime.requests), len(runtime.inputs))
	}
	if !bytes.Equal(runtime.inputs[0], archive) {
		t.Fatal("runtime did not receive the exact validated archive stream")
	}
	seen := runtime.requests[0]
	if seen.Pod != pod.Name || seen.PodUID != pod.UID || seen.Container != workloadContainer {
		t.Fatalf("archive upload used the wrong owned workload identity: %+v", seen)
	}
	wantCommand := []string{"tar", "-C", "/work dir", "-xf", "-"}
	if !equalStrings(seen.Command, wantCommand) {
		t.Fatalf("archive command = %#v, want %#v", seen.Command, wantCommand)
	}
}

func TestContainerArchiveUploadNoOverwriteChecksDestinationBeforeExtraction(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "container-archive-conflict-check", "archive-conflict-check", nil, "")
	pod := addArchiveTestPod(t, engine, container)
	archive := archiveTestEntries(t,
		archiveTestEntry{header: tar.Header{Name: "payload", Mode: 0o755, Typeflag: tar.TypeDir}},
		archiveTestEntry{header: tar.Header{Name: "payload/file.txt", Mode: 0o640, Size: int64(len("payload"))}, content: "payload"},
	)
	runtime := &archiveTestRuntime{}
	engine.runtime = runtime
	engine.routes()

	request := httptest.NewRequest(http.MethodPut, "/containers/archive-conflict-check/archive?path=%2Fwork&noOverwriteDirNonDir=true", bytes.NewReader(archive))
	response := httptest.NewRecorder()
	engine.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("PUT archive status = %d, body = %s", response.Code, response.Body.String())
	}
	if len(runtime.requests) != 2 || len(runtime.inputs) != 1 {
		t.Fatalf("runtime calls = %d, stdin captures = %d", len(runtime.requests), len(runtime.inputs))
	}
	check := runtime.requests[0]
	if check.Pod != pod.Name || check.PodUID != pod.UID || check.Container != workloadContainer {
		t.Fatalf("conflict check used the wrong owned workload identity: %+v", check)
	}
	wantCheck := []string{"/bin/sh", "-c", archiveConflictCheckScript, "dink-archive-check", "/work", "d", "payload", "f", "payload/file.txt"}
	if !equalStrings(check.Command, wantCheck) {
		t.Fatalf("conflict check command = %#v, want %#v", check.Command, wantCheck)
	}
	extract := runtime.requests[1]
	if want := []string{"tar", "-C", "/work", "-xf", "-"}; !equalStrings(extract.Command, want) {
		t.Fatalf("extract command = %#v, want %#v", extract.Command, want)
	}
	if !bytes.Equal(runtime.inputs[0], archive) {
		t.Fatal("conflict check changed the archive before extraction")
	}
}

func TestContainerArchiveUploadNoOverwriteConflictStopsBeforeExtraction(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "container-archive-conflict", "archive-conflict", nil, "")
	addArchiveTestPod(t, engine, container)
	archive := archiveTestBytes(t, tar.Header{Name: "occupied", Mode: 0o640, Size: int64(len("payload"))}, "payload")
	runtime := &archiveTestRuntime{exitCode: archiveConflictExitCode, stderr: "cannot overwrite directory occupied with a non-directory\n"}
	engine.runtime = runtime
	engine.routes()

	request := httptest.NewRequest(http.MethodPut, "/containers/archive-conflict/archive?path=%2Fwork&noOverwriteDirNonDir=true", bytes.NewReader(archive))
	response := httptest.NewRecorder()
	engine.ServeHTTP(response, request)
	if response.Code != http.StatusBadRequest {
		t.Fatalf("conflicting archive status = %d, body = %s", response.Code, response.Body.String())
	}
	if !strings.Contains(response.Body.String(), "cannot overwrite directory occupied") {
		t.Fatalf("conflicting archive response = %s", response.Body.String())
	}
	if len(runtime.requests) != 1 || len(runtime.inputs) != 0 {
		t.Fatalf("runtime calls = %d, stdin captures = %d", len(runtime.requests), len(runtime.inputs))
	}
}

func TestContainerArchiveUploadCopyUIDGIDRewritesHeaders(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "container-archive-owner", "archive-owner", nil, "")
	container.Config.User = "1234:2345"
	if err := engine.updateRecord(context.Background(), mustRecord(t, engine, "container", container.Name), container); err != nil {
		t.Fatal(err)
	}
	pod := addArchiveTestPod(t, engine, container)
	archive := archiveTestEntries(t,
		archiveTestEntry{header: tar.Header{Name: "payload", Mode: 0o755, Typeflag: tar.TypeDir, Uid: 111, Gid: 112, Uname: "old", Gname: "old"}},
		archiveTestEntry{header: tar.Header{Name: "payload/file.txt", Mode: 0o640, Size: int64(len("owned")), Uid: 111, Gid: 112, Uname: "old", Gname: "old"}, content: "owned"},
	)
	runtime := &archiveTestRuntime{output: []byte("1234:2345\n")}
	engine.runtime = runtime
	engine.routes()

	request := httptest.NewRequest(http.MethodPut, "/containers/archive-owner/archive?path=%2Fwork&copyUIDGID=true", bytes.NewReader(archive))
	response := httptest.NewRecorder()
	engine.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("PUT archive status = %d, body = %s", response.Code, response.Body.String())
	}
	if len(runtime.requests) != 2 || len(runtime.inputs) != 1 {
		t.Fatalf("runtime calls = %d, stdin captures = %d", len(runtime.requests), len(runtime.inputs))
	}
	resolve := runtime.requests[0]
	if resolve.Pod != pod.Name || resolve.PodUID != pod.UID || resolve.Container != workloadContainer {
		t.Fatalf("ownership lookup used the wrong owned workload identity: %+v", resolve)
	}
	wantResolve := []string{"/bin/sh", "-c", archiveOwnershipScript, "dink-archive-owner", "1234:2345", "/etc/passwd", "/etc/group"}
	if !equalStrings(resolve.Command, wantResolve) {
		t.Fatalf("ownership command = %#v, want %#v", resolve.Command, wantResolve)
	}
	headers := archiveTestHeaders(t, runtime.inputs[0])
	if len(headers) != 2 {
		t.Fatalf("rewritten archive members = %d, want 2", len(headers))
	}
	for _, header := range headers {
		if header.Uid != 1234 || header.Gid != 2345 || header.Uname != "" || header.Gname != "" {
			t.Fatalf("member %q ownership = %d:%d/%q:%q, want 1234:2345", header.Name, header.Uid, header.Gid, header.Uname, header.Gname)
		}
	}
	if got := string(readTarMember(t, runtime.inputs[0], "payload/file.txt")); got != "owned" {
		t.Fatalf("rewritten archive contents = %q, want owned", got)
	}
}

func TestContainerArchiveUploadCopyUIDGIDRequiresShell(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "container-archive-owner-missing", "archive-owner-missing", nil, "")
	container.Config.User = "1000:1000"
	if err := engine.updateRecord(context.Background(), mustRecord(t, engine, "container", container.Name), container); err != nil {
		t.Fatal(err)
	}
	addArchiveTestPod(t, engine, container)
	archive := archiveTestBytes(t, tar.Header{Name: "payload.txt", Mode: 0o640, Size: int64(len("payload"))}, "payload")
	runtime := &archiveTestRuntime{exitCode: 127}
	engine.runtime = runtime
	engine.routes()

	request := httptest.NewRequest(http.MethodPut, "/containers/archive-owner-missing/archive?path=%2Fwork&copyUIDGID=true", bytes.NewReader(archive))
	response := httptest.NewRecorder()
	engine.ServeHTTP(response, request)
	if response.Code != http.StatusNotImplemented {
		t.Fatalf("missing-shell archive status = %d, body = %s", response.Code, response.Body.String())
	}
	if len(runtime.requests) != 1 || len(runtime.inputs) != 0 {
		t.Fatalf("runtime calls = %d, stdin captures = %d", len(runtime.requests), len(runtime.inputs))
	}
}

func TestArchiveConflictCheckScriptMatchesDockerTypeRules(t *testing.T) {
	dest := t.TempDir()
	if err := os.Mkdir(filepath.Join(dest, "existing-dir"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dest, "existing-file"), []byte("existing"), 0o600); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name string
		args []string
		code int
	}{
		{name: "regular over directory", args: []string{"f", "existing-dir"}, code: archiveConflictExitCode},
		{name: "directory over regular", args: []string{"d", "existing-file"}, code: archiveConflictExitCode},
		{name: "regular over regular", args: []string{"f", "existing-file"}, code: 0},
		{name: "directory over directory", args: []string{"d", "existing-dir"}, code: 0},
		{name: "regular over missing", args: []string{"f", "missing"}, code: 0},
		{name: "directory over missing", args: []string{"d", "missing"}, code: 0},
		{name: "root member", args: []string{"d", "."}, code: 0},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			stderr, code := runArchiveShell(t, archiveConflictCheckScript, append([]string{dest}, test.args...)...)
			if code != test.code {
				t.Fatalf("helper exit = %d, want %d; stderr = %s", code, test.code, stderr)
			}
		})
	}
}

func TestArchiveOwnershipScriptResolvesDockerUserSyntax(t *testing.T) {
	dir := t.TempDir()
	passwd := filepath.Join(dir, "passwd")
	group := filepath.Join(dir, "group")
	if err := os.WriteFile(passwd, []byte("alice:x:1001:2001::/home/alice:/bin/sh\n1234:x:1234:4321::/home/numeric:/bin/sh\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(group, []byte("staff:x:3001:alice\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		user string
		want string
		code int
	}{
		{user: "alice", want: "1001:2001"},
		{user: "alice:staff", want: "1001:3001"},
		{user: "1234", want: "1234:4321"},
		{user: "1234:9999", want: "1234:9999"},
		{user: "9999", want: "9999:0"},
		{user: ":9999", want: "0:9999"},
		{user: "1234:", want: "1234:0"},
		{user: "missing", code: 3},
		{user: "alice:missing", code: 4},
	}
	for _, test := range tests {
		t.Run(test.user, func(t *testing.T) {
			stderr, code := runArchiveShell(t, archiveOwnershipScript, test.user, passwd, group)
			if code != test.code {
				t.Fatalf("helper exit = %d, want %d; stderr = %s", code, test.code, stderr)
			}
			if test.code == 0 && strings.TrimSpace(stderr) != test.want {
				t.Fatalf("helper output = %q, want %q", strings.TrimSpace(stderr), test.want)
			}
		})
	}
}

func TestContainerArchiveUploadAcceptsCompressedTarStreams(t *testing.T) {
	archive := archiveTestBytes(t, tar.Header{Name: "compressed.txt", Mode: 0o640, Size: int64(len("compressed payload"))}, "compressed payload")
	tests := []struct {
		name          string
		body          []byte
		wantMember    string
		wantContents  string
		exactPlainTar bool
	}{
		{name: "gzip", body: gzipArchiveBytes(t, archive), wantMember: "compressed.txt", wantContents: "compressed payload", exactPlainTar: true},
		{name: "bzip2", body: bzip2ArchiveFixture(t), wantMember: "compressed.txt", wantContents: "bzip2 tar proof\n"},
		{name: "xz", body: xzArchiveBytes(t, archive), wantMember: "compressed.txt", wantContents: "compressed payload", exactPlainTar: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			engine, _, _ := newTestEngine(t, nil)
			container := engine.testContainer(t, "container-archive-"+test.name, "archive-"+test.name, nil, "")
			addArchiveTestPod(t, engine, container)
			runtime := &archiveTestRuntime{}
			engine.runtime = runtime
			engine.routes()

			request := httptest.NewRequest(http.MethodPut, "/containers/archive-"+test.name+"/archive?path=%2Fwork", bytes.NewReader(test.body))
			response := httptest.NewRecorder()
			engine.ServeHTTP(response, request)
			if response.Code != http.StatusOK {
				t.Fatalf("PUT %s archive status = %d, body = %s", test.name, response.Code, response.Body.String())
			}
			if len(runtime.requests) != 1 || len(runtime.inputs) != 1 {
				t.Fatalf("runtime calls = %d, stdin captures = %d", len(runtime.requests), len(runtime.inputs))
			}
			if test.exactPlainTar && !bytes.Equal(runtime.inputs[0], archive) {
				t.Fatalf("runtime did not receive the decompressed validated tar stream for %s", test.name)
			}
			if got := string(readTarMember(t, runtime.inputs[0], test.wantMember)); got != test.wantContents {
				t.Fatalf("decoded %s member contents = %q, want %q", test.name, got, test.wantContents)
			}
		})
	}
}

func TestContainerArchiveUploadRejectsCompressedArchiveOverDecodedLimit(t *testing.T) {
	engine, _, _ := newTestEngine(t, func(cfg *Config) { cfg.ArchiveMaxBytes = 1024 })
	container := engine.testContainer(t, "container-archive-decoded-limit", "archive-decoded-limit", nil, "")
	addArchiveTestPod(t, engine, container)
	runtime := &archiveTestRuntime{}
	engine.runtime = runtime
	engine.routes()

	payload := strings.Repeat("A", 4096)
	archive := archiveTestBytes(t, tar.Header{Name: "large.txt", Mode: 0o600, Size: int64(len(payload))}, payload)
	compressed := gzipArchiveBytes(t, archive)
	if len(compressed) >= 1024 {
		t.Fatalf("compressed fixture is %d bytes, expected it to remain below the 1024-byte wire limit", len(compressed))
	}
	request := httptest.NewRequest(http.MethodPut, "/containers/archive-decoded-limit/archive?path=%2Fwork", bytes.NewReader(compressed))
	response := httptest.NewRecorder()
	engine.ServeHTTP(response, request)
	if response.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized decoded archive status = %d, body = %s", response.Code, response.Body.String())
	}
	if len(runtime.requests) != 0 {
		t.Fatalf("runtime was invoked for an archive that exceeded the decoded byte limit: %+v", runtime.requests)
	}
}

func TestContainerArchiveRejectsMalformedCompressedStreamBeforeExec(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "container-archive-malformed-compressed", "archive-malformed-compressed", nil, "")
	addArchiveTestPod(t, engine, container)
	runtime := &archiveTestRuntime{}
	engine.runtime = runtime
	engine.routes()

	// A gzip magic prefix with an invalid deflate stream must fail during
	// bounded decoding, never reach tar validation or the container exec path.
	body := append([]byte{0x1f, 0x8b, 0x08}, []byte("not a gzip stream")...)
	request := httptest.NewRequest(http.MethodPut, "/containers/archive-malformed-compressed/archive?path=%2Fwork", bytes.NewReader(body))
	response := httptest.NewRecorder()
	engine.ServeHTTP(response, request)
	if response.Code != http.StatusBadRequest {
		t.Fatalf("malformed compressed archive status = %d, body = %s", response.Code, response.Body.String())
	}
	if len(runtime.requests) != 0 {
		t.Fatalf("runtime was invoked for a malformed compressed archive: %+v", runtime.requests)
	}
}

func TestContainerArchiveRejectsUnsafeCompressedMembersBeforeExec(t *testing.T) {
	archive := archiveTestBytes(t, tar.Header{Name: "../escape", Mode: 0o600, Size: 1}, "x")
	for name, body := range map[string][]byte{
		"gzip": gzipArchiveBytes(t, archive),
		"xz":   xzArchiveBytes(t, archive),
	} {
		t.Run(name, func(t *testing.T) {
			engine, _, _ := newTestEngine(t, nil)
			container := engine.testContainer(t, "container-archive-compressed-reject-"+name, "archive-compressed-reject-"+name, nil, "")
			addArchiveTestPod(t, engine, container)
			runtime := &archiveTestRuntime{}
			engine.runtime = runtime
			engine.routes()

			request := httptest.NewRequest(http.MethodPut, "/containers/archive-compressed-reject-"+name+"/archive?path=%2Fwork", bytes.NewReader(body))
			response := httptest.NewRecorder()
			engine.ServeHTTP(response, request)
			if response.Code != http.StatusBadRequest {
				t.Fatalf("unsafe compressed archive status = %d, body = %s", response.Code, response.Body.String())
			}
			if len(runtime.requests) != 0 {
				t.Fatalf("runtime was invoked for an unsafe compressed archive: %+v", runtime.requests)
			}
		})
	}
}

func TestContainerArchiveRejectsUnsafeMembersBeforeExec(t *testing.T) {
	tests := []struct {
		name   string
		header tar.Header
		body   []byte
	}{
		{name: "parent traversal", header: tar.Header{Name: "../escape", Mode: 0o600, Size: 1}, body: []byte("x")},
		{name: "absolute path", header: tar.Header{Name: "/etc/passwd", Mode: 0o600, Size: 1}, body: []byte("x")},
		{name: "symlink", header: tar.Header{Name: "link", Mode: 0o777, Typeflag: tar.TypeSymlink, Linkname: "/etc/passwd"}},
		{name: "hardlink", header: tar.Header{Name: "link", Mode: 0o600, Typeflag: tar.TypeLink, Linkname: "target"}},
		{name: "character device", header: tar.Header{Name: "device", Mode: 0o600, Typeflag: tar.TypeChar}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			engine, _, _ := newTestEngine(t, nil)
			container := engine.testContainer(t, "container-archive-reject", "archive-reject", nil, "")
			addArchiveTestPod(t, engine, container)
			runtime := &archiveTestRuntime{}
			engine.runtime = runtime
			engine.routes()

			archive := archiveTestBytes(t, test.header, string(test.body))
			request := httptest.NewRequest(http.MethodPut, "/containers/archive-reject/archive?path=%2Fwork", bytes.NewReader(archive))
			response := httptest.NewRecorder()
			engine.ServeHTTP(response, request)
			if response.Code != http.StatusBadRequest {
				t.Fatalf("unsafe archive status = %d, body = %s", response.Code, response.Body.String())
			}
			if len(runtime.requests) != 0 {
				t.Fatalf("runtime was invoked for an unsafe archive: %+v", runtime.requests)
			}
		})
	}
}

func TestContainerArchiveRejectsInvalidPathAndOversizedBody(t *testing.T) {
	engine, _, _ := newTestEngine(t, func(cfg *Config) { cfg.ArchiveMaxBytes = 16 })
	container := engine.testContainer(t, "container-archive-limits", "archive-limits", nil, "")
	addArchiveTestPod(t, engine, container)
	runtime := &archiveTestRuntime{}
	engine.runtime = runtime
	engine.routes()

	request := httptest.NewRequest(http.MethodGet, "/containers/archive-limits/archive?path=relative", nil)
	response := httptest.NewRecorder()
	engine.ServeHTTP(response, request)
	if response.Code != http.StatusBadRequest {
		t.Fatalf("relative path status = %d, body = %s", response.Code, response.Body.String())
	}

	archive := archiveTestBytes(t, tar.Header{Name: "large.txt", Mode: 0o600, Size: 32}, "01234567890123456789012345678901")
	request = httptest.NewRequest(http.MethodPut, "/containers/archive-limits/archive?path=%2Fwork", bytes.NewReader(archive))
	response = httptest.NewRecorder()
	engine.ServeHTTP(response, request)
	if response.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized archive status = %d, body = %s", response.Code, response.Body.String())
	}
	if len(runtime.requests) != 0 {
		t.Fatalf("runtime was invoked for an oversized archive: %+v", runtime.requests)
	}
}

func equalStrings(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
}
