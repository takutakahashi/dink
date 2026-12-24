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
	stderr   string
	requests []ExecRequest
	inputs   [][]byte
}

func (r *archiveTestRuntime) Logs(context.Context, string, types.UID, string, LogOptions) (io.ReadCloser, error) {
	return io.NopCloser(&emptyReader{}), nil
}

func (*archiveTestRuntime) Attach(context.Context, AttachRequest) error { return nil }

func (r *archiveTestRuntime) Exec(ctx context.Context, request ExecRequest) (int, error) {
	r.requests = append(r.requests, request)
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
	return r.exitCode, nil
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

	request := httptest.NewRequest(http.MethodPut, "/containers/archive-upload/archive?path="+url.QueryEscape("/work dir")+"&noOverwriteDirNonDir=true&copyUIDGID=false", bytes.NewReader(archive))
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
