package engine

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"
)

func TestContainerExportStreamsOwnedFilesystemTar(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	container := ContainerRecord{
		ID: "container-export", Name: "export-test", Created: time.Now().UTC(),
		Config: ContainerConfig{Image: "busybox:1.37", HostConfig: HostConfig{
			Mounts: []Mount{{Type: "volume", Source: "data", Target: "/data"}},
		}},
	}
	if _, err := engine.store(context.Background(), "container", container.Name, container); err != nil {
		t.Fatal(err)
	}
	pod := addArchiveTestPod(t, engine, container)
	archive := archiveTestBytes(t, tar.Header{
		Name: "proof.txt", Mode: 0o640, Size: int64(len("export payload")),
	}, "export payload")
	runtime := &archiveTestRuntime{output: archive}
	engine.runtime = runtime
	engine.routes()

	request := httptest.NewRequest(http.MethodGet, "/containers/export-test/export", nil)
	response := httptest.NewRecorder()
	engine.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("export status = %d, body = %s", response.Code, response.Body.String())
	}
	if got := response.Header().Get("Content-Type"); got != "application/x-tar" {
		t.Fatalf("export content type = %q", got)
	}
	if !bytes.Equal(response.Body.Bytes(), archive) {
		t.Fatal("export body differs from the tar stream produced by the owned container")
	}
	if len(runtime.requests) != 1 {
		t.Fatalf("runtime exec calls = %d", len(runtime.requests))
	}
	seen := runtime.requests[0]
	if seen.Pod != pod.Name || seen.PodUID != pod.UID || seen.Container != workloadContainer {
		t.Fatalf("export exec used the wrong owned workload identity: %+v", seen)
	}
	want := exportTarCommand(exportExcludeMembers(container))
	if !equalStrings(seen.Command, want) {
		t.Fatalf("export command = %#v, want %#v", seen.Command, want)
	}
	for _, member := range []string{"--exclude=./proc", "--exclude=./sys", "--exclude=./dev", "--exclude=./dink", "--exclude=./data"} {
		if !containsString(seen.Command, member) {
			t.Fatalf("export command missing %q: %#v", member, seen.Command)
		}
	}
}

func TestExportExcludeMembersCoversStoredMounts(t *testing.T) {
	c := ContainerRecord{Config: ContainerConfig{HostConfig: HostConfig{
		Binds:  []string{"/host/snapshot:/workspace:ro", "named-volume:/var/lib/db"},
		Mounts: []Mount{{Target: "/run/config/config.json"}, {Target: "/run/secrets/token"}},
		Tmpfs:  map[string]string{"/tmp": "size=16m"},
	}}}
	got := exportExcludeMembers(c)
	want := []string{
		"./dev", "./dink", "./etc/hostname", "./etc/hosts", "./etc/resolv.conf",
		"./proc", "./run/config/config.json", "./run/secrets/token",
		"./sys", "./tmp", "./var/lib/db", "./workspace",
	}
	if !equalStrings(got, want) {
		t.Fatalf("excludes = %#v, want %#v", got, want)
	}
}

func TestExportExcludeMembersEscapesGlobMetacharacters(t *testing.T) {
	c := ContainerRecord{Config: ContainerConfig{HostConfig: HostConfig{
		Mounts: []Mount{{Target: "/data/a*b[1]"}},
	}}}
	excludes := exportExcludeMembers(c)
	argv := exportTarCommand(excludes)
	want := "--exclude=./data/a\\*b\\[1]"
	if !containsString(argv, want) {
		t.Fatalf("tar argv %#v missing escaped pattern %q", argv, want)
	}
}

// TestExportTarDropsVolumeAndPseudoTreesButKeepsRootfs runs the generated
// argv through a real tar against a directory tree that mirrors a container
// rootfs plus a mounted volume, procfs, and dink's gate volume. It proves the
// archive keeps ordinary rootfs files and omits volume/pseudo-filesystem
// members, which is the behavior Docker export guarantees.
func TestExportTarDropsVolumeAndPseudoTreesButKeepsRootfs(t *testing.T) {
	tarPath, err := exec.LookPath("tar")
	if err != nil {
		t.Skip("tar not available")
	}
	root := t.TempDir()
	writeTestFile(t, filepath.Join(root, "hello.txt"), "rootfs-file")
	writeTestFile(t, filepath.Join(root, "var", "data", "sentinel"), "pvc-volume-data")
	writeTestFile(t, filepath.Join(root, "work", "short", "sentinel"), "short-tmpfs-data")
	writeTestFile(t, filepath.Join(root, "work", "long", "sentinel"), "long-tmpfs-data")
	writeTestFile(t, filepath.Join(root, "work", "mount*[x]", "sentinel"), "glob-tmpfs-data")
	writeTestFile(t, filepath.Join(root, "work", "mountAAx", "keep.txt"), "rootfs-neighbor")
	writeTestFile(t, filepath.Join(root, "proc", "version"), "pseudo")
	writeTestFile(t, filepath.Join(root, "dink", "gate-volume", "state", "x"), "gate")
	writeTestFile(t, filepath.Join(root, "keep", "nested.txt"), "keep")

	c := ContainerRecord{Config: ContainerConfig{HostConfig: HostConfig{
		Mounts: []Mount{
			{Type: "volume", Source: "data", Target: "/var/data"},
			{Type: "tmpfs", Target: "/work/long"},
			{Type: "tmpfs", Target: "/work/mount*[x]"},
		},
		Tmpfs: map[string]string{"/work/short": "size=16m"},
	}}}
	argv := exportTarCommandAt(root, exportExcludeMembers(c))
	argv[0] = tarPath
	cmd := exec.Command(argv[0], argv[1:]...)
	var out, errOut bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &errOut
	if err := cmd.Run(); err != nil {
		t.Fatalf("tar failed: %v: %s", err, errOut.String())
	}

	names := tarMemberNames(t, out.Bytes())
	if !containsString(names, "hello.txt") {
		t.Fatalf("rootfs file missing from export: %#v", names)
	}
	if !containsString(names, "keep/nested.txt") {
		t.Fatalf("nested rootfs file missing from export: %#v", names)
	}
	if !containsString(names, "work/mountAAx/keep.txt") {
		t.Fatalf("literal glob exclusion dropped a similarly named rootfs tree: %#v", names)
	}
	for _, gone := range []string{
		"var/data/sentinel", "var/data",
		"work/short/sentinel", "work/long/sentinel", "work/mount*[x]/sentinel",
		"proc/version", "dink/gate-volume/state/x",
	} {
		if containsString(names, gone) {
			t.Fatalf("export retained %q; members: %#v", gone, names)
		}
	}
}

func writeTestFile(t *testing.T, name, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(name), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(name, []byte(content), 0o640); err != nil {
		t.Fatal(err)
	}
}

func tarMemberNames(t *testing.T, data []byte) []string {
	t.Helper()
	reader := tar.NewReader(bytes.NewReader(data))
	var names []string
	for {
		header, err := reader.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("read tar: %v", err)
		}
		name := strings.TrimPrefix(header.Name, "./")
		name = strings.TrimSuffix(name, "/")
		if name != "" && name != "." {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	return names
}

func TestContainerExportRequiresRunningContainer(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	engine.testContainer(t, "container-export-stopped", "export-stopped", nil, "")
	engine.routes()

	request := httptest.NewRequest(http.MethodGet, "/containers/export-stopped/export", nil)
	response := httptest.NewRecorder()
	engine.ServeHTTP(response, request)
	if response.Code != http.StatusConflict {
		t.Fatalf("stopped export status = %d, want 409; body = %s", response.Code, response.Body.String())
	}
}

func TestContainerExportReportsMissingTarBeforeHeaders(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "container-export-no-tar", "export-no-tar", nil, "")
	addArchiveTestPod(t, engine, container)
	engine.runtime = &archiveTestRuntime{exitCode: 127, stderr: "tar: not found"}
	engine.routes()

	request := httptest.NewRequest(http.MethodGet, "/containers/export-no-tar/export", nil)
	response := httptest.NewRecorder()
	engine.ServeHTTP(response, request)
	if response.Code != http.StatusInternalServerError {
		t.Fatalf("missing tar export status = %d, want 500; body = %s", response.Code, response.Body.String())
	}
}

func TestContainerExportClassifiesTarStartErrorBeforeHeaders(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "container-export-tar-start", "export-tar-start", nil, "")
	addArchiveTestPod(t, engine, container)
	engine.runtime = &archiveTestRuntime{
		exitCode: -1,
		err:      errors.New(`exec stream: failed to start exec: exec: "tar": executable file not found in $PATH`),
	}
	engine.routes()

	request := httptest.NewRequest(http.MethodGet, "/containers/export-tar-start/export", nil)
	response := httptest.NewRecorder()
	engine.ServeHTTP(response, request)
	if response.Code != http.StatusInternalServerError {
		t.Fatalf("tar start error export status = %d, want 500; body = %s", response.Code, response.Body.String())
	}
	if body := response.Body.String(); !strings.Contains(body, "requires a tar executable") {
		t.Fatalf("tar start error export body = %q, want an explicit missing-tar message", body)
	}
}

// After the 200 response has started, a tar-process failure must abort the
// connection. Returning normally would let net/http write the terminal chunk,
// and docker export could treat a truncated archive as a clean success.
func TestContainerExportAbortsAfterProducerFailure(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "container-export-abort", "export-abort", nil, "")
	addArchiveTestPod(t, engine, container)
	payload := bytes.Repeat([]byte("x"), 64<<10)
	archive := archiveTestBytes(t, tar.Header{Name: "large.bin", Mode: 0o600, Size: int64(len(payload))}, string(payload))
	engine.runtime = &archiveTestRuntime{output: archive, exitCode: 1, stderr: "tar: simulated failure"}
	engine.routes()

	server := httptest.NewServer(engine)
	defer server.Close()
	response, err := server.Client().Get(server.URL + "/containers/export-abort/export")
	if err != nil {
		// Aborting before the client reads the headers is also a failure signal.
		return
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("export status = %d, want the already-committed 200", response.StatusCode)
	}
	if _, err := io.ReadAll(response.Body); err == nil {
		t.Fatal("aborted export stream ended cleanly; a producer failure must not look like a complete archive")
	}
}
