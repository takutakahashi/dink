package engine

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/name"
	reg "github.com/google/go-containerregistry/pkg/registry"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/static"
	crtypes "github.com/google/go-containerregistry/pkg/v1/types"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type diffTestMember struct {
	Name     string
	Type     byte
	Mode     int64
	UID      int
	GID      int
	Size     int64
	ModTime  time.Time
	Linkname string
	DevMajor int64
	DevMinor int64
}

func diffTestArchive(t *testing.T, members ...diffTestMember) []byte {
	t.Helper()
	var buffer bytes.Buffer
	writer := tar.NewWriter(&buffer)
	for _, member := range members {
		mode := member.Mode
		if mode == 0 {
			if member.Type == tar.TypeDir {
				mode = 0o755
			} else {
				mode = 0o644
			}
		}
		modTime := member.ModTime
		if modTime.IsZero() {
			modTime = time.Unix(1700000000, 0).UTC()
		}
		name := member.Name
		if member.Type == tar.TypeDir && !strings.HasSuffix(name, "/") {
			name += "/"
		}
		size := member.Size
		if member.Type != tar.TypeReg && member.Type != tar.TypeRegA {
			size = 0
		}
		header := &tar.Header{
			Name: name, Typeflag: member.Type, Mode: mode, Uid: member.UID, Gid: member.GID,
			Size: size, ModTime: modTime, Linkname: member.Linkname,
			Devmajor: member.DevMajor, Devminor: member.DevMinor,
		}
		if err := writer.WriteHeader(header); err != nil {
			t.Fatal(err)
		}
		if size > 0 {
			if _, err := writer.Write(make([]byte, size)); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return buffer.Bytes()
}

func applyDiffTestLayer(t *testing.T, filesystem map[string]*diffEntry, archive []byte) {
	t.Helper()
	entries, whiteouts, err := readDiffLayer(bytes.NewReader(archive))
	if err != nil {
		t.Fatalf("read layer: %v", err)
	}
	if err := applyDiffLayer(filesystem, entries, whiteouts); err != nil {
		t.Fatalf("apply layer: %v", err)
	}
}

func TestDiffLayerFlattensWhiteoutsAndOpaqueDirectories(t *testing.T) {
	filesystem := map[string]*diffEntry{}
	applyDiffTestLayer(t, filesystem, diffTestArchive(t,
		diffTestMember{Name: "./etc", Type: tar.TypeDir},
		diffTestMember{Name: "./etc/passwd", Type: tar.TypeReg, Size: 5},
		diffTestMember{Name: "./var", Type: tar.TypeDir},
		diffTestMember{Name: "./var/old", Type: tar.TypeReg},
		diffTestMember{Name: "./opt", Type: tar.TypeDir},
		diffTestMember{Name: "./opt/a", Type: tar.TypeReg},
		diffTestMember{Name: "./opt/b", Type: tar.TypeReg},
		diffTestMember{Name: "./keep", Type: tar.TypeDir},
		diffTestMember{Name: "./keep/one", Type: tar.TypeReg},
	))

	// A normal whiteout removes one path; an opaque marker hides every lower
	// entry below the directory but keeps the directory itself.
	applyDiffTestLayer(t, filesystem, diffTestArchive(t,
		diffTestMember{Name: "./var/.wh.old", Type: tar.TypeReg},
		diffTestMember{Name: "./opt/.wh..wh..opq", Type: tar.TypeReg},
		diffTestMember{Name: "./opt/c", Type: tar.TypeReg},
		diffTestMember{Name: "./etc/passwd", Type: tar.TypeReg, Size: 6},
	))

	for _, gone := range []string{"/var/old", "/opt/a", "/opt/b"} {
		if _, ok := filesystem[gone]; ok {
			t.Fatalf("whiteout retained %s: %#v", gone, filesystem)
		}
	}
	for _, kept := range []string{"/etc/passwd", "/var", "/opt", "/opt/c", "/keep/one"} {
		if _, ok := filesystem[kept]; !ok {
			t.Fatalf("flattened filesystem missing %s: %#v", kept, filesystem)
		}
	}
	if got := filesystem["/etc/passwd"].size; got != 6 {
		t.Fatalf("upper layer did not replace /etc/passwd metadata: size = %d", got)
	}

	// An opaque marker at the root replaces the entire lower tree but keeps
	// entries introduced by the same layer.
	applyDiffTestLayer(t, filesystem, diffTestArchive(t,
		diffTestMember{Name: "./.wh..wh..opq", Type: tar.TypeReg},
		diffTestMember{Name: "./fresh", Type: tar.TypeDir},
	))
	if len(filesystem) != 1 {
		t.Fatalf("root opaque whiteout retained lower entries: %#v", filesystem)
	}
	if _, ok := filesystem["/fresh"]; !ok {
		t.Fatalf("root opaque whiteout dropped same-layer entry: %#v", filesystem)
	}
}

func TestDiffStatDifferentMatchesMobyFields(t *testing.T) {
	base := time.Unix(1700000000, 0).UTC()
	regular := func() *diffEntry {
		return &diffEntry{typ: diffRegular, perm: 0o644, uid: 0, gid: 0, size: 10, mtime: base}
	}
	directory := func() *diffEntry {
		return &diffEntry{typ: diffDirectory, perm: 0o755, uid: 0, gid: 0, size: 4096, mtime: base}
	}

	cases := []struct {
		name  string
		left  *diffEntry
		right *diffEntry
		want  bool
	}{
		{name: "same regular", left: regular(), right: regular(), want: false},
		{name: "permission", left: regular(), right: func() *diffEntry { e := regular(); e.perm = 0o600; return e }(), want: true},
		{name: "uid", left: regular(), right: func() *diffEntry { e := regular(); e.uid = 1; return e }(), want: true},
		{name: "gid", left: regular(), right: func() *diffEntry { e := regular(); e.gid = 1; return e }(), want: true},
		{name: "size", left: regular(), right: func() *diffEntry { e := regular(); e.size = 11; return e }(), want: true},
		{name: "same second when one side has no nanos", left: regular(), right: func() *diffEntry {
			e := regular()
			e.mtime = time.Unix(1700000000, 500000000).UTC()
			return e
		}(), want: false},
		{name: "different second", left: regular(), right: func() *diffEntry {
			e := regular()
			e.mtime = base.Add(time.Second)
			return e
		}(), want: true},
		{name: "directory ignores size", left: directory(), right: func() *diffEntry { e := directory(); e.size = 1; return e }(), want: false},
		{name: "directory ignores mtime", left: directory(), right: func() *diffEntry {
			e := directory()
			e.mtime = base.Add(time.Hour)
			return e
		}(), want: false},
		{name: "directory mode", left: directory(), right: func() *diffEntry { e := directory(); e.perm = 0o700; return e }(), want: true},
		{name: "type", left: regular(), right: func() *diffEntry { e := regular(); e.typ = diffSymlink; return e }(), want: true},
		{name: "device number", left: func() *diffEntry {
			e := regular()
			e.typ = diffDevice
			e.devMajor = 1
			return e
		}(), right: func() *diffEntry {
			e := regular()
			e.typ = diffDevice
			e.devMajor = 2
			return e
		}(), want: true},
		{name: "synthesized directory matches real directory", left: &diffEntry{typ: diffDirectory, unknown: true}, right: directory(), want: false},
		{name: "synthesized directory differs from file", left: &diffEntry{typ: diffDirectory, unknown: true}, right: regular(), want: true},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			if got := diffStatDifferent(test.left, test.right); got != test.want {
				t.Fatalf("diffStatDifferent = %v, want %v (left %#v right %#v)", got, test.want, test.left, test.right)
			}
		})
	}
}

func diffTestFilesystem(entries map[string]*diffEntry) map[string]*diffEntry {
	ensureDiffParents(entries)
	return entries
}

func diffTestEntry(types diffFileType, perm int64) *diffEntry {
	return &diffEntry{typ: types, perm: perm, mtime: time.Unix(1700000000, 0).UTC()}
}

func TestComputeContainerDiffMatchesDockerChangeSemantics(t *testing.T) {
	cases := []struct {
		name string
		base map[string]*diffEntry
		live map[string]*diffEntry
		want []containerChange
	}{
		{
			name: "added file in existing directory",
			base: diffTestFilesystem(map[string]*diffEntry{
				"/etc": diffTestEntry(diffDirectory, 0o755),
			}),
			live: diffTestFilesystem(map[string]*diffEntry{
				"/etc":       diffTestEntry(diffDirectory, 0o755),
				"/etc/added": diffTestEntry(diffRegular, 0o644),
			}),
			want: []containerChange{{Path: "/etc", Kind: changeModify}, {Path: "/etc/added", Kind: changeAdd}},
		},
		{
			name: "added subtree reports every path",
			base: diffTestFilesystem(map[string]*diffEntry{}),
			live: diffTestFilesystem(map[string]*diffEntry{
				"/new":      diffTestEntry(diffDirectory, 0o755),
				"/new/file": diffTestEntry(diffRegular, 0o644),
			}),
			want: []containerChange{{Path: "/new", Kind: changeAdd}, {Path: "/new/file", Kind: changeAdd}},
		},
		{
			name: "deleted child modifies surviving parent",
			base: diffTestFilesystem(map[string]*diffEntry{
				"/etc":      diffTestEntry(diffDirectory, 0o755),
				"/etc/old":  diffTestEntry(diffRegular, 0o644),
				"/etc/keep": diffTestEntry(diffRegular, 0o644),
			}),
			live: diffTestFilesystem(map[string]*diffEntry{
				"/etc":      diffTestEntry(diffDirectory, 0o755),
				"/etc/keep": diffTestEntry(diffRegular, 0o644),
			}),
			want: []containerChange{{Path: "/etc", Kind: changeModify}, {Path: "/etc/old", Kind: changeDelete}},
		},
		{
			name: "deleted subtree reports only its top",
			base: diffTestFilesystem(map[string]*diffEntry{
				"/var":          diffTestEntry(diffDirectory, 0o755),
				"/var/lib":      diffTestEntry(diffDirectory, 0o755),
				"/var/lib/data": diffTestEntry(diffRegular, 0o644),
			}),
			live: diffTestFilesystem(map[string]*diffEntry{}),
			want: []containerChange{{Path: "/var", Kind: changeDelete}},
		},
		{
			name: "file replaced by directory",
			base: diffTestFilesystem(map[string]*diffEntry{
				"/node": diffTestEntry(diffRegular, 0o644),
			}),
			live: diffTestFilesystem(map[string]*diffEntry{
				"/node":      diffTestEntry(diffDirectory, 0o755),
				"/node/file": diffTestEntry(diffRegular, 0o644),
			}),
			want: []containerChange{{Path: "/node", Kind: changeModify}, {Path: "/node/file", Kind: changeAdd}},
		},
		{
			name: "directory replaced by file suppresses hidden children",
			base: diffTestFilesystem(map[string]*diffEntry{
				"/node":      diffTestEntry(diffDirectory, 0o755),
				"/node/file": diffTestEntry(diffRegular, 0o644),
			}),
			live: diffTestFilesystem(map[string]*diffEntry{
				"/node": diffTestEntry(diffRegular, 0o644),
			}),
			want: []containerChange{{Path: "/node", Kind: changeModify}},
		},
		{
			name: "modified file reaches the root ancestor",
			base: diffTestFilesystem(map[string]*diffEntry{
				"/etc":         diffTestEntry(diffDirectory, 0o755),
				"/etc/passwd":  &diffEntry{typ: diffRegular, perm: 0o644, size: 5, mtime: time.Unix(1700000000, 0).UTC()},
				"/etc/shadow":  diffTestEntry(diffRegular, 0o600),
				"/usr":         diffTestEntry(diffDirectory, 0o755),
				"/usr/bin/foo": diffTestEntry(diffRegular, 0o755),
			}),
			live: diffTestFilesystem(map[string]*diffEntry{
				"/etc":         diffTestEntry(diffDirectory, 0o755),
				"/etc/passwd":  &diffEntry{typ: diffRegular, perm: 0o644, size: 6, mtime: time.Unix(1700000000, 0).UTC()},
				"/etc/shadow":  diffTestEntry(diffRegular, 0o600),
				"/usr":         diffTestEntry(diffDirectory, 0o755),
				"/usr/bin/foo": diffTestEntry(diffRegular, 0o755),
			}),
			want: []containerChange{{Path: "/etc", Kind: changeModify}, {Path: "/etc/passwd", Kind: changeModify}},
		},
		{
			name: "unchanged tree produces nothing",
			base: diffTestFilesystem(map[string]*diffEntry{
				"/etc/passwd": diffTestEntry(diffRegular, 0o644),
			}),
			live: diffTestFilesystem(map[string]*diffEntry{
				"/etc/passwd": diffTestEntry(diffRegular, 0o644),
			}),
			want: []containerChange{},
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			got := computeContainerDiff(test.base, test.live)
			if len(got) != len(test.want) {
				t.Fatalf("changes = %#v, want %#v", got, test.want)
			}
			for i := range got {
				if got[i] != test.want[i] {
					t.Fatalf("changes[%d] = %#v, want %#v (all %#v)", i, got[i], test.want[i], got)
				}
			}
		})
	}
}

func TestDiffExcludedPathsHideMountCoveredBaseEntries(t *testing.T) {
	c := ContainerRecord{Config: ContainerConfig{HostConfig: HostConfig{
		Mounts: []Mount{
			{Type: "volume", Source: "data", Target: "/data"},
			{Type: "tmpfs", Target: "/run/cache"},
		},
		Tmpfs: map[string]string{"/tmp": "size=16m"},
	}}}
	excluded := diffExcludedPaths(c)
	for _, want := range []string{"/data", "/run/cache", "/tmp", "/proc", "/sys", "/dev", "/dink", "/etc/hosts", "/etc/hostname", "/etc/resolv.conf"} {
		if !containsString(excluded, want) {
			t.Fatalf("excluded paths %#v missing %s", excluded, want)
		}
	}

	base := diffTestFilesystem(map[string]*diffEntry{
		"/data":      diffTestEntry(diffDirectory, 0o755),
		"/data/seed": diffTestEntry(diffRegular, 0o644),
		"/etc":       diffTestEntry(diffDirectory, 0o755),
		"/etc/hosts": diffTestEntry(diffRegular, 0o644),
		"/keep":      diffTestEntry(diffDirectory, 0o755),
	})
	live := diffTestFilesystem(map[string]*diffEntry{
		"/data/new":     diffTestEntry(diffRegular, 0o644),
		"/etc":          diffTestEntry(diffDirectory, 0o755),
		"/etc/hostname": diffTestEntry(diffRegular, 0o644),
		"/keep":         diffTestEntry(diffDirectory, 0o755),
	})
	filterDiffExcluded(base, excluded)
	filterDiffExcluded(live, excluded)
	if changes := computeContainerDiff(base, live); len(changes) != 0 {
		t.Fatalf("mount-covered paths leaked into diff: %#v", changes)
	}
}

func TestDiffSynthesizesParentsBeforeHidingMounts(t *testing.T) {
	c := ContainerRecord{}
	excluded := diffExcludedPaths(c)
	base := diffTestFilesystem(map[string]*diffEntry{
		"/etc/hosts": diffTestEntry(diffRegular, 0o644),
	})
	live := diffTestFilesystem(map[string]*diffEntry{
		"/etc/hostname": diffTestEntry(diffRegular, 0o644),
	})
	// Parent synthesis must run before mount filtering. Otherwise removing the
	// only base child under /etc also removes the evidence that /etc exists,
	// and the surviving live parent looks like an added directory.
	ensureDiffParents(base)
	ensureDiffParents(live)
	filterDiffExcluded(base, excluded)
	filterDiffExcluded(live, excluded)
	if changes := computeContainerDiff(base, live); len(changes) != 0 {
		t.Fatalf("mount exclusion created a spurious parent change: %#v", changes)
	}
}

func TestContainerChangesStreamsRegistryBaseAndOwnedPodTar(t *testing.T) {
	server := httptest.NewServer(reg.New())
	defer server.Close()
	host := strings.TrimPrefix(server.URL, "http://")

	baseTar := diffTestArchive(t,
		diffTestMember{Name: "./etc", Type: tar.TypeDir},
		diffTestMember{Name: "./etc/passwd", Type: tar.TypeReg},
		diffTestMember{Name: "./etc/old", Type: tar.TypeReg},
		diffTestMember{Name: "./work", Type: tar.TypeDir},
		diffTestMember{Name: "./work/keep", Type: tar.TypeReg},
	)
	layer := static.NewLayer(baseTar, crtypes.OCILayer)
	image, err := mutate.AppendLayers(empty.Image, layer)
	if err != nil {
		t.Fatal(err)
	}
	config, err := image.ConfigFile()
	if err != nil {
		t.Fatal(err)
	}
	config.Architecture = "amd64"
	config.OS = "linux"
	image, err = mutate.ConfigFile(image, config)
	if err != nil {
		t.Fatal(err)
	}
	tag, err := name.NewTag(host + "/dink/diff-base:1")
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.Write(tag, image); err != nil {
		t.Fatal(err)
	}
	manifest, err := image.Digest()
	if err != nil {
		t.Fatal(err)
	}
	configName, err := image.ConfigName()
	if err != nil {
		t.Fatal(err)
	}
	rawConfig, err := image.RawConfigFile()
	if err != nil {
		t.Fatal(err)
	}

	engine, _, _ := newTestEngine(t, nil)
	record := ImageRecord{
		ID: "sha256:" + configName.Hex, Ref: tag.Name(),
		DigestRef:    host + "/dink/diff-base@" + manifest.String(),
		RepoTags:     []string{tag.Name()},
		RepoDigests:  []string{host + "/dink/diff-base@" + manifest.String()},
		Architecture: "amd64", OS: "linux", Config: rawConfig,
	}
	if err := engine.upsertImage(context.Background(), record); err != nil {
		t.Fatal(err)
	}

	container := ContainerRecord{
		ID: "diff-container-1234567890", Name: "diff-test", Created: time.Now().UTC(),
		ImageID: record.ID, ImageRef: record.Ref, Platform: "linux/amd64",
		Config: ContainerConfig{Image: "example.test/diff-base:1", HostConfig: HostConfig{
			Mounts: []Mount{{Type: "volume", Source: "work", Target: "/work/volume"}},
		}},
	}
	if _, err := engine.store(context.Background(), "container", container.Name, container); err != nil {
		t.Fatal(err)
	}
	addArchiveTestPod(t, engine, container)

	liveTar := diffTestArchive(t,
		diffTestMember{Name: ".", Type: tar.TypeDir},
		diffTestMember{Name: "./etc", Type: tar.TypeDir},
		diffTestMember{Name: "./etc/passwd", Type: tar.TypeReg},
		diffTestMember{Name: "./etc/added", Type: tar.TypeReg},
		diffTestMember{Name: "./etc/hosts", Type: tar.TypeReg},
		diffTestMember{Name: "./work", Type: tar.TypeDir},
		diffTestMember{Name: "./work/keep", Type: tar.TypeReg},
		diffTestMember{Name: "./work/file", Type: tar.TypeReg},
		diffTestMember{Name: "./work/volume", Type: tar.TypeDir},
		diffTestMember{Name: "./work/volume/sentinel", Type: tar.TypeReg},
		diffTestMember{Name: "./proc/version", Type: tar.TypeReg},
	)
	runtime := &archiveTestRuntime{output: liveTar}
	engine.runtime = runtime
	engine.routes()

	request := httptest.NewRequest(http.MethodGet, "/containers/diff-test/changes", nil)
	response := httptest.NewRecorder()
	engine.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("changes status = %d, body = %s", response.Code, response.Body.String())
	}
	var changes []containerChange
	if err := json.Unmarshal(response.Body.Bytes(), &changes); err != nil {
		t.Fatalf("decode changes: %v (%s)", err, response.Body.String())
	}
	want := []containerChange{
		{Path: "/etc", Kind: changeModify},
		{Path: "/etc/added", Kind: changeAdd},
		{Path: "/etc/old", Kind: changeDelete},
		{Path: "/work", Kind: changeModify},
		{Path: "/work/file", Kind: changeAdd},
	}
	if len(changes) != len(want) {
		t.Fatalf("changes = %#v, want %#v", changes, want)
	}
	for i := range changes {
		if changes[i] != want[i] {
			t.Fatalf("changes[%d] = %#v, want %#v (all %#v)", i, changes[i], want[i], changes)
		}
	}
	for _, change := range changes {
		switch {
		case strings.HasPrefix(change.Path, "/proc"), strings.HasPrefix(change.Path, "/work/volume"),
			change.Path == "/etc/hosts":
			t.Fatalf("hidden mount path leaked into diff: %#v", change)
		}
	}

	if len(runtime.requests) != 1 {
		t.Fatalf("runtime exec calls = %d", len(runtime.requests))
	}
	seen := runtime.requests[0]
	wantCommand := exportTarCommand(exportExcludeMembers(container))
	if !equalStrings(seen.Command, wantCommand) {
		t.Fatalf("diff command = %#v, want %#v", seen.Command, wantCommand)
	}
	for _, member := range []string{"--exclude=./proc", "--exclude=./work/volume", "--exclude=./etc/hosts"} {
		if !containsString(seen.Command, member) {
			t.Fatalf("diff command missing %q: %#v", member, seen.Command)
		}
	}
}

func TestContainerChangesStoppedContainerIsExplicit(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	engine.testContainer(t, "diff-stopped", "diff-stopped", nil, "")
	engine.routes()

	request := httptest.NewRequest(http.MethodGet, "/containers/diff-stopped/changes", nil)
	response := httptest.NewRecorder()
	engine.ServeHTTP(response, request)
	if response.Code != http.StatusConflict {
		t.Fatalf("stopped diff status = %d, want 409; body = %s", response.Code, response.Body.String())
	}
	if !strings.Contains(response.Body.String(), "no retained filesystem") {
		t.Fatalf("stopped diff body = %q, want a retained-filesystem explanation", response.Body.String())
	}
}

func TestContainerChangesRequiresRunningContainer(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "diff-terminated", "diff-terminated", nil, "")
	pod := archiveTestPod(t, engine, container)
	pod.Status.Phase = core.PodSucceeded
	pod.Status.ContainerStatuses = []core.ContainerStatus{{
		Name:  workloadContainer,
		State: core.ContainerState{Terminated: &core.ContainerStateTerminated{ExitCode: 0}},
	}}
	if _, err := engine.client.CoreV1().Pods(engine.namespace).Create(context.Background(), pod, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	engine.routes()

	request := httptest.NewRequest(http.MethodGet, "/containers/diff-terminated/changes", nil)
	response := httptest.NewRecorder()
	engine.ServeHTTP(response, request)
	if response.Code != http.StatusConflict {
		t.Fatalf("terminated diff status = %d, want 409; body = %s", response.Code, response.Body.String())
	}
	if !strings.Contains(response.Body.String(), "is not running") {
		t.Fatalf("terminated diff body = %q, want an explicit running requirement", response.Body.String())
	}
}

func TestContainerChangesWithoutImmutableDigestIsUnsupported(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	record := ImageRecord{ID: "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", Ref: "example.test/local:1"}
	if err := engine.upsertImage(context.Background(), record); err != nil {
		t.Fatal(err)
	}
	container := ContainerRecord{
		ID: "diff-no-digest", Name: "diff-no-digest", Created: time.Now().UTC(),
		ImageID: record.ID, ImageRef: record.Ref, Config: ContainerConfig{Image: record.Ref},
	}
	if _, err := engine.store(context.Background(), "container", container.Name, container); err != nil {
		t.Fatal(err)
	}
	addArchiveTestPod(t, engine, container)
	runtime := &archiveTestRuntime{}
	engine.runtime = runtime
	engine.routes()

	request := httptest.NewRequest(http.MethodGet, "/containers/diff-no-digest/changes", nil)
	response := httptest.NewRecorder()
	engine.ServeHTTP(response, request)
	if response.Code != http.StatusNotImplemented {
		t.Fatalf("missing digest diff status = %d, want 501; body = %s", response.Code, response.Body.String())
	}
	if !strings.Contains(response.Body.String(), "base image layers") {
		t.Fatalf("missing digest diff body = %q, want a layer-source explanation", response.Body.String())
	}
	if len(runtime.requests) != 0 {
		t.Fatalf("missing digest diff still executed in the Pod: %#v", runtime.requests)
	}
}

func TestContainerChangesReportsMissingTarBeforeResponse(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	container := engine.testContainer(t, "diff-no-tar", "diff-no-tar", nil, "")
	addArchiveTestPod(t, engine, container)
	engine.runtime = &archiveTestRuntime{exitCode: 127, stderr: "tar: not found"}
	// Supply a registry-backed image so the route reaches the live tar.
	server := httptest.NewServer(reg.New())
	defer server.Close()
	host := strings.TrimPrefix(server.URL, "http://")
	baseTar := diffTestArchive(t, diffTestMember{Name: "./etc", Type: tar.TypeDir})
	layer := static.NewLayer(baseTar, crtypes.OCILayer)
	image, err := mutate.AppendLayers(empty.Image, layer)
	if err != nil {
		t.Fatal(err)
	}
	tag, err := name.NewTag(host + "/dink/diff-no-tar:1")
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.Write(tag, image); err != nil {
		t.Fatal(err)
	}
	manifest, err := image.Digest()
	if err != nil {
		t.Fatal(err)
	}
	configName, err := image.ConfigName()
	if err != nil {
		t.Fatal(err)
	}
	record := ImageRecord{
		ID: "sha256:" + configName.Hex, Ref: tag.Name(),
		DigestRef: host + "/dink/diff-no-tar@" + manifest.String(),
	}
	if err := engine.upsertImage(context.Background(), record); err != nil {
		t.Fatal(err)
	}
	container.ImageID = record.ID
	container.ImageRef = record.Ref
	if err := engine.updateRecord(context.Background(), mustDiffRecord(t, engine, "container", container.Name), container); err != nil {
		t.Fatal(err)
	}
	engine.routes()

	request := httptest.NewRequest(http.MethodGet, "/containers/diff-no-tar/changes", nil)
	response := httptest.NewRecorder()
	engine.ServeHTTP(response, request)
	if response.Code != http.StatusInternalServerError {
		t.Fatalf("missing tar diff status = %d, want 500; body = %s", response.Code, response.Body.String())
	}
	if !strings.Contains(response.Body.String(), "requires a tar executable") {
		t.Fatalf("missing tar diff body = %q, want an explicit tar requirement", response.Body.String())
	}
}

func mustDiffRecord(t *testing.T, engine *Engine, kind, name string) *core.ConfigMap {
	t.Helper()
	record, err := engine.getRecord(context.Background(), kind, name)
	if err != nil {
		t.Fatal(err)
	}
	return record
}

func TestReadDiffLayerSkipsWhiteoutBookkeeping(t *testing.T) {
	archive := diffTestArchive(t,
		diffTestMember{Name: "./.wh..wh.plnk/123/abc", Type: tar.TypeReg},
		diffTestMember{Name: "./etc", Type: tar.TypeDir},
	)
	entries, whiteouts, err := readDiffLayer(bytes.NewReader(archive))
	if err != nil {
		t.Fatal(err)
	}
	if len(whiteouts) != 0 {
		t.Fatalf("bookkeeping entries became whiteouts: %#v", whiteouts)
	}
	if _, ok := entries["/.wh..wh.plnk/123/abc"]; ok {
		t.Fatalf("bookkeeping entry leaked into filesystem: %#v", entries)
	}
	if _, ok := entries["/etc"]; !ok {
		t.Fatalf("normal entry missing: %#v", entries)
	}
}
