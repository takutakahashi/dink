package engine

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

func writableBindTestEngine(t *testing.T, root, pvcName string, uid types.UID) *Engine {
	t.Helper()
	engine := bindTestEngine(t, nil, 0)
	pvc := &core.PersistentVolumeClaim{ObjectMeta: meta.ObjectMeta{
		Name: pvcName, Namespace: engine.namespace, UID: uid,
		Labels: map[string]string{"example.com/keep": "true"},
	}}
	if _, err := engine.client.CoreV1().PersistentVolumeClaims(engine.namespace).Create(context.Background(), pvc, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	mappings, err := openBindPVCMappings(context.Background(), engine.client, engine.namespace,
		[]string{root + "=" + pvcName + ":projects"})
	if err != nil {
		t.Fatal(err)
	}
	engine.bindPVC = mappings
	t.Cleanup(func() { closeBindPVCMappings(engine.bindPVC) })
	return engine
}

func TestWritableBindProjectsMappedPVCReadWrite(t *testing.T) {
	root := t.TempDir()
	state := filepath.Join(root, "app", "state")
	if err := os.MkdirAll(state, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(state, "existing.txt"), []byte("existing"), 0o644); err != nil {
		t.Fatal(err)
	}
	engine := writableBindTestEngine(t, root, "operator-pvc", "pvc-uid-1")
	container := &core.Container{Name: workloadContainer}
	spec := &core.PodSpec{}
	hostConfig := HostConfig{Binds: []string{state + ":/workspace:rw"}}
	if err := engine.attachMounts(context.Background(), container, spec, hostConfig, "container-id", false); err != nil {
		t.Fatal(err)
	}
	if len(spec.Volumes) != 1 {
		t.Fatalf("expected one projected volume, got %#v", spec.Volumes)
	}
	source := spec.Volumes[0].VolumeSource
	if source.PersistentVolumeClaim == nil || source.PersistentVolumeClaim.ClaimName != "operator-pvc" {
		t.Fatalf("expected operator PVC volume, got %#v", source)
	}
	if source.PersistentVolumeClaim.ReadOnly {
		t.Fatal("writable bind must not mark the PVC read-only")
	}
	if source.Secret != nil || source.HostPath != nil {
		t.Fatalf("writable bind must not use a Secret or hostPath: %#v", source)
	}
	if len(container.VolumeMounts) != 1 {
		t.Fatalf("expected one volume mount, got %#v", container.VolumeMounts)
	}
	mount := container.VolumeMounts[0]
	if mount.MountPath != "/workspace" || mount.ReadOnly || mount.SubPath != "projects/app/state" {
		t.Fatalf("unexpected writable mount: %#v", mount)
	}

	pvc, err := engine.client.CoreV1().PersistentVolumeClaims(engine.namespace).Get(context.Background(), "operator-pvc", meta.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if pvc.UID != types.UID("pvc-uid-1") || len(pvc.OwnerReferences) != 0 || !reflect.DeepEqual(pvc.Labels, map[string]string{"example.com/keep": "true"}) {
		t.Fatalf("operator PVC was mutated: %#v", pvc.ObjectMeta)
	}
}

func TestWritableFileBindUsesPVCSubPath(t *testing.T) {
	root := t.TempDir()
	file := filepath.Join(root, "app", "token")
	if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte("token"), 0o644); err != nil {
		t.Fatal(err)
	}
	engine := writableBindTestEngine(t, root, "operator-pvc", "pvc-uid-1")
	container := &core.Container{Name: workloadContainer}
	spec := &core.PodSpec{}
	hostConfig := HostConfig{Mounts: []Mount{{Type: "bind", Source: file, Target: "/run/token", ReadOnly: false}}}
	if err := engine.attachMounts(context.Background(), container, spec, hostConfig, "container-id", false); err != nil {
		t.Fatal(err)
	}
	if len(container.VolumeMounts) != 1 || container.VolumeMounts[0].SubPath != "projects/app/token" {
		t.Fatalf("unexpected file mount: %#v", container.VolumeMounts)
	}
	if len(spec.Volumes) != 1 || spec.Volumes[0].PersistentVolumeClaim == nil {
		t.Fatalf("expected a PVC-backed file mount, got %#v", spec.Volumes)
	}
}

func TestWritableBindRejectsUnmappedSource(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	if err := os.WriteFile(filepath.Join(outside, "file"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	engine := writableBindTestEngine(t, root, "operator-pvc", "pvc-uid-1")
	container := &core.Container{Name: workloadContainer}
	spec := &core.PodSpec{}
	err := engine.attachMounts(context.Background(), container, spec, HostConfig{
		Binds: []string{filepath.Join(outside, "file") + ":/data:rw"},
	}, "container-id", false)
	if err == nil || !strings.Contains(err.Error(), "--bind-pvc-mapping") {
		t.Fatalf("expected an explicit mapping error, got %v", err)
	}

	noMapping := bindTestEngine(t, nil, 0)
	err = noMapping.attachMounts(context.Background(), &core.Container{Name: workloadContainer}, &core.PodSpec{}, HostConfig{
		Binds: []string{filepath.Join(root, "app") + ":/data:rw"},
	}, "container-id", false)
	if err == nil || !strings.Contains(err.Error(), "--bind-pvc-mapping") {
		t.Fatalf("expected a missing mapping error, got %v", err)
	}
}

func TestWritableBindRejectsSymlinkAndMissingSource(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "app"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("/etc", filepath.Join(root, "app", "escape")); err != nil {
		t.Fatal(err)
	}
	engine := writableBindTestEngine(t, root, "operator-pvc", "pvc-uid-1")
	container := &core.Container{Name: workloadContainer}
	spec := &core.PodSpec{}
	err := engine.attachMounts(context.Background(), container, spec, HostConfig{
		Binds: []string{filepath.Join(root, "app", "escape") + ":/data:rw"},
	}, "container-id", false)
	if err == nil || !strings.Contains(err.Error(), "symbolic link") {
		t.Fatalf("expected symlink rejection, got %v", err)
	}

	err = engine.attachMounts(context.Background(), &core.Container{Name: workloadContainer}, &core.PodSpec{}, HostConfig{
		Binds: []string{filepath.Join(root, "app", "missing") + ":/data:rw"},
	}, "container-id", false)
	if err == nil || !strings.Contains(err.Error(), "does not exist") {
		t.Fatalf("expected missing-source rejection, got %v", err)
	}
}

func TestWritableBindRejectsReplacedPVCIdentity(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "app"), 0o755); err != nil {
		t.Fatal(err)
	}
	engine := writableBindTestEngine(t, root, "operator-pvc", "pvc-uid-1")
	pvcs := engine.client.CoreV1().PersistentVolumeClaims(engine.namespace)
	if err := pvcs.Delete(context.Background(), "operator-pvc", meta.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	replacement := &core.PersistentVolumeClaim{ObjectMeta: meta.ObjectMeta{
		Name: "operator-pvc", Namespace: engine.namespace, UID: types.UID("pvc-uid-2"),
	}}
	if _, err := pvcs.Create(context.Background(), replacement, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	err := engine.attachMounts(context.Background(), &core.Container{Name: workloadContainer}, &core.PodSpec{}, HostConfig{
		Binds: []string{filepath.Join(root, "app") + ":/data:rw"},
	}, "container-id", false)
	if err == nil || !strings.Contains(err.Error(), "identity changed") {
		t.Fatalf("expected replaced PVC rejection, got %v", err)
	}
}

func TestReadOnlyBindUsesMappedPVCReadOnly(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "app"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "app", "visible.txt"), []byte("live"), 0o644); err != nil {
		t.Fatal(err)
	}
	engine := writableBindTestEngine(t, root, "operator-pvc", "pvc-uid-1")
	hostConfig := HostConfig{Binds: []string{filepath.Join(root, "app") + ":/data:ro"}}
	for _, materialize := range []bool{false, true} {
		container := &core.Container{Name: workloadContainer}
		spec := &core.PodSpec{}
		if err := engine.attachMounts(context.Background(), container, spec, hostConfig, "container-id", materialize); err != nil {
			t.Fatalf("materialize=%t: %v", materialize, err)
		}
		if len(spec.Volumes) != 1 || spec.Volumes[0].PersistentVolumeClaim == nil {
			t.Fatalf("materialize=%t: expected one PVC-backed read-only volume, got %#v", materialize, spec.Volumes)
		}
		claim := spec.Volumes[0].PersistentVolumeClaim
		if claim.ClaimName != "operator-pvc" || !claim.ReadOnly {
			t.Fatalf("materialize=%t: read-only mapped bind must use a read-only operator PVC claim, got %#v", materialize, claim)
		}
		if len(container.VolumeMounts) != 1 {
			t.Fatalf("materialize=%t: expected one mount, got %#v", materialize, container.VolumeMounts)
		}
		mount := container.VolumeMounts[0]
		if mount.MountPath != "/data" || !mount.ReadOnly || mount.SubPath != "projects/app" {
			t.Fatalf("materialize=%t: unexpected read-only mapped mount: %#v", materialize, mount)
		}
	}
	secrets, err := engine.client.CoreV1().Secrets(engine.namespace).List(context.Background(), meta.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(secrets.Items) != 0 {
		t.Fatalf("mapped read-only bind must not materialize a snapshot Secret, got %#v", secrets.Items)
	}
}

func TestReadOnlyBindOutsideMappingFallsBackToSnapshot(t *testing.T) {
	mappedRoot := t.TempDir()
	snapshotRoot := t.TempDir()
	workspace := filepath.Join(snapshotRoot, "workspace")
	if err := os.MkdirAll(workspace, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(workspace, "hello.txt"), []byte("snapshot"), 0o444); err != nil {
		t.Fatal(err)
	}
	engine := writableBindTestEngine(t, mappedRoot, "operator-pvc", "pvc-uid-1")
	roots, err := openBindRoots([]string{snapshotRoot})
	if err != nil {
		t.Fatal(err)
	}
	engine.bindRoots = roots
	t.Cleanup(func() { closeBindRoots(engine.bindRoots) })

	container := &core.Container{Name: workloadContainer}
	spec := &core.PodSpec{}
	if err := engine.attachMounts(context.Background(), container, spec, HostConfig{
		Binds: []string{workspace + ":/data:ro"},
	}, "container-id", true); err != nil {
		t.Fatal(err)
	}
	if len(spec.Volumes) != 1 || spec.Volumes[0].Secret == nil {
		t.Fatalf("unmapped read-only source must fall back to a Secret snapshot, got %#v", spec.Volumes)
	}
	if len(container.VolumeMounts) != 1 || !container.VolumeMounts[0].ReadOnly {
		t.Fatalf("unexpected snapshot mount: %#v", container.VolumeMounts)
	}
	secret, err := engine.client.CoreV1().Secrets(engine.namespace).Get(context.Background(), spec.Volumes[0].Secret.SecretName, meta.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if string(secret.Data["f0"]) != "snapshot" {
		t.Fatalf("unexpected snapshot content: %#v", secret.Data)
	}
}

func TestReadOnlyMappedLongMountUsesPVCReadOnly(t *testing.T) {
	root := t.TempDir()
	app := filepath.Join(root, "app", "config")
	if err := os.MkdirAll(app, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(app, "live.txt"), []byte("live"), 0o644); err != nil {
		t.Fatal(err)
	}
	engine := writableBindTestEngine(t, root, "operator-pvc", "pvc-uid-1")
	container := &core.Container{Name: workloadContainer}
	spec := &core.PodSpec{}
	if err := engine.attachMounts(context.Background(), container, spec, HostConfig{
		Mounts: []Mount{{Type: "bind", Source: app, Target: "/config", ReadOnly: true}},
	}, "container-id", true); err != nil {
		t.Fatal(err)
	}
	if len(spec.Volumes) != 1 || spec.Volumes[0].PersistentVolumeClaim == nil || spec.Volumes[0].Secret != nil {
		t.Fatalf("long read-only mount must use a PVC, not a snapshot Secret: %#v", spec.Volumes)
	}
	claim := spec.Volumes[0].PersistentVolumeClaim
	if claim.ClaimName != "operator-pvc" || !claim.ReadOnly {
		t.Fatalf("expected a read-only operator PVC claim, got %#v", claim)
	}
	if len(container.VolumeMounts) != 1 || !container.VolumeMounts[0].ReadOnly || container.VolumeMounts[0].SubPath != "projects/app/config" {
		t.Fatalf("unexpected long read-only mapped mount: %#v", container.VolumeMounts)
	}
}

func TestPodSpecReadOnlyMappedBindBothSyntaxes(t *testing.T) {
	root := t.TempDir()
	app := filepath.Join(root, "app")
	if err := os.MkdirAll(app, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(app, "live.txt"), []byte("live"), 0o644); err != nil {
		t.Fatal(err)
	}
	engine := writableBindTestEngine(t, root, "operator-pvc", "pvc-uid-1")
	cases := map[string]HostConfig{
		"binds":  {Binds: []string{app + ":/data:ro"}},
		"mounts": {Mounts: []Mount{{Type: "bind", Source: app, Target: "/data", ReadOnly: true}}},
	}
	for name, hostConfig := range cases {
		t.Run(name, func(t *testing.T) {
			for _, materialize := range []bool{false, true} {
				pod, err := engine.podSpec(context.Background(), ContainerRecord{
					ID: "container-id", Name: "app", Config: ContainerConfig{Image: "busybox:1.37", HostConfig: hostConfig},
					Command: []string{"true"},
				}, materialize)
				if err != nil {
					t.Fatalf("materialize=%t: %v", materialize, err)
				}
				if len(pod.Spec.Volumes) != 1 || pod.Spec.Volumes[0].PersistentVolumeClaim == nil || pod.Spec.Volumes[0].Secret != nil {
					t.Fatalf("materialize=%t: expected one PVC volume, got %#v", materialize, pod.Spec.Volumes)
				}
				claim := pod.Spec.Volumes[0].PersistentVolumeClaim
				if !claim.ReadOnly || claim.ClaimName != "operator-pvc" {
					t.Fatalf("materialize=%t: expected read-only operator PVC, got %#v", materialize, claim)
				}
				mounts := pod.Spec.Containers[0].VolumeMounts
				if len(mounts) != 1 || !mounts[0].ReadOnly || mounts[0].SubPath != "projects/app" {
					t.Fatalf("materialize=%t: unexpected mounts %#v", materialize, mounts)
				}
			}
		})
	}
	secrets, err := engine.client.CoreV1().Secrets(engine.namespace).List(context.Background(), meta.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(secrets.Items) != 0 {
		t.Fatalf("mapped read-only podSpec must not create snapshot Secrets, got %#v", secrets.Items)
	}
}

func TestReadOnlyBindMappedRootWinsOverSnapshotRoot(t *testing.T) {
	root := t.TempDir()
	workspace := filepath.Join(root, "app")
	if err := os.MkdirAll(workspace, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(workspace, "live.txt"), []byte("live"), 0o644); err != nil {
		t.Fatal(err)
	}
	engine := writableBindTestEngine(t, root, "operator-pvc", "pvc-uid-1")
	roots, err := openBindRoots([]string{root})
	if err != nil {
		t.Fatal(err)
	}
	engine.bindRoots = roots
	t.Cleanup(func() { closeBindRoots(engine.bindRoots) })

	spec := &core.PodSpec{}
	container := &core.Container{Name: workloadContainer}
	if err := engine.attachMounts(context.Background(), container, spec, HostConfig{
		Binds: []string{workspace + ":/data:ro"},
	}, "container-id", true); err != nil {
		t.Fatal(err)
	}
	if len(spec.Volumes) != 1 || spec.Volumes[0].PersistentVolumeClaim == nil || spec.Volumes[0].Secret != nil {
		t.Fatalf("mapped root must take precedence over snapshot roots, got %#v", spec.Volumes)
	}
	if !container.VolumeMounts[0].ReadOnly || container.VolumeMounts[0].SubPath != "projects/app" {
		t.Fatalf("unexpected mapped mount: %#v", container.VolumeMounts)
	}
}

func TestOpenBindPVCMappingsValidation(t *testing.T) {
	client := newTestEngineClient(t)
	root := t.TempDir()
	createPVCTestObject(t, client, "operator-pvc", "pvc-uid-1")

	check := func(values []string, wanted string) {
		t.Helper()
		_, err := openBindPVCMappings(context.Background(), client, "test-ns", values)
		if err == nil || !strings.Contains(err.Error(), wanted) {
			t.Fatalf("expected error containing %q, got %v", wanted, err)
		}
	}
	check([]string{root + "=operator-pvc"}, "ROOT=PVC:SUBPATH")
	check([]string{root + "=missing:projects"}, "cannot get operator PVC")
	check([]string{root + "=operator-pvc:../escape"}, ".. components")
	check([]string{"/=operator-pvc:projects"}, "too broad")
	check([]string{root + "=operator-pvc:projects", root + "=operator-pvc:other"}, "more than once")
}
