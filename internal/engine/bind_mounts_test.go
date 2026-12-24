package engine

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func bindTestEngine(t *testing.T, roots []string, maxBytes int64) *Engine {
	t.Helper()
	engine, _, _ := newTestEngine(t, func(cfg *Config) {
		cfg.BindRoots = roots
		cfg.BindSourceMaxBytes = maxBytes
	})
	return engine
}

func TestReadOnlyDirectoryBindProjectsOwnedSecret(t *testing.T) {
	root := t.TempDir()
	workspace := filepath.Join(root, "workspace")
	if err := os.MkdirAll(filepath.Join(workspace, "nested"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(workspace, "hello.txt"), []byte("hello"), 0o444); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(workspace, "nested", "run.sh"), []byte("#!/bin/sh\n"), 0o555); err != nil {
		t.Fatal(err)
	}
	engine := bindTestEngine(t, []string{root}, 0)
	container := &core.Container{Name: workloadContainer}
	spec := &core.PodSpec{}
	hostConfig := HostConfig{Binds: []string{workspace + ":/workspace:ro"}}
	if err := engine.attachMounts(context.Background(), container, spec, hostConfig, "container-id", true); err != nil {
		t.Fatal(err)
	}
	if len(spec.Volumes) != 1 || spec.Volumes[0].Secret == nil {
		t.Fatalf("expected one Secret-backed volume, got %#v", spec.Volumes)
	}
	volume := spec.Volumes[0].Secret
	if len(volume.Items) != 2 {
		t.Fatalf("expected two projected files, got %#v", volume.Items)
	}
	paths := map[string]string{}
	for _, item := range volume.Items {
		paths[item.Path] = item.Key
	}
	if paths["hello.txt"] == "" || paths["nested/run.sh"] == "" {
		t.Fatalf("projected paths do not preserve the directory tree: %#v", paths)
	}
	if volume.DefaultMode == nil || *volume.DefaultMode != 0o555 {
		t.Fatalf("expected executable snapshot mode 0555, got %v", volume.DefaultMode)
	}
	if len(container.VolumeMounts) != 1 || !container.VolumeMounts[0].ReadOnly || container.VolumeMounts[0].MountPath != "/workspace" {
		t.Fatalf("unexpected volume mount: %#v", container.VolumeMounts)
	}
	secret, err := engine.client.CoreV1().Secrets(engine.namespace).Get(context.Background(), volume.SecretName, meta.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !engine.owns(secret, "mount") || secret.Labels[containerLabel] != shortID("container-id") {
		t.Fatalf("projected Secret is not owned and Pod-scoped: labels=%v owners=%v", secret.Labels, secret.OwnerReferences)
	}
	if string(secret.Data[paths["hello.txt"]]) != "hello" {
		t.Fatalf("projected content mismatch: %#v", secret.Data)
	}
	for _, volume := range spec.Volumes {
		if volume.HostPath != nil {
			t.Fatal("dink must never emit a hostPath volume")
		}
	}

	// Container create validates the projection without materializing it, and
	// start materializes it again. The upsert must be idempotent.
	spec = &core.PodSpec{}
	container = &core.Container{Name: workloadContainer}
	if err := engine.attachMounts(context.Background(), container, spec, hostConfig, "container-id", false); err != nil {
		t.Fatal(err)
	}
	if err := engine.attachMounts(context.Background(), container, spec, hostConfig, "container-id", true); err != nil {
		t.Fatal(err)
	}
	if err := engine.removeMountSecrets(context.Background(), "container-id"); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.client.CoreV1().Secrets(engine.namespace).Get(context.Background(), volume.SecretName, meta.GetOptions{}); err == nil {
		t.Fatal("mount Secret was not removed with its container")
	}
}

func TestSingleFileBindUsesSubPath(t *testing.T) {
	root := t.TempDir()
	file := filepath.Join(root, "token")
	if err := os.WriteFile(file, []byte("s3cr3t"), 0o444); err != nil {
		t.Fatal(err)
	}
	engine := bindTestEngine(t, []string{root}, 0)
	container := &core.Container{Name: workloadContainer}
	spec := &core.PodSpec{}
	hostConfig := HostConfig{Mounts: []Mount{{Type: "bind", Source: file, Target: "/run/secrets/token", ReadOnly: true, BindOptions: &BindOptions{}}}}
	if err := engine.attachMounts(context.Background(), container, spec, hostConfig, "container-id", true); err != nil {
		t.Fatal(err)
	}
	if len(spec.Volumes) != 1 || spec.Volumes[0].Secret == nil {
		t.Fatalf("expected one Secret-backed volume, got %#v", spec.Volumes)
	}
	secret := spec.Volumes[0].Secret
	if secret.DefaultMode == nil || *secret.DefaultMode != 0o444 {
		t.Fatalf("expected non-executable mode 0444, got %v", secret.DefaultMode)
	}
	if len(container.VolumeMounts) != 1 || container.VolumeMounts[0].SubPath != "content" {
		t.Fatalf("single-file bind must use a Secret subPath: %#v", container.VolumeMounts)
	}
	stored, err := engine.client.CoreV1().Secrets(engine.namespace).Get(context.Background(), secret.SecretName, meta.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if string(stored.Data["content"]) != "s3cr3t" {
		t.Fatalf("unexpected projected content")
	}
}

func TestReadOnlyBindValidation(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	file := filepath.Join(root, "file")
	if err := os.WriteFile(file, []byte("data"), 0o444); err != nil {
		t.Fatal(err)
	}
	engine := bindTestEngine(t, []string{root}, 0)
	container := &core.Container{Name: workloadContainer}

	check := func(hostConfig HostConfig, wanted string) {
		t.Helper()
		_, err := engine.podSpec(context.Background(), ContainerRecord{
			ID: "container-id", Name: "app", Config: ContainerConfig{Image: "busybox:1.37", HostConfig: hostConfig},
			Command: []string{"true"},
		}, false)
		if err == nil || !strings.Contains(err.Error(), wanted) {
			t.Fatalf("expected error containing %q, got %v", wanted, err)
		}
	}

	check(HostConfig{Binds: []string{file + ":/data"}}, "writable host bind")
	check(HostConfig{Binds: []string{filepath.Join(outside, "file") + ":/data:ro"}}, "outside the daemon-authorized")
	check(HostConfig{Mounts: []Mount{{Type: "bind", Source: file, Target: "/data", ReadOnly: true, BindOptions: &BindOptions{Propagation: "shared"}}}}, "propagation")

	noRoots, _, _ := newTestEngine(t, nil)
	_, err := noRoots.podSpec(context.Background(), ContainerRecord{
		ID: "container-id", Name: "app", Config: ContainerConfig{Image: "busybox:1.37", HostConfig: HostConfig{Binds: []string{file + ":/data:ro"}}},
		Command: []string{"true"},
	}, false)
	if err == nil || !strings.Contains(err.Error(), "--bind-source-root") {
		t.Fatalf("expected an explicit root error, got %v", err)
	}
	_ = container
}

func TestBindSnapshotRejectsSymlinksAndLimits(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "src")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(root, "elsewhere"), filepath.Join(dir, "link")); err != nil {
		t.Fatal(err)
	}
	engine := bindTestEngine(t, []string{root}, 0)
	container := &core.Container{Name: workloadContainer}
	_, err := engine.podSpec(context.Background(), ContainerRecord{
		ID: "container-id", Name: "app", Config: ContainerConfig{Image: "busybox:1.37", HostConfig: HostConfig{Binds: []string{dir + ":/data:ro"}}},
		Command: []string{"true"},
	}, false)
	if err == nil || !strings.Contains(err.Error(), "symbolic link") {
		t.Fatalf("expected symlink rejection, got %v", err)
	}

	limited := bindTestEngine(t, []string{root}, 4)
	file := filepath.Join(root, "large")
	if err := os.WriteFile(file, []byte("more than four bytes"), 0o444); err != nil {
		t.Fatal(err)
	}
	_, err = limited.podSpec(context.Background(), ContainerRecord{
		ID: "container-id", Name: "app", Config: ContainerConfig{Image: "busybox:1.37", HostConfig: HostConfig{Binds: []string{file + ":/data:ro"}}},
		Command: []string{"true"},
	}, false)
	if err == nil || !strings.Contains(err.Error(), "snapshot limit") {
		t.Fatalf("expected size limit rejection, got %v", err)
	}
	_ = container
}

func TestBindMountParseAndInspect(t *testing.T) {
	mount, err := parseBind("/tmp/source:/target:ro")
	if err != nil {
		t.Fatal(err)
	}
	if mount.Type != "bind" || !mount.ReadOnly || mount.Source != "/tmp/source" {
		t.Fatalf("unexpected parsed bind mount: %#v", mount)
	}
	named, err := parseBind("data:/data")
	if err != nil {
		t.Fatal(err)
	}
	if named.Type != "volume" || named.ReadOnly {
		t.Fatalf("unexpected parsed volume mount: %#v", named)
	}
}

func TestBindRootHandleIsPinnedAcrossPathReplacement(t *testing.T) {
	parent := t.TempDir()
	root := filepath.Join(parent, "root")
	other := filepath.Join(parent, "other")
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(other, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "file"), []byte("original"), 0o444); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(other, "file"), []byte("replacement"), 0o444); err != nil {
		t.Fatal(err)
	}
	engine := bindTestEngine(t, []string{root}, 0)
	if err := os.Rename(root, root+"-moved"); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(other, root); err != nil {
		t.Fatal(err)
	}
	snapshot, err := engine.loadBindSnapshot(filepath.Join(root, "file"))
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.files) != 1 || string(snapshot.files[0].data) != "original" {
		t.Fatalf("bind snapshot followed a replaced root path: %#v", snapshot.files)
	}
}
