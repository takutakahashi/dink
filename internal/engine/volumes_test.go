package engine

import (
	"context"
	"encoding/json"
	"testing"

	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestVolumePVCNamesMatchWorkloadReference(t *testing.T) {
	e, client, _ := newTestEngine(t, nil)
	ctx := context.Background()

	volume, err := e.ensureVolume(ctx, "data", nil)
	if err != nil {
		t.Fatal(err)
	}
	want := e.volumePVCName("data")
	if volume.PVCName != want {
		t.Fatalf("volume record references PVC %q, want %q", volume.PVCName, want)
	}
	pvc, err := client.CoreV1().PersistentVolumeClaims(e.namespace).Get(ctx, volume.PVCName, meta.GetOptions{})
	if err != nil {
		t.Fatalf("PVC %q referenced by volume record does not exist: %v", volume.PVCName, err)
	}
	if !e.owns(pvc, "volume") {
		t.Fatalf("PVC %q is not owned by this dink instance", pvc.Name)
	}

	container := &core.Container{Name: "app"}
	spec := &core.PodSpec{}
	if err := e.attachMounts(ctx, container, spec, HostConfig{Binds: []string{"data:/data"}}, "container-1", true); err != nil {
		t.Fatal(err)
	}
	if len(spec.Volumes) != 1 || spec.Volumes[0].PersistentVolumeClaim == nil {
		t.Fatalf("expected one PVC volume, got %#v", spec.Volumes)
	}
	if got := spec.Volumes[0].PersistentVolumeClaim.ClaimName; got != pvc.Name {
		t.Fatalf("Pod references PVC %q but volume creation created %q", got, pvc.Name)
	}
}

func TestStaleVolumePVCRecordIsNormalized(t *testing.T) {
	e, _, _ := newTestEngine(t, nil)
	ctx := context.Background()

	volume, err := e.ensureVolume(ctx, "data", nil)
	if err != nil {
		t.Fatal(err)
	}
	record, err := e.getRecord(ctx, "volume", "data")
	if err != nil {
		t.Fatal(err)
	}
	volume.PVCName = "dink-pvc-stale"
	if err := e.updateRecord(ctx, record, volume); err != nil {
		t.Fatal(err)
	}

	_, found, err := e.findVolume(ctx, "data")
	if err != nil {
		t.Fatal(err)
	}
	if found.PVCName != e.volumePVCName("data") {
		t.Fatalf("stale PVC name was not normalized: %q", found.PVCName)
	}

	reused, err := e.ensureVolume(ctx, "data", nil)
	if err != nil {
		t.Fatal(err)
	}
	if reused.PVCName != e.volumePVCName("data") {
		t.Fatalf("ensureVolume returned stale PVC name %q", reused.PVCName)
	}
	persisted, err := e.getRecord(ctx, "volume", "data")
	if err != nil {
		t.Fatal(err)
	}
	var stored VolumeRecord
	if err := json.Unmarshal([]byte(persisted.Data["record"]), &stored); err != nil {
		t.Fatal(err)
	}
	if stored.PVCName != e.volumePVCName("data") {
		t.Fatalf("normalized PVC name was not persisted: %q", stored.PVCName)
	}
}
