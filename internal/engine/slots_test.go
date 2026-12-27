package engine

import (
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"testing"
)

func TestReservedSlots(t *testing.T) {
	ctx := t.Context()
	e, client, _ := newTestEngine(t, func(cfg *Config) { cfg.ReservedSlots = 2 })
	a := e.testContainer(t, newID(), "a", nil, "")
	b := e.testContainer(t, newID(), "b", nil, "")
	first, err := e.podName(ctx, a.ID)
	if err != nil || first != SlotName(e.scope, "container", 0) {
		t.Fatalf("first: %s %v", first, err)
	}
	if _, err := e.store(ctx, "container", "c", a); statusOf(err) != 409 {
		t.Fatalf("full: %v", err)
	}
	record, err := e.getRecord(ctx, "container", "a")
	if err != nil {
		t.Fatal(err)
	}
	if err := e.removeRecord(ctx, record); err != nil {
		t.Fatal(err)
	}
	if _, err := e.store(ctx, "container", "b", b); statusOf(err) != 409 {
		t.Fatalf("duplicate after gap: %v", err)
	}
	c := e.testContainer(t, newID(), "c", nil, "")
	if name, err := e.podName(ctx, c.ID); err != nil || name != first {
		t.Fatalf("reuse: %s %v", name, err)
	}
	if _, err := e.podName(ctx, a.ID); statusOf(err) != 404 {
		t.Fatalf("stale id: %v", err)
	}
	if first == SlotName("other", "container", 0) {
		t.Fatal("scope collision")
	}
	for _, action := range client.Actions() {
		if action.GetVerb() == "list" {
			t.Fatal("unexpected list")
		}
	}
	maps := client.CoreV1().ConfigMaps(e.namespace)
	foreign, err := maps.Get(ctx, first, meta.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	foreign.Labels[ownerLabel] = "other"
	if _, err := maps.Update(ctx, foreign, meta.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.records(ctx, "container"); statusOf(err) != 409 {
		t.Fatalf("foreign slot: %v", err)
	}
}

func TestReservedVolumeAndNetwork(t *testing.T) {
	e, _, _ := newTestEngine(t, func(cfg *Config) { cfg.ReservedSlots = 2 })
	ctx := t.Context()
	volume, err := e.ensureVolume(ctx, "data", nil)
	if err != nil || volume.PVCName != SlotName(e.scope, "volume", 0) {
		t.Fatalf("volume: %+v %v", volume, err)
	}
	network := NetworkRecord{ID: newID(), Name: "net"}
	if _, err := e.store(ctx, "network", network.Name, network); err != nil {
		t.Fatal(err)
	}
	if name, err := e.policySlot(ctx, network); err != nil || name != SlotName(e.scope, "network", 0) {
		t.Fatalf("policy: %s %v", name, err)
	}
}
