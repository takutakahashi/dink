package engine

import (
	"context"
	"testing"
)

func TestDNSZoneIncludesPeersSharingAnyNetworkWithScopedAliases(t *testing.T) {
	engine, _, dns := newTestEngine(t, nil)
	frontend := engine.testContainer(t, "container-frontend", "frontend", []networkAttachment{
		{Name: "frontnet", ID: "net-a", Aliases: []string{"fe-a"}},
		{Name: "backnet", ID: "net-b", Aliases: []string{"fe-b"}},
	}, "10.1.0.2")
	frontend.Config.Hostname = "frontend-host"
	record, _, err := engine.findContainer(context.Background(), frontend.Name)
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.updateRecord(context.Background(), record, frontend); err != nil {
		t.Fatal(err)
	}
	backend := engine.testContainer(t, "container-backend", "backend", []networkAttachment{
		{Name: "backnet", ID: "net-b", Aliases: []string{"api-b"}},
	}, "10.1.0.3")
	engine.testContainer(t, "container-unrelated", "unrelated", []networkAttachment{
		{Name: "othernet", ID: "net-c", Aliases: []string{"api-c"}},
	}, "10.1.0.4")

	zone := engine.dnsZone(backend.Networks)
	if err := engine.syncDNSZone(context.Background(), zone); err != nil {
		t.Fatal(err)
	}
	entries := dns.entries(zone)
	if names := entryNames(entries, "10.1.0.2"); names == nil {
		t.Fatalf("frontend sharing net-b is missing from the backend zone: %#v", entries)
	} else {
		for _, expected := range []string{"frontend", "frontend-host", "fe-b"} {
			if !contains(names, expected) {
				t.Errorf("frontend names %v do not include %q", names, expected)
			}
		}
		if contains(names, "fe-a") {
			t.Errorf("frontend alias from an unshared network leaked into backend zone: %v", names)
		}
	}
	if names := entryNames(entries, "10.1.0.3"); !contains(names, "backend") || !contains(names, "api-b") {
		t.Errorf("backend target names are wrong: %v", names)
	}
	if entryNames(entries, "10.1.0.4") != nil {
		t.Errorf("container on an unrelated network leaked into backend zone: %#v", entries)
	}
}

func TestDNSResyncCoversEveryIntersectingZoneOnIPChange(t *testing.T) {
	engine, _, dns := newTestEngine(t, nil)
	frontend := engine.testContainer(t, "container-frontend", "frontend", []networkAttachment{
		{Name: "frontnet", ID: "net-a", Aliases: []string{"fe-a"}},
		{Name: "backnet", ID: "net-b", Aliases: []string{"fe-b"}},
	}, "10.1.0.2")
	engine.testContainer(t, "container-backend", "backend", []networkAttachment{
		{Name: "backnet", ID: "net-b", Aliases: []string{"api-b"}},
	}, "10.1.0.3")
	engine.testContainer(t, "container-sidecar", "sidecar", []networkAttachment{
		{Name: "frontnet", ID: "net-a", Aliases: []string{"side-a"}},
	}, "10.1.0.4")

	engine.testSetPodIP(t, frontend.ID, "10.1.0.9")
	if err := engine.syncDNSForContainer(context.Background(), frontend); err != nil {
		t.Fatal(err)
	}
	wanted := map[string]bool{}
	for _, networks := range [][]networkAttachment{frontend.Networks, frontend.Networks[:1], frontend.Networks[1:]} {
		wanted[engine.dnsZone(networks).ID] = true
	}
	seen := map[string]bool{}
	for _, call := range dns.calls {
		seen[call] = true
	}
	for zone := range wanted {
		if !seen[zone] {
			t.Errorf("zone %s was not resynchronized after frontend IP change; calls=%v", zone, dns.calls)
		}
	}
	for zone := range wanted {
		if names := entryNames(dns.synced[zone], "10.1.0.9"); names == nil {
			t.Errorf("zone %s still lacks the updated frontend IP: %#v", zone, dns.synced[zone])
		}
		if entryNames(dns.synced[zone], "10.1.0.2") != nil {
			t.Errorf("zone %s retained the stale frontend IP", zone)
		}
	}
}

func TestDNSZoneIncludesEveryScaledReplicaUnderTheServiceAlias(t *testing.T) {
	engine, _, dns := newTestEngine(t, nil)
	replicas := []ContainerRecord{
		engine.testContainer(t, "container-web-1", "project-web-1", []networkAttachment{{Name: "front", ID: "net-front", Aliases: []string{"web"}}}, "10.2.0.11"),
		engine.testContainer(t, "container-web-2", "project-web-2", []networkAttachment{{Name: "front", ID: "net-front", Aliases: []string{"web"}}}, "10.2.0.12"),
		engine.testContainer(t, "container-web-3", "project-web-3", []networkAttachment{{Name: "front", ID: "net-front", Aliases: []string{"web"}}}, "10.2.0.13"),
	}
	engine.testContainer(t, "container-client", "project-client", []networkAttachment{{Name: "front", ID: "net-front"}}, "10.2.0.20")
	zone := engine.dnsZone(replicas[0].Networks)
	if err := engine.syncDNSZone(context.Background(), zone); err != nil {
		t.Fatal(err)
	}
	entries := dns.entries(zone)
	for _, replicaIp := range []string{"10.2.0.11", "10.2.0.12", "10.2.0.13"} {
		names := entryNames(entries, replicaIp)
		if !contains(names, "web") {
			t.Errorf("replica %s is missing the shared service alias: %#v", replicaIp, entries)
		}
	}
	if names := entryNames(entries, "10.2.0.20"); contains(names, "web") {
		t.Errorf("client unexpectedly has the web alias: %v", names)
	}
}
