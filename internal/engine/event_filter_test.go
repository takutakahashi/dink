package engine

import (
	"testing"
)

func testEvent(kind, action, id string, attributes map[string]string) Event {
	return Event{Type: kind, Action: action, ID: id, Scope: "local", Actor: EventActor{ID: id, Attributes: attributes}}
}

func TestMatchEventFilters(t *testing.T) {
	container := testEvent("container", "start", "abcdef0123456789", map[string]string{
		"name": "web", "image": "index.docker.io/library/busybox:1.37",
		"com.docker.compose.project": "demo", "com.docker.compose.service": "web",
	})
	image := testEvent("image", "pull", "sha256:"+"a", map[string]string{"name": "index.docker.io/library/busybox:1.37"})
	volume := testEvent("volume", "create", "data", map[string]string{"name": "data", "driver": "kubernetes"})
	network := testEvent("network", "connect", "0123456789abcdef", map[string]string{"name": "demo_default"})
	execCreate := testEvent("container", "exec_create: sh -c true", "abcdef0123456789", map[string]string{
		"name": "web", "image": "index.docker.io/library/busybox:1.37", "execID": "exec-1",
	})
	execStart := testEvent("container", "exec_start: sh -c true", "abcdef0123456789", map[string]string{
		"name": "web", "execID": "exec-1",
	})
	execDie := testEvent("container", "exec_die", "abcdef0123456789", map[string]string{
		"name": "web", "execID": "exec-1", "exitCode": "0",
	})

	cases := []struct {
		name    string
		event   Event
		filters filterSet
		want    bool
	}{
		{"no filters", container, filterSet{}, true},
		{"unknown key ignored", container, filterSet{"bogus": {"x"}}, true},
		{"type exact", container, filterSet{"type": {"container"}}, true},
		{"type mismatch", container, filterSet{"type": {"image"}}, false},
		{"event exact", container, filterSet{"event": {"start"}}, true},
		{"event mismatch", container, filterSet{"event": {"stop"}}, false},
		{"fuzzy exec_create prefix", execCreate, filterSet{"event": {"exec_create"}}, true},
		{"fuzzy exec_start prefix", execStart, filterSet{"event": {"exec_start"}}, true},
		{"exact start does not match exec_start", execStart, filterSet{"event": {"start"}}, false},
		{"exact exec_die", execDie, filterSet{"event": {"exec_die"}}, true},
		{"scope local", container, filterSet{"scope": {"local"}}, true},
		{"scope swarm", container, filterSet{"scope": {"swarm"}}, false},
		{"container by id prefix", container, filterSet{"container": {"abcdef"}}, true},
		{"container by name prefix", container, filterSet{"container": {"we"}}, true},
		{"container mismatch", container, filterSet{"container": {"db"}}, false},
		{"volume by name", volume, filterSet{"volume": {"data"}}, true},
		{"volume mismatch", volume, filterSet{"volume": {"other"}}, false},
		{"network by id prefix", network, filterSet{"network": {"0123"}}, true},
		{"network mismatch", network, filterSet{"network": {"other"}}, false},
		{"image by full reference", container, filterSet{"image": {"index.docker.io/library/busybox:1.37"}}, true},
		{"image by familiar name", container, filterSet{"image": {"busybox"}}, true},
		{"image event name attribute", image, filterSet{"image": {"docker.io/library/busybox:1.37"}}, false},
		{"image event familiar name", image, filterSet{"image": {"busybox"}}, true},
		{"image mismatch", container, filterSet{"image": {"nginx"}}, false},
		{"label key", container, filterSet{"label": {"com.docker.compose.project"}}, true},
		{"label key value", container, filterSet{"label": {"com.docker.compose.service=web"}}, true},
		{"label value mismatch", container, filterSet{"label": {"com.docker.compose.service=db"}}, false},
		{"label missing", container, filterSet{"label": {"missing=1"}}, false},
		{"labels are anded", container, filterSet{"label": {"com.docker.compose.project=demo", "com.docker.compose.service=web"}}, true},
		{"one of several labels missing", container, filterSet{"label": {"com.docker.compose.project=demo", "missing=1"}}, false},
		{"combined filters", container, filterSet{"type": {"container"}, "event": {"start"}, "label": {"com.docker.compose.project=demo"}}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := matchEvent(tc.event, tc.filters); got != tc.want {
				t.Fatalf("matchEvent(%s, %#v) = %v, want %v", tc.event.Type, tc.filters, got, tc.want)
			}
		})
	}
}

func TestEmitContainerIncludesLabels(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	subscriber := engine.subscribeEvents()
	defer engine.unsubscribeEvents(subscriber)
	engine.emitContainer("start", ContainerRecord{
		ID: "container-1", Name: "web",
		Config: ContainerConfig{
			Image:  "busybox:1.37",
			Labels: map[string]string{"com.docker.compose.project": "demo", "name": "label-wins"},
		},
	}, map[string]string{"custom": "value"})

	event := <-subscriber
	if event.Type != "container" || event.Action != "start" || event.Actor.ID != "container-1" {
		t.Fatalf("event = %#v", event)
	}
	if event.Actor.Attributes["image"] != "busybox:1.37" || event.Actor.Attributes["name"] != "web" {
		t.Fatalf("event attributes = %#v", event.Actor.Attributes)
	}
	if event.Actor.Attributes["com.docker.compose.project"] != "demo" || event.Actor.Attributes["custom"] != "value" {
		t.Fatalf("labels or extras missing from event attributes: %#v", event.Actor.Attributes)
	}
}

func TestStripImageTag(t *testing.T) {
	cases := map[string]string{
		"index.docker.io/library/busybox:1.37": "busybox",
		"docker.io/library/busybox:1.37":       "busybox",
		"busybox:1.37":                         "busybox",
		"example.test/dink/app:1":              "example.test/dink/app",
		"":                                     "",
	}
	for input, want := range cases {
		if got := stripImageTag(input); got != want {
			t.Fatalf("stripImageTag(%q) = %q, want %q", input, got, want)
		}
	}
}
