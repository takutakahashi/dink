package engine

import (
	"context"
	"testing"
)

func TestInspectBindMountsReflectReadOnlyMode(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	container := ContainerRecord{
		ID:   "container-inspect-binds",
		Name: "inspect-binds",
		Config: ContainerConfig{HostConfig: HostConfig{
			Binds: []string{
				"/srv/read-only:/bind-ro:ro",
				"/srv/read-write:/bind-rw:rw",
			},
			Mounts: []Mount{
				{Type: "bind", Source: "/srv/mount-read-only", Target: "/mount-ro", ReadOnly: true},
				{Type: "bind", Source: "/srv/mount-read-write", Target: "/mount-rw", ReadOnly: false},
			},
		}},
	}

	view, err := engine.inspectContainer(context.Background(), container)
	if err != nil {
		t.Fatal(err)
	}
	mounts, ok := view["Mounts"].([]object)
	if !ok || len(mounts) != 4 {
		t.Fatalf("unexpected inspect mounts: %#v", view["Mounts"])
	}
	want := map[string]struct {
		mode string
		rw   bool
	}{
		"/bind-ro":  {mode: "ro", rw: false},
		"/bind-rw":  {mode: "rw", rw: true},
		"/mount-ro": {mode: "ro", rw: false},
		"/mount-rw": {mode: "rw", rw: true},
	}
	for _, mount := range mounts {
		destination, _ := mount["Destination"].(string)
		expected, found := want[destination]
		if !found {
			t.Fatalf("unexpected mount destination %q: %#v", destination, mount)
		}
		if mount["Mode"] != expected.mode || mount["RW"] != expected.rw {
			t.Fatalf("inspect mount %q = Mode %#v RW %#v, want Mode %q RW %t", destination, mount["Mode"], mount["RW"], expected.mode, expected.rw)
		}
	}
}
