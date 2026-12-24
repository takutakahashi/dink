package engine

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"
)

func storeListContainer(t *testing.T, engine *Engine, c ContainerRecord) {
	t.Helper()
	if _, err := engine.store(context.Background(), "container", c.Name, c); err != nil {
		t.Fatal(err)
	}
}

func listContainersRequest(t *testing.T, engine *Engine, query string) []map[string]any {
	t.Helper()
	response := httptest.NewRecorder()
	engine.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/containers/json"+query, nil))
	if response.Code != http.StatusOK {
		t.Fatalf("list status = %d, body = %s", response.Code, response.Body.String())
	}
	var entries []map[string]any
	if err := json.Unmarshal(response.Body.Bytes(), &entries); err != nil {
		t.Fatal(err)
	}
	return entries
}

func listFilter(values string) string {
	return "&filters=" + url.QueryEscape(values)
}

func entryContainerNames(entries []map[string]any) []string {
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		raw, _ := entry["Names"].([]any)
		if len(raw) == 0 {
			continue
		}
		names = append(names, raw[0].(string))
	}
	return names
}

func TestListContainersOrdersNewestFirstAndHonorsBounds(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	engine.routes()
	base := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	first := ContainerRecord{ID: "cccccccccccccccc", Name: "first", Created: base, Config: ContainerConfig{Image: "busybox:1.37"}}
	second := ContainerRecord{ID: "bbbbbbbbbbbbbbbb", Name: "second", Created: base.Add(time.Second), Config: ContainerConfig{Image: "busybox:1.37"}}
	third := ContainerRecord{ID: "aaaaaaaaaaaaaaaa", Name: "third", Created: base.Add(2 * time.Second), Config: ContainerConfig{Image: "busybox:1.37"}}
	for _, container := range []ContainerRecord{first, second, third} {
		storeListContainer(t, engine, container)
	}

	all := entryContainerNames(listContainersRequest(t, engine, "?all=1"))
	want := []string{"/third", "/second", "/first"}
	if len(all) != len(want) {
		t.Fatalf("all names = %v, want %v", all, want)
	}
	for i := range want {
		if all[i] != want[i] {
			t.Fatalf("all names = %v, want newest-first %v", all, want)
		}
	}

	last := entryContainerNames(listContainersRequest(t, engine, "?limit=2"))
	if len(last) != 2 || last[0] != "/third" || last[1] != "/second" {
		t.Fatalf("limit=2 names = %v, want [/third /second] including stopped containers", last)
	}

	since := entryContainerNames(listContainersRequest(t, engine, "?all=1"+listFilter(`{"since":["second"]}`)))
	if len(since) != 1 || since[0] != "/third" {
		t.Fatalf("since=second names = %v, want [/third]", since)
	}
	before := entryContainerNames(listContainersRequest(t, engine, "?all=1"+listFilter(`{"before":["second"]}`)))
	if len(before) != 1 || before[0] != "/first" {
		t.Fatalf("before=second names = %v, want [/first]", before)
	}
	byPrefix := entryContainerNames(listContainersRequest(t, engine, "?all=1"+listFilter(`{"since":["bbbb"]}`)))
	if len(byPrefix) != 1 || byPrefix[0] != "/third" {
		t.Fatalf("since by ID prefix names = %v, want [/third]", byPrefix)
	}

	status := entryContainerNames(listContainersRequest(t, engine, "?all=1"+listFilter(`{"status":["created"]}`)))
	if len(status) != 3 {
		t.Fatalf("status=created names = %v, want all three without all=1", status)
	}

	response := httptest.NewRecorder()
	engine.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/containers/json?all=1"+listFilter(`{"bogus":["x"]}`), nil))
	if response.Code != http.StatusBadRequest {
		t.Fatalf("bogus filter status = %d, want 400", response.Code)
	}
}

func TestListContainersFiltersExitHealthPortsAndNames(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	engine.routes()
	exited := ContainerRecord{
		ID: "aaaaaaaaaaaaaaaa", Name: "crashed", Created: time.Now().UTC(),
		Config:  ContainerConfig{Image: "busybox:1.37", ExposedPorts: map[string]object{"8080/tcp": {}}},
		Stopped: &ContainerState{Status: "exited", ExitCode: 23, StartedAt: "2026-01-02T03:04:05Z", FinishedAt: "2026-01-02T03:04:06Z"},
	}
	published := ContainerRecord{
		ID: "bbbbbbbbbbbbbbbb", Name: "web", Created: time.Now().UTC().Add(-time.Second),
		Config:         ContainerConfig{Image: "busybox:1.37", Labels: map[string]string{"tier": "front"}},
		PublishedPorts: map[string][]PortBinding{"8080/tcp": {{HostIP: "0.0.0.0", HostPort: "32080"}}},
	}
	for _, container := range []ContainerRecord{exited, published} {
		storeListContainer(t, engine, container)
	}

	exitedEntries := listContainersRequest(t, engine, "?all=1"+listFilter(`{"exited":["23"]}`))
	if names := entryContainerNames(exitedEntries); len(names) != 1 || names[0] != "/crashed" {
		t.Fatalf("exited=23 names = %v, want [/crashed]", names)
	}
	if entries := listContainersRequest(t, engine, "?all=1"+listFilter(`{"exited":["0"]}`)); len(entries) != 0 {
		t.Fatalf("exited=0 returned %d entries, want 0", len(entries))
	}
	if names := entryContainerNames(listContainersRequest(t, engine, "?all=1"+listFilter(`{"health":["none"]}`))); len(names) != 2 {
		t.Fatalf("health=none names = %v, want both containers", names)
	}

	publishedEntries := listContainersRequest(t, engine, "?all=1"+listFilter(`{"publish":["32080"]}`))
	if names := entryContainerNames(publishedEntries); len(names) != 1 || names[0] != "/web" {
		t.Fatalf("publish=32080 names = %v, want [/web]", names)
	}
	exposeEntries := listContainersRequest(t, engine, "?all=1"+listFilter(`{"expose":["8080/tcp"]}`))
	if names := entryContainerNames(exposeEntries); len(names) != 1 || names[0] != "/crashed" {
		t.Fatalf("expose=8080/tcp names = %v, want [/crashed]", names)
	}

	nameEntries := listContainersRequest(t, engine, "?all=1"+listFilter(`{"name":["^/web$"]}`))
	if names := entryContainerNames(nameEntries); len(names) != 1 || names[0] != "/web" {
		t.Fatalf("name regular expression names = %v, want [/web]", names)
	}

	if got := listContainersRequest(t, engine, "?all=1"+listFilter(`{"is-task":["true"]}`)); len(got) != 0 {
		t.Fatalf("is-task=true returned %d entries, want 0", len(got))
	}
	if got := listContainersRequest(t, engine, "?all=1"+listFilter(`{"is-task":["false"]}`)); len(got) != 2 {
		t.Fatalf("is-task=false returned %d entries, want 2", len(got))
	}
}

func TestListContainersFiltersAncestorNetworkAndVolume(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	engine.routes()
	image := ImageRecord{ID: "sha256:1111111111111111111111111111111111111111111111111111111111111111", Ref: "busybox:1.37"}
	if _, err := engine.store(context.Background(), "image", "busybox-1-37", image); err != nil {
		t.Fatal(err)
	}
	container := ContainerRecord{
		ID: "aaaaaaaaaaaaaaaa", Name: "attached", Created: time.Now().UTC(),
		ImageID: image.ID,
		Config: ContainerConfig{
			Image: "busybox:1.37",
			HostConfig: HostConfig{
				Mounts: []Mount{{Source: "data", Target: "/data"}},
			},
		},
		Networks: []networkAttachment{{Name: "front", ID: "network000000001"}},
	}
	storeListContainer(t, engine, container)

	if names := entryContainerNames(listContainersRequest(t, engine, "?all=1"+listFilter(`{"ancestor":["busybox:1.37"]}`))); len(names) != 1 {
		t.Fatalf("ancestor names = %v, want the attached container", names)
	}
	if got := listContainersRequest(t, engine, "?all=1"+listFilter(`{"ancestor":["busybox:1.36"]}`)); len(got) != 0 {
		t.Fatalf("unknown ancestor returned %d entries, want 0", len(got))
	}
	if names := entryContainerNames(listContainersRequest(t, engine, "?all=1"+listFilter(`{"network":["front"]}`))); len(names) != 1 {
		t.Fatalf("network names = %v, want the attached container", names)
	}
	if names := entryContainerNames(listContainersRequest(t, engine, "?all=1"+listFilter(`{"volume":["/data"]}`))); len(names) != 1 {
		t.Fatalf("volume names = %v, want the attached container", names)
	}
	if got := listContainersRequest(t, engine, "?all=1"+listFilter(`{"volume":["other"]}`)); len(got) != 0 {
		t.Fatalf("unknown volume returned %d entries, want 0", len(got))
	}
}

func TestListContainersReportsNotFoundForMissingSinceReference(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	engine.routes()
	storeListContainer(t, engine, ContainerRecord{ID: "aaaaaaaaaaaaaaaa", Name: "only", Created: time.Now().UTC(), Config: ContainerConfig{Image: "busybox:1.37"}})
	response := httptest.NewRecorder()
	engine.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/containers/json?all=1"+listFilter(`{"since":["missing"]}`), nil))
	if response.Code != http.StatusNotFound {
		t.Fatalf("missing since status = %d, want 404 (body %s)", response.Code, response.Body.String())
	}
}
