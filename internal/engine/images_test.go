package engine

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

type fakeImageBackend struct {
	record ImageRecord
	loaded []ImageRecord
	body   []byte
	pulled *[]string
}

func (f fakeImageBackend) Pull(_ context.Context, reference string, _ *RegistryAuth, _ Platform) (ImageRecord, error) {
	if f.pulled != nil {
		*f.pulled = append(*f.pulled, reference)
	}
	return f.record, nil
}

func TestPullImageJoinsDigestTagWithAt(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	var pulled []string
	engine.images = fakeImageBackend{
		record: ImageRecord{ID: "sha256:" + strings.Repeat("a", 64), Ref: "docker.io/library/busybox:1.37"},
		pulled: &pulled,
	}
	digest := "sha256:" + strings.Repeat("b", 64)
	cases := []struct {
		name      string
		fromImage string
		tag       string
		want      string
	}{
		{"named tag", "busybox", "1.37", "busybox:1.37"},
		{"named digest", "registry.test/dink/repo", digest, "registry.test/dink/repo@" + digest},
		{"registry port with digest", "registry.test:5000/dink/nested/repo", digest, "registry.test:5000/dink/nested/repo@" + digest},
		{"embedded digest", "registry.test/dink/repo@" + digest, "", "registry.test/dink/repo@" + digest},
		{"no tag", "busybox", "", "busybox"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			target := "/images/create?fromImage=" + url.QueryEscape(tc.fromImage)
			if tc.tag != "" {
				target += "&tag=" + url.QueryEscape(tc.tag)
			}
			request := httptest.NewRequest("POST", target, strings.NewReader(""))
			response := httptest.NewRecorder()
			if err := engine.pullImage(response, request); err != nil {
				t.Fatalf("pull failed: %v", err)
			}
			if len(pulled) == 0 {
				t.Fatal("backend Pull was not called")
			}
			got := pulled[len(pulled)-1]
			if got != tc.want {
				t.Fatalf("pull reference = %q, want %q", got, tc.want)
			}
		})
	}
}

func (f fakeImageBackend) Load(_ context.Context, archive io.Reader) ([]ImageRecord, error) {
	if f.loaded != nil {
		body, err := io.ReadAll(archive)
		if err != nil {
			return nil, err
		}
		f.body = body
		return f.loaded, nil
	}
	return []ImageRecord{f.record}, nil
}

func TestShortNamePullThenCreateUsesCanonicalReference(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	engine.images = fakeImageBackend{record: ImageRecord{
		ID:          "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
		Ref:         "index.docker.io/library/busybox:1.37",
		RepoTags:    []string{"index.docker.io/library/busybox:1.37"},
		RepoDigests: []string{"index.docker.io/library/busybox@sha256:abcdef"},
		DigestRef:   "index.docker.io/library/busybox@sha256:abcdef",
	}}
	pull := httptest.NewRequest("POST", "/images/create?fromImage=busybox&tag=1.37", strings.NewReader(""))
	pullResponse := httptest.NewRecorder()
	if err := engine.pullImage(pullResponse, pull); err != nil {
		t.Fatalf("pull with short name failed: %v", err)
	}
	body, _ := json.Marshal(ContainerConfig{Image: "busybox:1.37", Cmd: []string{"true"}})
	create := httptest.NewRequest("POST", "/containers/create?name=short-name", strings.NewReader(string(body)))
	createResponse := httptest.NewRecorder()
	if err := engine.createContainer(createResponse, create); err != nil {
		t.Fatalf("create after short-name pull failed: %v", err)
	}
	if createResponse.Code != 201 {
		t.Fatalf("create returned %d: %s", createResponse.Code, createResponse.Body.String())
	}
	for _, reference := range []string{"busybox:1.37", "docker.io/library/busybox:1.37", "index.docker.io/library/busybox:1.37", "index.docker.io/library/busybox@sha256:abcdef"} {
		if _, err := engine.findImage(context.Background(), reference); err != nil {
			t.Errorf("findImage(%q) failed: %v", reference, err)
		}
	}
}

func TestCanonicalImageReference(t *testing.T) {
	cases := map[string]string{
		"busybox":                                    "docker.io/library/busybox:latest",
		"busybox:1.37":                               "docker.io/library/busybox:1.37",
		"index.docker.io/library/busybox:1.37":       "docker.io/library/busybox:1.37",
		"docker.io/library/busybox:1.37":             "docker.io/library/busybox:1.37",
		"registry-1.docker.io/library/busybox:1.37":  "docker.io/library/busybox:1.37",
		"index.docker.io/library/busybox@sha256:abc": "docker.io/library/busybox:latest@sha256:abc",
		"localhost:5000/team/app:1":                  "localhost:5000/team/app:1",
	}
	for input, expected := range cases {
		if actual := canonicalImageReference(input); actual != expected {
			t.Errorf("canonicalImageReference(%q) = %q, want %q", input, actual, expected)
		}
	}
}

func TestImageInspectConfigFlattensOCIEnvelope(t *testing.T) {
	raw := json.RawMessage(`{"created":"2024-01-02T03:04:05Z","architecture":"amd64","os":"linux","config":{"Env":["PATH=/usr/bin"],"Cmd":["true"],"Entrypoint":["/entry"],"WorkingDir":"/work","Labels":{"a":"b"}}}`)
	cfg := imageInspectConfig(raw)
	if got := cfg["WorkingDir"]; got != "/work" {
		t.Fatalf("WorkingDir = %#v, want /work", got)
	}
	if got, ok := cfg["Cmd"].([]any); !ok || len(got) != 1 || got[0] != "true" {
		t.Fatalf("Cmd = %#v, want [true]", cfg["Cmd"])
	}
	if _, nested := cfg["config"]; nested {
		t.Fatal("inspect config still contains the OCI envelope")
	}
	if _, ok := cfg["Hostname"]; !ok {
		t.Fatal("inspect config is missing Docker default fields")
	}
}

func TestInspectImageCreatedIsRFC3339AndConfigIsFlat(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	record := ImageRecord{
		ID: "sha256:abc", Ref: "docker.io/library/app:latest", RepoTags: []string{"docker.io/library/app:latest"},
		Config: json.RawMessage(`{"config":{"Cmd":["run"]}}`), Created: time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC),
	}
	if _, err := engine.store(context.Background(), "image", record.ID, record); err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest("GET", "/images/app:latest/json", nil)
	request.SetPathValue("name", "app:latest")
	response := httptest.NewRecorder()
	if err := engine.inspectImage(response, request); err != nil {
		t.Fatal(err)
	}
	var body struct {
		Created string          `json:"Created"`
		Config  json.RawMessage `json:"Config"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.Created != "2024-01-02T03:04:05Z" {
		t.Fatalf("Created = %q, want RFC3339 timestamp", body.Created)
	}
	var cfg map[string]any
	if err := json.Unmarshal(body.Config, &cfg); err != nil {
		t.Fatal(err)
	}
	if _, ok := cfg["Cmd"]; !ok {
		t.Fatalf("Config does not expose Cmd at the top level: %s", body.Config)
	}
}

func TestInspectImageRootFSLayersUsesConfigDiffIDs(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	record := ImageRecord{
		ID: "sha256:abc", Ref: "docker.io/library/app:latest", RepoTags: []string{"docker.io/library/app:latest"},
		Config: json.RawMessage(`{"rootfs":{"type":"layers","diff_ids":["sha256:diff-one","sha256:diff-two"]},"config":{"Cmd":["run"]}}`),
	}
	if _, err := engine.store(context.Background(), "image", record.ID, record); err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest("GET", "/images/app:latest/json", nil)
	request.SetPathValue("name", "app:latest")
	response := httptest.NewRecorder()
	if err := engine.inspectImage(response, request); err != nil {
		t.Fatal(err)
	}
	var body struct {
		RootFS struct {
			Type   string   `json:"Type"`
			Layers []string `json:"Layers"`
		} `json:"RootFS"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.RootFS.Type != "layers" || len(body.RootFS.Layers) != 2 || body.RootFS.Layers[0] != "sha256:diff-one" || body.RootFS.Layers[1] != "sha256:diff-two" {
		t.Fatalf("RootFS = %#v, want the two config diff IDs", body.RootFS)
	}
}

func TestImageHistoryIsNewestFirstWithLayerSizes(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	record := ImageRecord{
		ID: "sha256:abc", Ref: "docker.io/library/app:latest", RepoTags: []string{"docker.io/library/app:latest"},
		LayerSizes: []int64{1024, 2048},
		Config: json.RawMessage(`{
			"created":"2024-01-01T00:00:00Z",
			"rootfs":{"type":"layers","diff_ids":["sha256:one","sha256:two"]},
			"history":[
				{"created":"2024-01-01T00:00:01Z","created_by":"ADD file /a","comment":"first-layer"},
				{"created":"2024-01-01T00:00:02Z","created_by":"ENV A=B","empty_layer":true},
				{"created":"2024-01-01T00:00:03Z","created_by":"CMD [\"run\"]"}
			]
		}`),
	}
	if _, err := engine.store(context.Background(), "image", record.ID, record); err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest("GET", "/images/app:latest/history", nil)
	request.SetPathValue("name", "app:latest")
	response := httptest.NewRecorder()
	if err := engine.imageHistory(response, request); err != nil {
		t.Fatal(err)
	}
	var items []struct {
		ID        string   `json:"Id"`
		Created   int64    `json:"Created"`
		CreatedBy string   `json:"CreatedBy"`
		Comment   string   `json:"Comment"`
		Tags      []string `json:"Tags"`
		Size      int64    `json:"Size"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &items); err != nil {
		t.Fatal(err)
	}
	if len(items) != 3 {
		t.Fatalf("history has %d items, want 3", len(items))
	}
	if items[0].ID != "sha256:abc" || len(items[0].Tags) != 1 || items[0].Tags[0] != "docker.io/library/app:latest" {
		t.Fatalf("newest history item = %#v, want image ID and tags", items[0])
	}
	if items[0].CreatedBy != "CMD [\"run\"]" || items[0].Size != 2048 {
		t.Fatalf("newest history item = %#v, want final layer size", items[0])
	}
	if items[1].ID != "<missing>" || items[1].CreatedBy != "ENV A=B" || items[1].Size != 0 || len(items[1].Tags) != 0 {
		t.Fatalf("empty-layer history item = %#v, want no size and no tags", items[1])
	}
	if items[2].ID != "<missing>" || items[2].CreatedBy != "ADD file /a" || items[2].Comment != "first-layer" || items[2].Size != 1024 {
		t.Fatalf("oldest history item = %#v, want first layer size", items[2])
	}
	if items[0].Created != 1704067203 || items[2].Created != 1704067201 {
		t.Fatalf("history timestamps = %d..%d, want Unix seconds", items[2].Created, items[0].Created)
	}
}

func TestImageRoutesMatchNestedAndEscapedReferences(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	engine.routes()
	records := []ImageRecord{
		{
			ID:       "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			Ref:      "index.docker.io/library/busybox:1.37",
			RepoTags: []string{"index.docker.io/library/busybox:1.37"},
		},
		{
			ID:       "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
			Ref:      "127.0.0.1:5000/repo/name:latest",
			RepoTags: []string{"127.0.0.1:5000/repo/name:latest"},
		},
	}
	for _, record := range records {
		if _, err := engine.store(context.Background(), "image", engine.imageStorageKey(record), record); err != nil {
			t.Fatal(err)
		}
	}
	cases := []struct {
		path string
		id   string
	}{
		{"/v1.53/images/docker.io/library/busybox:1.37/json", records[0].ID},
		{"/v1.53/images/index.docker.io%2Flibrary%2Fbusybox:1.37/json", records[0].ID},
		{"/v1.53/images/127.0.0.1:5000/repo/name/json", records[1].ID},
		{"/v1.53/images/127.0.0.1:5000/repo/name:latest/json", records[1].ID},
		{"/images/docker.io/library/busybox:1.37/json", records[0].ID},
	}
	for _, testCase := range cases {
		request := httptest.NewRequest(http.MethodGet, testCase.path, nil)
		response := httptest.NewRecorder()
		engine.ServeHTTP(response, request)
		if response.Code != http.StatusOK {
			t.Fatalf("%s returned %d: %s", testCase.path, response.Code, response.Body.String())
		}
		var body struct {
			ID string `json:"Id"`
		}
		if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
			t.Fatalf("%s returned invalid JSON: %v", testCase.path, err)
		}
		if body.ID != testCase.id {
			t.Fatalf("%s inspected %q, want %q", testCase.path, body.ID, testCase.id)
		}
	}

	for _, path := range []string{
		"/v1.53/images/docker.io/library/busybox:1.37/unsupported",
		"/v1.53/images/127.0.0.1:5000/repo/name/unsupported",
	} {
		response := httptest.NewRecorder()
		engine.ServeHTTP(response, httptest.NewRequest(http.MethodGet, path, nil))
		if response.Code != http.StatusNotFound {
			t.Fatalf("%s returned %d, want 404: %s", path, response.Code, response.Body.String())
		}
	}
}

func TestDeleteImageRemovesOnlyRequestedTag(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	engine.routes()
	image := ImageRecord{
		ID:       "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
		Ref:      "index.docker.io/library/busybox:1.37",
		RepoTags: []string{"index.docker.io/library/busybox:1.37"},
	}
	if err := engine.upsertImage(context.Background(), image); err != nil {
		t.Fatal(err)
	}

	tagRequest := httptest.NewRequest(http.MethodPost, "/images/busybox:1.37/tag?repo=alias&tag=local", nil)
	tagResponse := httptest.NewRecorder()
	engine.ServeHTTP(tagResponse, tagRequest)
	if tagResponse.Code != http.StatusCreated {
		t.Fatalf("tag returned %d: %s", tagResponse.Code, tagResponse.Body.String())
	}
	if _, err := engine.findImage(context.Background(), "alias:local"); err != nil {
		t.Fatalf("tagged alias is not inspectable: %v", err)
	}

	removeResponse := httptest.NewRecorder()
	engine.ServeHTTP(removeResponse, httptest.NewRequest(http.MethodDelete, "/images/alias:local", nil))
	if removeResponse.Code != http.StatusOK {
		t.Fatalf("alias removal returned %d: %s", removeResponse.Code, removeResponse.Body.String())
	}
	if !strings.Contains(removeResponse.Body.String(), "Untagged") || strings.Contains(removeResponse.Body.String(), "Deleted") {
		t.Fatalf("alias removal should only untag: %s", removeResponse.Body.String())
	}
	if _, err := engine.findImage(context.Background(), "alias:local"); statusOf(err) != 404 {
		t.Fatalf("removed alias still resolves: err=%v", err)
	}
	for _, reference := range []string{"busybox:1.37", "docker.io/library/busybox:1.37", image.ID} {
		found, err := engine.findImage(context.Background(), reference)
		if err != nil {
			t.Fatalf("original reference %q was lost: %v", reference, err)
		}
		if found.ID != image.ID {
			t.Fatalf("original reference %q resolved to %q", reference, found.ID)
		}
	}
	records, err := engine.records(context.Background(), "image")
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 1 {
		t.Fatalf("tag removal changed image record count to %d", len(records))
	}

	lastResponse := httptest.NewRecorder()
	engine.ServeHTTP(lastResponse, httptest.NewRequest(http.MethodDelete, "/images/busybox:1.37", nil))
	if lastResponse.Code != http.StatusOK {
		t.Fatalf("last-tag removal returned %d: %s", lastResponse.Code, lastResponse.Body.String())
	}
	if !strings.Contains(lastResponse.Body.String(), "Deleted") {
		t.Fatalf("last-tag removal did not report Deleted: %s", lastResponse.Body.String())
	}
	if _, err := engine.findImage(context.Background(), image.ID); statusOf(err) != 404 {
		t.Fatalf("image record survived last-tag removal: err=%v", err)
	}
}

func TestDeleteImageByIDRequiresForceWithMultipleTags(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	engine.routes()
	image := ImageRecord{
		ID:       "sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd",
		Ref:      "docker.io/library/app:one",
		RepoTags: []string{"docker.io/library/app:one", "docker.io/library/app:two"},
	}
	if err := engine.upsertImage(context.Background(), image); err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodDelete, "/images/"+image.ID, nil)
	response := httptest.NewRecorder()
	engine.ServeHTTP(response, request)
	if response.Code != http.StatusConflict {
		t.Fatalf("ID removal with two tags returned %d, want 409: %s", response.Code, response.Body.String())
	}
	if _, err := engine.findImage(context.Background(), image.ID); err != nil {
		t.Fatalf("conflicted removal deleted the image: %v", err)
	}

	forceResponse := httptest.NewRecorder()
	engine.ServeHTTP(forceResponse, httptest.NewRequest(http.MethodDelete, "/images/"+image.ID+"?force=true", nil))
	if forceResponse.Code != http.StatusOK {
		t.Fatalf("forced ID removal returned %d: %s", forceResponse.Code, forceResponse.Body.String())
	}
	if !strings.Contains(forceResponse.Body.String(), "Deleted") {
		t.Fatalf("forced ID removal did not report Deleted: %s", forceResponse.Body.String())
	}
}
