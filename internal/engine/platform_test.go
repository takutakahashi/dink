package engine

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestParsePlatformQueryForms(t *testing.T) {
	cases := []struct {
		input string
		want  Platform
	}{
		{"", Platform{}},
		{"linux/arm64/v8", Platform{OS: "linux", Architecture: "arm64", Variant: "v8"}},
		{"linux/arm64", Platform{OS: "linux", Architecture: "arm64", Variant: "v8"}},
		{"linux/amd64", Platform{OS: "linux", Architecture: "amd64"}},
		{`{"architecture":"arm64","os":"linux","variant":"v8"}`, Platform{OS: "linux", Architecture: "arm64", Variant: "v8"}},
		{`{"architecture":"amd64","os":"linux"}`, Platform{OS: "linux", Architecture: "amd64"}},
		{"Linux/ARM64/V8", Platform{OS: "linux", Architecture: "arm64", Variant: "v8"}},
	}
	for _, testCase := range cases {
		got, err := parsePlatformQuery(testCase.input)
		if err != nil {
			t.Fatalf("parsePlatformQuery(%q) failed: %v", testCase.input, err)
		}
		if got != testCase.want {
			t.Fatalf("parsePlatformQuery(%q) = %#v, want %#v", testCase.input, got, testCase.want)
		}
	}
	for _, input := range []string{"linux", "/amd64", "linux//v8", `{"os":"linux"}`, `{"architecture":"arm64"}`, "linux/amd64/extra/value", "linux/amd 64"} {
		if _, err := parsePlatformQuery(input); statusOf(err) != 400 {
			t.Fatalf("parsePlatformQuery(%q) did not fail with 400: %v", input, err)
		}
	}
}

func TestFindImageSelectsRequestedPlatform(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	now := time.Now().UTC()
	amd64 := ImageRecord{
		ID:  "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		Ref: "docker.io/library/multi:latest", RepoTags: []string{"docker.io/library/multi:latest"},
		OS: "linux", Architecture: "amd64", Created: now.Add(-time.Hour),
	}
	arm64 := ImageRecord{
		ID:  "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
		Ref: "docker.io/library/multi:latest", RepoTags: []string{"docker.io/library/multi:latest"},
		OS: "linux", Architecture: "arm64", Variant: "v8", Created: now,
	}
	for _, image := range []ImageRecord{amd64, arm64} {
		if err := engine.upsertImage(context.Background(), image); err != nil {
			t.Fatal(err)
		}
	}

	got, err := engine.findImagePlatform(context.Background(), "multi:latest", Platform{OS: "linux", Architecture: "arm64", Variant: "v8"})
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != arm64.ID {
		t.Fatalf("explicit arm64/v8 selected %s, want %s", got.ID, arm64.ID)
	}
	got, err = engine.findImagePlatform(context.Background(), "multi:latest", Platform{OS: "linux", Architecture: "arm64"})
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != arm64.ID {
		t.Fatalf("arm64 without a variant selected %s, want %s", got.ID, arm64.ID)
	}
	got, err = engine.findImagePlatform(context.Background(), arm64.ID, Platform{})
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != arm64.ID {
		t.Fatalf("arm64 ID resolved to %s", got.ID)
	}
	if _, err := engine.findImagePlatform(context.Background(), "multi:latest", Platform{OS: "linux", Architecture: "ppc64le"}); statusOf(err) != 404 {
		t.Fatalf("missing platform did not return 404: %v", err)
	}

	want := runtimePlatform()
	if samePlatform(want, imagePlatform(amd64)) {
		got, err = engine.findImage(context.Background(), "multi:latest")
		if err != nil {
			t.Fatal(err)
		}
		if got.ID != amd64.ID {
			t.Fatalf("default lookup selected %s, want runtime default %s", got.ID, amd64.ID)
		}
	}
}

func TestRetagImagesPreservesOtherPlatformTag(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	tag := "docker.io/library/compose-app:latest"
	v1 := ImageRecord{
		ID:  "sha256:1111111111111111111111111111111111111111111111111111111111111111",
		Ref: tag, RepoTags: []string{tag}, OS: "linux", Architecture: "amd64",
		Created: time.Now().Add(-2 * time.Hour),
	}
	v2 := ImageRecord{
		ID:  "sha256:2222222222222222222222222222222222222222222222222222222222222222",
		Ref: tag, RepoTags: []string{tag}, OS: "linux", Architecture: "amd64",
		Created: time.Now().Add(-time.Hour),
	}
	arm := ImageRecord{
		ID:  "sha256:3333333333333333333333333333333333333333333333333333333333333333",
		Ref: tag, RepoTags: []string{tag}, OS: "linux", Architecture: "arm64", Variant: "v8",
		Created: time.Now(),
	}
	for _, image := range []ImageRecord{v1, v2, arm} {
		if err := engine.upsertImage(context.Background(), image); err != nil {
			t.Fatal(err)
		}
	}
	stored, err := engine.findImagePlatform(context.Background(), v1.ID, Platform{})
	if err != nil {
		t.Fatal(err)
	}
	if len(stored.RepoTags) != 0 {
		t.Fatalf("superseded amd64 image kept the tag: %#v", stored.RepoTags)
	}
	stored, err = engine.findImagePlatform(context.Background(), v2.ID, Platform{})
	if err != nil {
		t.Fatal(err)
	}
	if len(stored.RepoTags) != 1 {
		t.Fatalf("current amd64 image lost the tag: %#v", stored.RepoTags)
	}
	stored, err = engine.findImagePlatform(context.Background(), arm.ID, Platform{})
	if err != nil {
		t.Fatal(err)
	}
	if len(stored.RepoTags) != 1 {
		t.Fatalf("arm64 image lost the tag when amd64 was rebuilt: %#v", stored.RepoTags)
	}
}

func TestCreateContainerRecordsRequestedPlatform(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	image := ImageRecord{
		ID:  "sha256:4444444444444444444444444444444444444444444444444444444444444444",
		Ref: "docker.io/library/busybox:1.37", RepoTags: []string{"docker.io/library/busybox:1.37"},
		OS: "linux", Architecture: "arm64", Variant: "v8",
	}
	if err := engine.upsertImage(context.Background(), image); err != nil {
		t.Fatal(err)
	}
	body, _ := json.Marshal(ContainerConfig{Image: "busybox:1.37", Cmd: []string{"true"}})
	request := httptest.NewRequest("POST", "/containers/create?name=arm64-check&platform=linux/arm64/v8", strings.NewReader(string(body)))
	response := httptest.NewRecorder()
	if err := engine.createContainer(response, request); err != nil {
		t.Fatal(err)
	}
	if response.Code != 201 {
		t.Fatalf("create returned %d: %s", response.Code, response.Body.String())
	}
	_, container, err := engine.findContainer(context.Background(), "arm64-check")
	if err != nil {
		t.Fatal(err)
	}
	if container.ImageID != image.ID {
		t.Fatalf("container image ID %s, want %s", container.ImageID, image.ID)
	}
	if container.Platform != "linux/arm64/v8" {
		t.Fatalf("container platform %q, want linux/arm64/v8", container.Platform)
	}
	pod, err := engine.podSpec(context.Background(), container, false)
	if err != nil {
		t.Fatal(err)
	}
	if pod.Spec.NodeSelector["kubernetes.io/arch"] != "arm64" || pod.Spec.NodeSelector["kubernetes.io/os"] != "linux" {
		t.Fatalf("Pod node selector = %#v, want the recorded arm64/linux platform", pod.Spec.NodeSelector)
	}
	view, err := engine.inspectContainer(context.Background(), container)
	if err != nil {
		t.Fatal(err)
	}
	if view["Platform"] != "linux" {
		t.Fatalf("container inspect Platform = %#v, want linux", view["Platform"])
	}
}

func TestInspectImageVariantAndPlatformQuery(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	image := ImageRecord{
		ID:  "sha256:5555555555555555555555555555555555555555555555555555555555555555",
		Ref: "docker.io/library/busybox:1.37", RepoTags: []string{"docker.io/library/busybox:1.37"},
		OS: "linux", Architecture: "arm64", Variant: "v8",
	}
	if err := engine.upsertImage(context.Background(), image); err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest("GET", "/images/busybox:1.37/json", nil)
	request.SetPathValue("name", "busybox:1.37")
	request.URL.RawQuery = "platform=" + `{"architecture":"arm64","os":"linux","variant":"v8"}`
	response := httptest.NewRecorder()
	if err := engine.inspectImage(response, request); err != nil {
		t.Fatal(err)
	}
	var body struct {
		ID      string `json:"Id"`
		Variant string `json:"Variant"`
		Arch    string `json:"Architecture"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.ID != image.ID || body.Variant != "v8" || body.Arch != "arm64" {
		t.Fatalf("inspect body = %#v", body)
	}
}
