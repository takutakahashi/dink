package engine

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	reg "github.com/google/go-containerregistry/pkg/registry"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/static"
	"github.com/google/go-containerregistry/pkg/v1/types"
)

type distributionInspectResult struct {
	Descriptor struct {
		MediaType string `json:"mediaType"`
		Digest    string `json:"digest"`
		Size      int64  `json:"size"`
	} `json:"Descriptor"`
	Platforms []distributionPlatformResult `json:"Platforms"`
}

type distributionPlatformResult struct {
	OS           string   `json:"os"`
	Architecture string   `json:"architecture"`
	Variant      string   `json:"variant"`
	OSVersion    string   `json:"os.version"`
	OSFeatures   []string `json:"os.features"`
}

func distributionTestImage(t *testing.T, architecture, variant, osVersion string, osFeatures []string) v1.Image {
	t.Helper()
	layer := static.NewLayer([]byte("distribution-"+architecture+"-"+variant+"-"+osVersion), types.OCILayer)
	image, err := mutate.AppendLayers(empty.Image, layer)
	if err != nil {
		t.Fatal(err)
	}
	config, err := image.ConfigFile()
	if err != nil {
		t.Fatal(err)
	}
	config.OS = "linux"
	config.Architecture = architecture
	config.Variant = variant
	config.OSVersion = osVersion
	config.OSFeatures = osFeatures
	config.Created = v1.Time{Time: time.Now().UTC()}
	image, err = mutate.ConfigFile(image, config)
	if err != nil {
		t.Fatal(err)
	}
	return image
}

func distributionTestEngine(t *testing.T, host string) *Engine {
	t.Helper()
	engine, _, _ := newTestEngine(t, func(cfg *Config) {
		if host != "" {
			cfg.RegistryPush = host + "/dink"
			cfg.RegistryAllowHTTP = true
		}
	})
	engine.imageRoutes()
	return engine
}

func distributionRequest(t *testing.T, engine *Engine, reference string, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequest(http.MethodGet, "/distribution/"+reference+"/json", nil)
	for key, value := range headers {
		request.Header.Set(key, value)
	}
	response := httptest.NewRecorder()
	engine.mux.ServeHTTP(response, request)
	return response
}

func distributionResult(t *testing.T, response *httptest.ResponseRecorder) distributionInspectResult {
	t.Helper()
	if response.Code != http.StatusOK {
		t.Fatalf("distribution inspect returned %d: %s", response.Code, response.Body.String())
	}
	var result distributionInspectResult
	if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	return result
}

func distributionPlatform(t *testing.T, result distributionInspectResult, architecture string) distributionPlatformResult {
	t.Helper()
	for _, platform := range result.Platforms {
		if platform.Architecture == architecture {
			return platform
		}
	}
	t.Fatalf("platform %s missing from %#v", architecture, result.Platforms)
	return distributionPlatformResult{}
}

func TestDistributionInspectUnpulledIndexReportsAllPlatforms(t *testing.T) {
	server := httptest.NewServer(reg.New())
	defer server.Close()
	host := strings.TrimPrefix(server.URL, "http://")

	index := mutate.AppendManifests(empty.Index,
		mutate.IndexAddendum{
			Add: distributionTestImage(t, "amd64", "", "10.0.1", []string{"sse4", "aes"}),
			Descriptor: v1.Descriptor{Platform: &v1.Platform{
				OS: "linux", Architecture: "amd64", OSVersion: "10.0.1", OSFeatures: []string{"sse4", "aes"},
			}},
		},
		mutate.IndexAddendum{
			Add: distributionTestImage(t, "arm64", "v8", "", nil),
			Descriptor: v1.Descriptor{Platform: &v1.Platform{
				OS: "linux", Architecture: "arm64", Variant: "v8",
			}},
		},
	)
	tag, err := name.NewTag(host + "/dink/nested/index:latest")
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.WriteIndex(tag, index); err != nil {
		t.Fatal(err)
	}
	manifestDigest, err := index.Digest()
	if err != nil {
		t.Fatal(err)
	}

	engine := distributionTestEngine(t, host)
	result := distributionResult(t, distributionRequest(t, engine, tag.Name(), nil))
	if result.Descriptor.Digest != manifestDigest.String() {
		t.Errorf("descriptor digest = %q, want %s", result.Descriptor.Digest, manifestDigest)
	}
	if result.Descriptor.MediaType != string(types.OCIImageIndex) {
		t.Errorf("descriptor media type = %q, want %s", result.Descriptor.MediaType, types.OCIImageIndex)
	}
	if result.Descriptor.Size == 0 {
		t.Error("descriptor size is zero")
	}
	if len(result.Platforms) != 2 {
		t.Fatalf("platforms = %#v", result.Platforms)
	}
	amd64 := distributionPlatform(t, result, "amd64")
	if amd64.OS != "linux" || amd64.OSVersion != "10.0.1" || strings.Join(amd64.OSFeatures, ",") != "sse4,aes" {
		t.Errorf("amd64 platform = %#v", amd64)
	}
	arm64 := distributionPlatform(t, result, "arm64")
	if arm64.Variant != "v8" {
		t.Errorf("arm64 platform = %#v", arm64)
	}
}

func TestDistributionInspectNamedTagIgnoresLocalRecord(t *testing.T) {
	server := httptest.NewServer(reg.New())
	defer server.Close()
	host := strings.TrimPrefix(server.URL, "http://")

	current := mutate.AppendManifests(empty.Index,
		mutate.IndexAddendum{
			Add: distributionTestImage(t, "amd64", "", "", nil),
			Descriptor: v1.Descriptor{Platform: &v1.Platform{
				OS: "linux", Architecture: "amd64",
			}},
		},
	)
	currentTag, err := name.NewTag(host + "/dink/current:latest")
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.WriteIndex(currentTag, current); err != nil {
		t.Fatal(err)
	}
	currentDigest, err := current.Digest()
	if err != nil {
		t.Fatal(err)
	}

	other := mutate.AppendManifests(empty.Index,
		mutate.IndexAddendum{
			Add: distributionTestImage(t, "arm64", "v8", "", nil),
			Descriptor: v1.Descriptor{Platform: &v1.Platform{
				OS: "linux", Architecture: "arm64", Variant: "v8",
			}},
		},
	)
	otherTag, err := name.NewTag(host + "/dink/other:latest")
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.WriteIndex(otherTag, other); err != nil {
		t.Fatal(err)
	}
	otherDigest, err := other.Digest()
	if err != nil {
		t.Fatal(err)
	}

	engine := distributionTestEngine(t, host)
	if err := engine.upsertImage(context.Background(), ImageRecord{
		ID:  "sha256:" + strings.Repeat("1", 64),
		Ref: currentTag.Name(), RepoTags: []string{currentTag.Name()},
		DigestRef:   host + "/dink/other@" + otherDigest.String(),
		RepoDigests: []string{host + "/dink/other@" + otherDigest.String()},
		OS:          "linux", Architecture: "arm64", Created: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}

	result := distributionResult(t, distributionRequest(t, engine, currentTag.Name(), nil))
	if result.Descriptor.Digest != currentDigest.String() {
		t.Errorf("named tag resolved to local digest %q, want current registry digest %s", result.Descriptor.Digest, currentDigest)
	}
	if len(result.Platforms) != 1 || result.Platforms[0].Architecture != "amd64" {
		t.Errorf("named tag returned platforms from the stale local record: %#v", result.Platforms)
	}
}

func TestDistributionInspectImageIDUsesRecordedDigest(t *testing.T) {
	server := httptest.NewServer(reg.New())
	defer server.Close()
	host := strings.TrimPrefix(server.URL, "http://")

	index := mutate.AppendManifests(empty.Index,
		mutate.IndexAddendum{
			Add: distributionTestImage(t, "amd64", "", "10.0.1", nil),
			Descriptor: v1.Descriptor{Platform: &v1.Platform{
				OS: "linux", Architecture: "amd64", OSVersion: "10.0.1",
			}},
		},
	)
	tag, err := name.NewTag(host + "/dink/by-id:latest")
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.WriteIndex(tag, index); err != nil {
		t.Fatal(err)
	}
	manifestDigest, err := index.Digest()
	if err != nil {
		t.Fatal(err)
	}

	engine := distributionTestEngine(t, host)
	imageID := "sha256:" + strings.Repeat("a", 64)
	if err := engine.upsertImage(context.Background(), ImageRecord{
		ID:  imageID,
		Ref: tag.Name(), RepoTags: []string{tag.Name()},
		DigestRef:   host + "/dink/by-id@" + manifestDigest.String(),
		RepoDigests: []string{host + "/dink/by-id@" + manifestDigest.String()},
		OS:          "linux", Architecture: "amd64", Created: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}

	for _, reference := range []string{imageID, imageID[len("sha256:"):][:12]} {
		result := distributionResult(t, distributionRequest(t, engine, reference, nil))
		if result.Descriptor.Digest != manifestDigest.String() {
			t.Errorf("image ID %s descriptor digest = %q, want %s", reference, result.Descriptor.Digest, manifestDigest)
		}
	}

	response := distributionRequest(t, engine, "sha256:"+strings.Repeat("b", 64), nil)
	if response.Code != http.StatusNotFound || !strings.Contains(response.Body.String(), "No such image") {
		t.Fatalf("unknown image ID returned %d: %s", response.Code, response.Body.String())
	}
}

func TestDistributionInspectRejectsUnconfiguredPlainHTTP(t *testing.T) {
	engine := distributionTestEngine(t, "")
	response := distributionRequest(t, engine, "127.0.0.1:5000/dink/private:latest", nil)
	if response.Code != http.StatusInternalServerError {
		t.Fatalf("unconfigured plain HTTP returned %d: %s", response.Code, response.Body.String())
	}
	if !strings.Contains(response.Body.String(), "--registry-allow-http") {
		t.Errorf("plain HTTP rejection does not explain the opt-in flag: %s", response.Body.String())
	}
}

func TestDistributionInspectSingleManifestUsesConfigPlatform(t *testing.T) {
	server := httptest.NewServer(reg.New())
	defer server.Close()
	host := strings.TrimPrefix(server.URL, "http://")

	image := distributionTestImage(t, "arm64", "v8", "1.2.3", []string{"fp16"})
	tag, err := name.NewTag(host + "/dink/single:latest")
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.Write(tag, image); err != nil {
		t.Fatal(err)
	}
	manifestDigest, err := image.Digest()
	if err != nil {
		t.Fatal(err)
	}

	engine := distributionTestEngine(t, host)
	result := distributionResult(t, distributionRequest(t, engine, tag.Name(), nil))
	if result.Descriptor.Digest != manifestDigest.String() {
		t.Errorf("descriptor digest = %q, want %s", result.Descriptor.Digest, manifestDigest)
	}
	if len(result.Platforms) != 1 {
		t.Fatalf("platforms = %#v", result.Platforms)
	}
	platform := result.Platforms[0]
	if platform.OS != "linux" || platform.Architecture != "arm64" || platform.Variant != "v8" ||
		platform.OSVersion != "1.2.3" || strings.Join(platform.OSFeatures, ",") != "fp16" {
		t.Errorf("single-manifest platform = %#v", platform)
	}
}

type distributionRecordingRegistry struct {
	handler  http.Handler
	username string
	password string
	mu       sync.Mutex
	lastAuth string
}

func (r *distributionRecordingRegistry) ServeHTTP(w http.ResponseWriter, request *http.Request) {
	if header := request.Header.Get("Authorization"); header != "" {
		r.mu.Lock()
		r.lastAuth = header
		r.mu.Unlock()
	}
	if r.username != "" {
		username, password, ok := request.BasicAuth()
		if !ok || username != r.username || password != r.password {
			w.Header().Set("WWW-Authenticate", `Basic realm="dink-distribution-e2e"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
	}
	r.handler.ServeHTTP(w, request)
}

func (r *distributionRecordingRegistry) reset() {
	r.mu.Lock()
	r.lastAuth = ""
	r.mu.Unlock()
}

func (r *distributionRecordingRegistry) auth() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.lastAuth
}

func distributionAuthHeader(t *testing.T, username, password string) string {
	t.Helper()
	payload, err := json.Marshal(map[string]string{"username": username, "password": password})
	if err != nil {
		t.Fatal(err)
	}
	return base64.StdEncoding.EncodeToString(payload)
}

func TestDistributionInspectRequestAuthAndRegistryErrors(t *testing.T) {
	recorder := &distributionRecordingRegistry{
		handler: reg.New(), username: "user", password: "pass",
	}
	server := httptest.NewServer(recorder)
	defer server.Close()
	host := strings.TrimPrefix(server.URL, "http://")

	index := mutate.AppendManifests(empty.Index,
		mutate.IndexAddendum{
			Add: distributionTestImage(t, "amd64", "", "", nil),
			Descriptor: v1.Descriptor{Platform: &v1.Platform{
				OS: "linux", Architecture: "amd64",
			}},
		},
	)
	tag, err := name.NewTag(host + "/dink/private:latest")
	if err != nil {
		t.Fatal(err)
	}
	auth := authn.FromConfig(authn.AuthConfig{Username: "user", Password: "pass"})
	if err := remote.WriteIndex(tag, index, remote.WithAuth(auth)); err != nil {
		t.Fatal(err)
	}
	recorder.reset()

	engine := distributionTestEngine(t, host)
	response := distributionRequest(t, engine, tag.Name(), nil)
	if response.Code != http.StatusUnauthorized {
		t.Fatalf("anonymous inspect returned %d: %s", response.Code, response.Body.String())
	}

	malformed := distributionRequest(t, engine, tag.Name(), map[string]string{
		"X-Registry-Auth": "%%%not-base64%%%",
	})
	if malformed.Code != http.StatusUnauthorized {
		t.Fatalf("malformed auth was not treated as anonymous: %d: %s", malformed.Code, malformed.Body.String())
	}
	if recorder.auth() != "" {
		t.Fatalf("malformed auth sent an Authorization header: %s", recorder.auth())
	}

	valid := distributionRequest(t, engine, tag.Name(), map[string]string{
		"X-Registry-Auth": distributionAuthHeader(t, "user", "pass"),
	})
	distributionResult(t, valid)
	wantAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte("user:pass"))
	if recorder.auth() != wantAuth {
		t.Fatalf("registry saw Authorization %q, want %q", recorder.auth(), wantAuth)
	}

	missing := distributionRequest(t, engine, host+"/dink/missing:latest", map[string]string{
		"X-Registry-Auth": distributionAuthHeader(t, "user", "pass"),
	})
	if missing.Code != http.StatusNotFound || !strings.Contains(missing.Body.String(), "No such image") {
		t.Fatalf("missing tag returned %d: %s", missing.Code, missing.Body.String())
	}
}

func TestDistributionInspectIgnoresMalformedAuthOnAnonymousRegistry(t *testing.T) {
	recorder := &distributionRecordingRegistry{handler: reg.New()}
	server := httptest.NewServer(recorder)
	defer server.Close()
	host := strings.TrimPrefix(server.URL, "http://")

	image := distributionTestImage(t, "amd64", "", "", nil)
	tag, err := name.NewTag(host + "/dink/open:latest")
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.Write(tag, image); err != nil {
		t.Fatal(err)
	}
	recorder.reset()

	engine := distributionTestEngine(t, host)
	response := distributionRequest(t, engine, tag.Name(), map[string]string{
		"X-Registry-Auth": "not-valid-auth",
	})
	distributionResult(t, response)
	if recorder.auth() != "" {
		t.Fatalf("malformed auth was forwarded to an anonymous registry: %s", recorder.auth())
	}
}
