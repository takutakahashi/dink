package engine

import (
	"encoding/base64"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func createTestConfig(t *testing.T, engine *Engine, kind, name, value string) string {
	t.Helper()
	payload, err := json.Marshal(ConfigCreateRequest{Name: name, Data: base64.StdEncoding.EncodeToString([]byte(value))})
	if err != nil {
		t.Fatal(err)
	}
	path := "/configs/create"
	if kind == "secret" {
		path = "/secrets/create"
	}
	request := httptest.NewRequest("POST", path, strings.NewReader(string(payload)))
	response := httptest.NewRecorder()
	var createErr error
	if kind == "config" {
		createErr = engine.createConfig(response, request)
	} else {
		createErr = engine.createSecret(response, request)
	}
	if createErr != nil {
		t.Fatalf("create %s: %v", kind, createErr)
	}
	if response.Code != 201 {
		t.Fatalf("create %s returned %d: %s", kind, response.Code, response.Body.String())
	}
	var body struct {
		ID string `json:"ID"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.ID == "" {
		t.Fatalf("create %s returned no ID", kind)
	}
	return body.ID
}

func updateTestConfig(t *testing.T, engine *Engine, kind, id, version string, request ConfigSecretUpdateRequest) *httptest.ResponseRecorder {
	t.Helper()
	payload, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	path := "/configs/" + id + "/update"
	if kind == "secret" {
		path = "/secrets/" + id + "/update"
	}
	if version != "" {
		path += "?version=" + version
	}
	httpRequest := httptest.NewRequest("POST", path, strings.NewReader(string(payload)))
	httpRequest.SetPathValue("id", id)
	response := httptest.NewRecorder()
	var updateErr error
	if kind == "config" {
		updateErr = engine.updateConfig(response, httpRequest)
	} else {
		updateErr = engine.updateSecret(response, httpRequest)
	}
	if updateErr != nil {
		t.Fatalf("update %s: %v", kind, updateErr)
	}
	return response
}

func inspectTestConfig(t *testing.T, engine *Engine, kind, id string) (uint64, string) {
	t.Helper()
	path := "/configs/" + id
	if kind == "secret" {
		path = "/secrets/" + id
	}
	request := httptest.NewRequest("GET", path, nil)
	request.SetPathValue("id", id)
	response := httptest.NewRecorder()
	var inspectErr error
	if kind == "config" {
		inspectErr = engine.inspectConfig(response, request)
	} else {
		inspectErr = engine.inspectSecret(response, request)
	}
	if inspectErr != nil {
		t.Fatalf("inspect %s: %v", kind, inspectErr)
	}
	var body struct {
		Version struct {
			Index uint64 `json:"Index"`
		} `json:"Version"`
		Spec struct {
			Data string `json:"Data"`
		} `json:"Spec"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	decoded, err := base64.StdEncoding.DecodeString(body.Spec.Data)
	if err != nil {
		t.Fatal(err)
	}
	return body.Version.Index, string(decoded)
}

func TestConfigUpdateBumpsVersionAndData(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	id := createTestConfig(t, engine, "config", "app-config", "v1")
	if version, data := inspectTestConfig(t, engine, "config", id); version != 0 || data != "v1" {
		t.Fatalf("initial config = version %d data %q, want 0/v1", version, data)
	}
	newData := base64.StdEncoding.EncodeToString([]byte("v2"))
	response := updateTestConfig(t, engine, "config", id, "0", ConfigSecretUpdateRequest{Name: "app-config", Data: &newData, Labels: map[string]string{"rev": "2"}})
	if response.Code != 200 {
		t.Fatalf("config update returned %d: %s", response.Code, response.Body.String())
	}
	version, data := inspectTestConfig(t, engine, "config", id)
	if version != 1 || data != "v2" {
		t.Fatalf("updated config = version %d data %q, want 1/v2", version, data)
	}
}

func TestSecretUpdateBumpsVersionAndData(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	id := createTestConfig(t, engine, "secret", "app-secret", "old-secret")
	newData := base64.StdEncoding.EncodeToString([]byte("new-secret"))
	response := updateTestConfig(t, engine, "secret", id, "0", ConfigSecretUpdateRequest{Name: "app-secret", Data: &newData})
	if response.Code != 200 {
		t.Fatalf("secret update returned %d: %s", response.Code, response.Body.String())
	}
	version, data := inspectTestConfig(t, engine, "secret", id)
	if version != 1 || data != "new-secret" {
		t.Fatalf("updated secret = version %d data %q, want 1/new-secret", version, data)
	}
}

func TestConfigUpdateRejectsStaleVersionAndRename(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	id := createTestConfig(t, engine, "config", "app-config", "v1")
	data := base64.StdEncoding.EncodeToString([]byte("v2"))
	request := httptest.NewRequest("POST", "/configs/"+id+"/update?version=9", strings.NewReader(`{"Name":"app-config","Data":"`+data+`"}`))
	request.SetPathValue("id", id)
	if err := engine.updateConfig(httptest.NewRecorder(), request); statusOf(err) != 400 || !strings.Contains(err.Error(), "out of sequence") {
		t.Fatalf("stale version update = %v, want 400 out of sequence", err)
	}
	request = httptest.NewRequest("POST", "/configs/"+id+"/update", strings.NewReader(`{"Name":"renamed","Data":"`+data+`"}`))
	request.SetPathValue("id", id)
	if err := engine.updateConfig(httptest.NewRecorder(), request); statusOf(err) != 400 {
		t.Fatalf("rename update = %v, want 400", err)
	}
}

func TestConfigUpdateRejectsUnownedDataStore(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	id := createTestConfig(t, engine, "config", "app-config", "v1")
	store, err := client.CoreV1().ConfigMaps(engine.namespace).Get(t.Context(), engine.metadata("config", id+"/data").Name, meta.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	store.Labels[ownerLabel] = "someone-else"
	if _, err := client.CoreV1().ConfigMaps(engine.namespace).Update(t.Context(), store, meta.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	data := base64.StdEncoding.EncodeToString([]byte("v2"))
	request := httptest.NewRequest("POST", "/configs/"+id+"/update", strings.NewReader(`{"Name":"app-config","Data":"`+data+`"}`))
	request.SetPathValue("id", id)
	if err := engine.updateConfig(httptest.NewRecorder(), request); statusOf(err) != 409 {
		t.Fatalf("unowned config data update = %v, want 409", err)
	}
}
