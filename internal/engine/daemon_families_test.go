package engine

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestInfoReportsInactiveSwarm(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	response := httptest.NewRecorder()
	if err := engine.info(response, httptest.NewRequest(http.MethodGet, "/info", nil)); err != nil {
		t.Fatal(err)
	}
	var body struct {
		Swarm struct {
			LocalNodeState   string `json:"LocalNodeState"`
			ControlAvailable bool   `json:"ControlAvailable"`
			Nodes            int    `json:"Nodes"`
		} `json:"Swarm"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.Swarm.LocalNodeState != "inactive" || body.Swarm.ControlAvailable || body.Swarm.Nodes != 0 {
		t.Fatalf("Swarm = %#v, want inactive local node", body.Swarm)
	}
}

func TestSwarmReadsReturnNotManager(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	engine.routes()
	for _, path := range []string{"/swarm", "/services", "/nodes", "/tasks"} {
		response := httptest.NewRecorder()
		engine.ServeHTTP(response, httptest.NewRequest(http.MethodGet, path, nil))
		if response.Code != http.StatusServiceUnavailable {
			t.Fatalf("%s returned %d, want 503", path, response.Code)
		}
	}
}

func TestPluginListIsEmptyAndInspectIsNotFound(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	engine.routes()
	list := httptest.NewRecorder()
	engine.ServeHTTP(list, httptest.NewRequest(http.MethodGet, "/plugins", nil))
	if list.Code != http.StatusOK || list.Body.String() != "[]\n" {
		t.Fatalf("plugin list = %d %q, want []", list.Code, list.Body.String())
	}
	inspect := httptest.NewRecorder()
	engine.ServeHTTP(inspect, httptest.NewRequest(http.MethodGet, "/plugins/example/plugin/json", nil))
	if inspect.Code != http.StatusNotFound {
		t.Fatalf("plugin inspect returned %d, want 404", inspect.Code)
	}
}
