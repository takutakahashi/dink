package engine

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func basicAuthRegistry(t *testing.T, username, password string) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v2/" {
			http.NotFound(w, r)
			return
		}
		gotUser, gotPass, ok := r.BasicAuth()
		if !ok || gotUser != username || gotPass != password {
			w.Header().Set("WWW-Authenticate", `Basic realm="test"`)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)
	return server
}

func TestRegistryLoginVerifiesConfiguredRegistryCredentials(t *testing.T) {
	registry := basicAuthRegistry(t, "user", "secret")
	host := strings.TrimPrefix(registry.URL, "http://")
	engine, _, _ := newTestEngine(t, func(cfg *Config) {
		cfg.RegistryPush = host + "/dink"
		cfg.RegistryAllowHTTP = true
	})

	body := `{"username":"user","password":"secret","serveraddress":"` + registry.URL + `"}`
	response := httptest.NewRecorder()
	if err := engine.registryLogin(response, httptest.NewRequest(http.MethodPost, "/auth", strings.NewReader(body))); err != nil {
		t.Fatalf("valid credentials were rejected: %v", err)
	}
	if response.Code != http.StatusOK {
		t.Fatalf("valid credentials returned %d, want 200", response.Code)
	}
	var authResponse struct {
		Status string `json:"Status"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &authResponse); err != nil {
		t.Fatal(err)
	}
	if authResponse.Status != "Login Succeeded" {
		t.Fatalf("Status = %q, want Login Succeeded", authResponse.Status)
	}

	body = `{"username":"user","password":"wrong","serveraddress":"` + registry.URL + `"}`
	err := engine.registryLogin(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/auth", strings.NewReader(body)))
	if err == nil || statusOf(err) != http.StatusUnauthorized {
		t.Fatalf("wrong password error = %v, want 401", err)
	}
}

func TestRegistryLoginRejectsMalformedAndUnverifiedInput(t *testing.T) {
	registry := basicAuthRegistry(t, "user", "secret")
	host := strings.TrimPrefix(registry.URL, "http://")
	engine, _, _ := newTestEngine(t, func(cfg *Config) {
		cfg.RegistryPush = host + "/dink"
		cfg.RegistryAllowHTTP = true
	})

	cases := map[string]struct {
		body   string
		status int
	}{
		"malformed JSON":      {`{"username":`, http.StatusBadRequest},
		"multiple documents":  {`{"username":"user","password":"secret","serveraddress":"` + registry.URL + `"}{}`, http.StatusBadRequest},
		"missing credentials": {`{"serveraddress":"` + registry.URL + `"}`, http.StatusBadRequest},
		"missing server":      {`{"username":"user","password":"secret"}`, http.StatusBadRequest},
		"unconfigured host":   {`{"username":"user","password":"secret","serveraddress":"https://registry.example.invalid"}`, http.StatusBadRequest},
	}
	for name, test := range cases {
		t.Run(name, func(t *testing.T) {
			err := engine.registryLogin(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/auth", strings.NewReader(test.body)))
			if err == nil || statusOf(err) != test.status {
				t.Fatalf("error = %v, want status %d", err, test.status)
			}
		})
	}
}
