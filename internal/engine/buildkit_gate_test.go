package engine

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

// TestBuildKitTransportGateMatrix enforces the explicit contract: /grpc and
// /session serve h2c only for an opt-in managed rootless builder plus a full
// registry handoff. An external endpoint alone (or a partial handoff) must be
// rejected with 501 before any upgrade or backend contact.
func TestBuildKitTransportGateMatrix(t *testing.T) {
	cases := []struct {
		name       string
		image      string
		buildkit   *BuildKitProxy
		managed    *managedBuildKit
		push       string
		runtime    string
		wantStatus int
	}{
		{name: "nothing configured", wantStatus: http.StatusNotImplemented},
		{name: "external endpoint only", buildkit: &BuildKitProxy{}, wantStatus: http.StatusNotImplemented},
		{name: "external endpoint with handoff", buildkit: &BuildKitProxy{}, push: "127.0.0.1:5000/dink/build", runtime: "127.0.0.1:5000/dink/build", wantStatus: http.StatusNotImplemented},
		{name: "managed image without handoff", image: "moby/buildkit:rootless", buildkit: &BuildKitProxy{}, managed: &managedBuildKit{}, wantStatus: http.StatusNotImplemented},
		{name: "managed push only", image: "moby/buildkit:rootless", buildkit: &BuildKitProxy{}, managed: &managedBuildKit{}, push: "127.0.0.1:5000/dink/build", wantStatus: http.StatusNotImplemented},
		{name: "managed runtime only", image: "moby/buildkit:rootless", buildkit: &BuildKitProxy{}, managed: &managedBuildKit{}, runtime: "127.0.0.1:5000/dink/build", wantStatus: http.StatusNotImplemented},
		{name: "managed and handoff", image: "moby/buildkit:rootless", buildkit: &BuildKitProxy{}, managed: &managedBuildKit{}, push: "127.0.0.1:5000/dink/build", runtime: "127.0.0.1:5000/dink/build", wantStatus: http.StatusBadRequest},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			for _, path := range []string{"/grpc", "/session"} {
				engine, _, _ := newTestEngine(t, nil)
				engine.cfg.BuildKitImage = test.image
				engine.buildkit = test.buildkit
				engine.managedBuildKit = test.managed
				engine.buildPushRepository = test.push
				engine.buildRuntimeRepository = test.runtime
				engine.buildRoutes()
				recorder := httptest.NewRecorder()
				request := httptest.NewRequest(http.MethodPost, path, nil)
				engine.mux.ServeHTTP(recorder, request)
				if recorder.Code != test.wantStatus {
					t.Fatalf("%s status = %d, want %d (body %q)", path, recorder.Code, test.wantStatus, recorder.Body.String())
				}
			}
		})
	}
}
