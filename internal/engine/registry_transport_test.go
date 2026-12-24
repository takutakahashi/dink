package engine

import (
	"context"
	"strings"
	"testing"
)

// TestRegistryNameOptionsDowngradesOnlyConfiguredHosts proves the test-only
// --registry-allow-http flag cannot silently move arbitrary traffic to HTTP.
// The chosen scheme is what go-containerregistry uses for its transport, so
// this is the decision point that build verification and config fetches need.
func TestRegistryNameOptionsDowngradesOnlyConfiguredHosts(t *testing.T) {
	const configuredBase = "203.0.113.10:5000/dink"
	e, _, _ := newTestEngine(t, func(cfg *Config) {
		cfg.RegistryPush = configuredBase
		cfg.RegistryAllowHTTP = true
	})
	configured, err := e.parseRegistryReference(configuredBase + "/x:tag")
	if err != nil {
		t.Fatal(err)
	}
	if got := configured.Context().Registry.Scheme(); got != "http" {
		t.Fatalf("configured registry scheme = %q, want http", got)
	}
	buildRuntime, err := e.parseRegistryReference("203.0.113.11:5000/builds/x@sha256:" + strings.Repeat("a", 64))
	if err != nil {
		t.Fatal(err)
	}
	if got := buildRuntime.Context().Registry.Scheme(); got != "https" {
		t.Fatalf("unconfigured registry scheme = %q, want https", got)
	}

	strict, _, _ := newTestEngine(t, func(cfg *Config) {
		cfg.RegistryPush = configuredBase
	})
	withTLS, err := strict.parseRegistryTag(configuredBase + "/x:tag")
	if err != nil {
		t.Fatal(err)
	}
	if got := withTLS.Context().Registry.Scheme(); got != "https" {
		t.Fatalf("scheme without --registry-allow-http = %q, want https", got)
	}
}

// TestRegistryTransportRequiresExplicitOptInForRFC1918 catches the
// go-containerregistry behavior that silently selects HTTP for private
// addresses even without name.Insecure.
func TestRegistryTransportRequiresExplicitOptInForRFC1918(t *testing.T) {
	if err := validateRegistryTransport("10.0.0.192:5000/dink", false); err == nil || statusOf(err) != 500 {
		t.Fatalf("RFC1918 registry accepted without --registry-allow-http: %v", err)
	}
	if err := validateRegistryTransport("10.0.0.192:5000/dink", true); err != nil {
		t.Fatalf("RFC1918 registry rejected with --registry-allow-http: %v", err)
	}
	if err := validateRegistryTransport("192.168.1.5:5000/dink", false); err == nil {
		t.Fatal("192.168/16 registry accepted without --registry-allow-http")
	}

	backend := RegistryImageBackend{}
	if _, err := backend.Pull(context.Background(), "10.0.0.192:5000/dink/x:latest", nil, Platform{}); err == nil || statusOf(err) != 400 || !strings.Contains(err.Error(), "plain HTTP") {
		t.Fatalf("private pull without the opt-in = %v", err)
	}
}
