package engine

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/v1/remote/transport"
)

const (
	maxAuthConfigBytes = 1 << 20
	// registryAuthTimeout bounds the single verification round-trip so an
	// unreachable registry cannot hang the Engine API.
	registryAuthTimeout = 15 * time.Second
)

// registryLogin implements POST /auth. The Docker API contract is to validate
// credentials against a registry and, when available, return an identity token;
// it is not a credential store. dink therefore never persists the supplied
// credentials and only verifies them against a registry host it is already
// configured to use (`--registry-push`, `--registry-runtime`, or the matching
// `--buildkit-*` repository bases). Verifying an arbitrary host would turn an
// unauthenticated Engine endpoint into an SSRF probe.
func (e *Engine) registryLogin(w http.ResponseWriter, r *http.Request) error {
	body, err := io.ReadAll(io.LimitReader(r.Body, maxAuthConfigBytes+1))
	if err != nil {
		return fail(400, "could not read auth configuration: %v", err)
	}
	if len(body) > maxAuthConfigBytes {
		return fail(400, "auth configuration exceeds the size limit")
	}
	var cfg RegistryAuth
	decoder := json.NewDecoder(bytes.NewReader(body))
	if err := decoder.Decode(&cfg); err != nil {
		return fail(400, "invalid auth configuration: %v", err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return fail(400, "invalid auth configuration: multiple JSON documents are not allowed")
	}

	username, password := cfg.Username, cfg.Password
	if username == "" && cfg.Auth != "" {
		decoded, err := base64.StdEncoding.DecodeString(cfg.Auth)
		if err != nil {
			return fail(400, "invalid auth configuration: auth is not valid base64")
		}
		var ok bool
		username, password, ok = strings.Cut(string(decoded), ":")
		if !ok {
			return fail(400, "invalid auth configuration: auth must decode to username:password")
		}
	}
	if strings.TrimSpace(username) == "" || strings.TrimSpace(password) == "" {
		return fail(400, "username and password are required")
	}

	host, err := registryHostFromServerAddress(cfg.ServerAddress)
	if err != nil {
		return err
	}
	if !e.verifiableRegistryHosts()[host] {
		return fail(400, "dink cannot verify credentials for %q; only its configured registry hosts are accepted", host)
	}
	if _, err := e.verifyRegistryCredentials(r.Context(), host, username, password); err != nil {
		return err
	}
	jsonResponse(w, 200, object{"Status": "Login Succeeded", "IdentityToken": ""})
	return nil
}

func registryHostFromServerAddress(server string) (string, error) {
	server = strings.TrimSpace(server)
	if server == "" {
		return "", fail(400, "serveraddress is required")
	}
	if !strings.Contains(server, "://") {
		server = "https://" + server
	}
	parsed, err := url.Parse(server)
	if err != nil || parsed.Host == "" {
		return "", fail(400, "unable to parse server address")
	}
	if parsed.Scheme != "https" && parsed.Scheme != "http" {
		return "", fail(400, "server address must use http or https")
	}
	if parsed.User != nil {
		return "", fail(400, "server address must not contain userinfo")
	}
	return normalizeRegistryAuthHost(parsed.Host), nil
}

// verifiableRegistryHosts returns the normalized registry hosts dink is
// configured to talk to. Client credentials are only checked against these to
// avoid probing arbitrary hosts.
func (e *Engine) verifiableRegistryHosts() map[string]bool {
	hosts := map[string]bool{}
	for _, base := range []string{e.cfg.RegistryPush, e.cfg.RegistryRuntime, e.cfg.BuildKitPush, e.cfg.BuildKitRuntime} {
		if strings.TrimSpace(base) == "" {
			continue
		}
		parsed, err := parseRepositoryBase(base)
		if err != nil {
			continue
		}
		hosts[normalizeRegistryAuthHost(parsed.RegistryStr())] = true
	}
	return hosts
}

// verifyRegistryCredentials performs the registry v2 handshake with the
// supplied basic credentials. A successful handshake is not enough on its own
// (a bearer token endpoint may issue an anonymous token), so it also requests
// /v2/ through the authenticated transport and requires a 2xx response.
func (e *Engine) verifyRegistryCredentials(parent context.Context, host, username, password string) (string, error) {
	ctx, cancel := context.WithTimeout(parent, registryAuthTimeout)
	defer cancel()
	registry, err := name.NewRegistry(host, e.registryNameOptions(host)...)
	if err != nil {
		return "", fail(400, "invalid registry host %q", host)
	}
	authenticator := authn.FromConfig(authn.AuthConfig{Username: username, Password: password})
	roundTripper, err := transport.NewWithContext(ctx, registry, authenticator, http.DefaultTransport, nil)
	if err != nil {
		return "", registryAuthError(registry, err)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, registry.Scheme()+"://"+registry.RegistryStr()+"/v2/", nil)
	if err != nil {
		return "", fail(500, "could not build registry verification request")
	}
	response, err := (&http.Client{Transport: roundTripper}).Do(request)
	if err != nil {
		return "", registryAuthError(registry, err)
	}
	defer response.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 1<<20))
	switch response.StatusCode {
	case http.StatusOK:
		return "", nil
	case http.StatusUnauthorized, http.StatusForbidden:
		return "", fail(401, "registry authentication failed for %s", registry.RegistryStr())
	default:
		return "", fail(502, "registry %s returned HTTP %d while verifying credentials", registry.RegistryStr(), response.StatusCode)
	}
}

func registryAuthError(registry name.Registry, err error) error {
	var transportErr *transport.Error
	if errors.As(err, &transportErr) && (transportErr.StatusCode == http.StatusUnauthorized || transportErr.StatusCode == http.StatusForbidden) {
		return fail(401, "registry authentication failed for %s", registry.RegistryStr())
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return fail(504, "timed out while verifying credentials with registry %s", registry.RegistryStr())
	}
	return fail(502, "could not verify credentials with registry %s: %v", registry.RegistryStr(), err)
}
