package engine

import (
	"context"
	"strings"
	"testing"
)

// TestValidateRegistryHandoffConfig separates the general /images/load
// backend from BuildKit-only image handoffs. A BuildKit deployment may consume
// the runtime pull Secret or static auth file without also enabling the
// general registry push backend.
func TestValidateRegistryHandoffConfig(t *testing.T) {
	const (
		pushBase    = "registry.test:5000/dink/builds"
		runtimeBase = "127.0.0.1:5000/dink/builds"
		secret      = "dink-runtime-pull"
		authFile    = "/var/run/dink/registry-auth/config.json"
	)
	tests := []struct {
		name    string
		cfg     Config
		wantErr string
	}{
		{name: "empty"},
		{
			name: "general load backend",
			cfg:  Config{RegistryPush: pushBase, RegistryRuntime: runtimeBase, RegistryRuntimeSecret: secret},
		},
		{
			name: "managed build only with runtime Secret",
			cfg: Config{
				BuildKitImage: "moby/buildkit:rootless", BuildKitPush: pushBase, BuildKitRuntime: runtimeBase,
				RegistryRuntimeSecret: secret,
			},
		},
		{
			name: "external endpoint does not consume runtime Secret",
			cfg: Config{
				BuildKitEndpoint: "tcp://10.0.0.10:1234", BuildKitPush: pushBase, BuildKitRuntime: runtimeBase,
				RegistryRuntimeSecret: secret,
			},
			wantErr: "registry runtime pull Secret requires",
		},
		{
			name: "managed build only with runtime fallback",
			cfg: Config{
				BuildKitImage: "moby/buildkit:rootless", BuildKitPush: pushBase,
				RegistryRuntime: runtimeBase, RegistryRuntimeSecret: secret,
			},
		},
		{
			name: "managed build only with static runtime auth",
			cfg: Config{
				BuildKitImage: "moby/buildkit:rootless", BuildKitPush: pushBase, BuildKitRuntime: runtimeBase,
				RegistryPushAuthFile: authFile,
			},
		},
		{
			name: "build runtime repository without general push",
			cfg: Config{
				BuildKitImage: "moby/buildkit:rootless", BuildKitPush: pushBase, RegistryRuntime: runtimeBase,
			},
		},
		{
			name:    "runtime Secret without any consumer",
			cfg:     Config{RegistryRuntimeSecret: secret},
			wantErr: "registry runtime pull Secret requires",
		},
		{
			name: "runtime Secret with build transport but no runtime repository",
			cfg: Config{
				BuildKitImage: "moby/buildkit:rootless", BuildKitPush: pushBase, RegistryRuntimeSecret: secret,
			},
			wantErr: "registry runtime pull Secret requires",
		},
		{
			name: "invalid runtime Secret name for build",
			cfg: Config{
				BuildKitImage: "moby/buildkit:rootless", BuildKitPush: pushBase, BuildKitRuntime: runtimeBase,
				RegistryRuntimeSecret: "Not_A_Secret",
			},
			wantErr: "invalid registry runtime pull Secret name",
		},
		{
			name:    "static auth without any consumer",
			cfg:     Config{RegistryPushAuthFile: authFile},
			wantErr: "registry push authentication requires",
		},
		{
			name:    "runtime repository without general push or build",
			cfg:     Config{RegistryRuntime: runtimeBase},
			wantErr: "registry runtime repository requires",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := validateRegistryHandoffConfig(test.cfg)
			if test.wantErr == "" {
				if err != nil {
					t.Fatalf("validateRegistryHandoffConfig() error = %v, want nil", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("validateRegistryHandoffConfig() error = nil, want containing %q", test.wantErr)
			}
			if !strings.Contains(err.Error(), test.wantErr) {
				t.Fatalf("validateRegistryHandoffConfig() error = %q, want containing %q", err, test.wantErr)
			}
		})
	}
}

func TestResolvedBuildKitRegistryBasesPrecedence(t *testing.T) {
	cfg := Config{
		RegistryPush: "general-push", RegistryRuntime: "general-runtime",
		BuildKitPush: "build-push", BuildKitRuntime: "build-runtime",
	}
	pushBase, runtimeBase := resolvedBuildKitRegistryBases(cfg)
	if pushBase != "build-push" || runtimeBase != "build-runtime" {
		t.Fatalf("explicit bases = %q, %q; want build-push, build-runtime", pushBase, runtimeBase)
	}

	cfg.BuildKitPush, cfg.BuildKitRuntime = "", ""
	pushBase, runtimeBase = resolvedBuildKitRegistryBases(cfg)
	if pushBase != "general-push" || runtimeBase != "general-runtime" {
		t.Fatalf("fallback bases = %q, %q; want general-push, general-runtime", pushBase, runtimeBase)
	}
}

func TestNewValidatesDNSDomains(t *testing.T) {
	tests := []struct {
		name          string
		dnsDomain     string
		clusterDomain string
		wantErr       string
	}{
		{name: "invalid dns domain", dnsDomain: "Bad_Domain", clusterDomain: "cluster.local", wantErr: "invalid dns domain"},
		{name: "invalid cluster domain", dnsDomain: "dink.local", clusterDomain: "bad_domain", wantErr: "invalid cluster domain"},
		{name: "equal domains", dnsDomain: "dink.local", clusterDomain: "dink.local", wantErr: "must not overlap"},
		{name: "dns below cluster", dnsDomain: "app.cluster.local", clusterDomain: "cluster.local", wantErr: "must not overlap"},
		{name: "cluster below dns", dnsDomain: "dink.local", clusterDomain: "local", wantErr: "must not overlap"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := New(context.Background(), Config{
				Namespace: "test-ns", Scope: "scope-a", DNSDomain: test.dnsDomain, ClusterDomain: test.clusterDomain,
			}, Dependencies{Client: newTestEngineClient(t)})
			if err == nil {
				t.Fatalf("New() error = nil, want containing %q", test.wantErr)
			}
			if !strings.Contains(err.Error(), test.wantErr) {
				t.Fatalf("New() error = %q, want containing %q", err, test.wantErr)
			}
		})
	}
}
