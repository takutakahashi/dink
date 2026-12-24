package engine

import (
	"testing"

	"github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/random"
)

func TestSelectBuildImageFromIndexSkipsAttestations(t *testing.T) {
	runnable, err := random.Image(256, 1)
	if err != nil {
		t.Fatal(err)
	}
	runnableConfig, err := runnable.ConfigName()
	if err != nil {
		t.Fatal(err)
	}
	attestation, err := random.Image(256, 1)
	if err != nil {
		t.Fatal(err)
	}
	attestationConfig, err := attestation.ConfigName()
	if err != nil {
		t.Fatal(err)
	}
	index := mutate.AppendManifests(empty.Index,
		mutate.IndexAddendum{
			Add: runnable,
			Descriptor: v1.Descriptor{
				Platform: &v1.Platform{OS: "linux", Architecture: "amd64"},
			},
		},
		mutate.IndexAddendum{
			Add: attestation,
			Descriptor: v1.Descriptor{
				Platform:    &v1.Platform{OS: "unknown", Architecture: "unknown"},
				Annotations: map[string]string{"vnd.docker.reference.type": "attestation-manifest"},
			},
		},
	)

	selected, err := selectBuildImageFromIndex(index, runnableConfig.String())
	if err != nil {
		t.Fatalf("select by config digest: %v", err)
	}
	selectedConfig, err := selected.ConfigName()
	if err != nil {
		t.Fatal(err)
	}
	if selectedConfig != runnableConfig {
		t.Fatalf("selected config = %s, want %s", selectedConfig, runnableConfig)
	}

	selected, err = selectBuildImageFromIndex(index, "")
	if err != nil {
		t.Fatalf("select without config digest: %v", err)
	}
	selectedConfig, err = selected.ConfigName()
	if err != nil {
		t.Fatal(err)
	}
	if selectedConfig == attestationConfig {
		t.Fatal("attestation manifest was selected as the runnable image")
	}

	if _, err := selectBuildImageFromIndex(index, attestationConfig.String()); err == nil {
		t.Fatal("attestation config digest was accepted as a runnable image")
	}
}
