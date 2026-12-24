package engine

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	k8stesting "k8s.io/client-go/testing"
)

func TestDeleteContainerSkipsMountSecretCleanupWhenImpossible(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	engine.routes()

	plain := ContainerRecord{
		ID: "plain-container-id", Name: "plain", Created: time.Now().UTC(),
		Config: ContainerConfig{Image: "busybox:1.37"},
	}
	if _, err := engine.store(context.Background(), "container", plain.Name, plain); err != nil {
		t.Fatal(err)
	}
	before := secretListActions(client.Actions())
	plainResponse := httptest.NewRecorder()
	engine.ServeHTTP(plainResponse, httptest.NewRequest(http.MethodDelete, "/containers/plain", nil))
	if plainResponse.Code != http.StatusNoContent {
		t.Fatalf("plain container delete returned %d: %s", plainResponse.Code, plainResponse.Body.String())
	}
	if got := secretListActions(client.Actions()); got != before {
		t.Fatalf("plain container delete listed mount Secrets %d time(s), want none", got-before)
	}

	snapshot := ContainerRecord{
		ID: "snapshot-container-id", Name: "snapshot", Created: time.Now().UTC(),
		Config: ContainerConfig{Image: "busybox:1.37"}, MountSecrets: true,
	}
	if _, err := engine.store(context.Background(), "container", snapshot.Name, snapshot); err != nil {
		t.Fatal(err)
	}
	snapshotResponse := httptest.NewRecorder()
	engine.ServeHTTP(snapshotResponse, httptest.NewRequest(http.MethodDelete, "/containers/snapshot", nil))
	if snapshotResponse.Code != http.StatusNoContent {
		t.Fatalf("snapshot container delete returned %d: %s", snapshotResponse.Code, snapshotResponse.Body.String())
	}
	if got := secretListActions(client.Actions()); got != before+1 {
		t.Fatalf("snapshot container delete listed mount Secrets %d time(s), want 1", got-before)
	}
}

func secretListActions(actions []k8stesting.Action) int {
	count := 0
	for _, action := range actions {
		if action.GetVerb() == "list" && action.GetResource().Resource == "secrets" {
			count++
		}
	}
	return count
}
